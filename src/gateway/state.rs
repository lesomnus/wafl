use super::{
    control::{Control, Rejected},
    traffic::{Admission, Gate, Join, Waiting},
};
use crate::proto::wafl::{App, Route, RouteTarget, Routing};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Debug)]
pub(super) enum Key {
    Host(String),
    Port(u32),
}
#[derive(Debug)]
pub(super) struct Failure(pub u16, pub &'static str);
#[derive(Default)]
struct Cache {
    routing: Routing,
    date: Option<Instant>,
}
#[derive(Default)]
struct Gates {
    all: HashMap<String, Arc<Gate>>,
    placements: HashMap<Vec<u8>, Arc<Gate>>,
    /// The open waiting gate of each App, shared by its cold-start requests.
    waiting: HashMap<Vec<u8>, Arc<Gate>>,
}
pub(super) struct State {
    pub control: Control,
    /// Identifies this process; statistics restart from zero with a new one.
    pub session: String,
    cache: RwLock<Cache>,
    gates: Mutex<Gates>,
    pub stopping: AtomicBool,
    pub budget: Arc<Semaphore>,
    sequence: AtomicUsize,
    /// This proxy's Pod name and UID, sent with every registration.
    pod: Option<(String, String)>,
}
pub(super) struct Target {
    pub group_key: u64,
    pub endpoint: RouteTarget,
    pub protocol: String,
    pub _admission: Admission,
    pub _permit: OwnedSemaphorePermit,
}
impl State {
    pub fn new(control: Control, limit: usize, pod: Option<(String, String)>) -> Arc<Self> {
        Arc::new(Self {
            control,
            session: uuid::Uuid::new_v4().to_string(),
            cache: RwLock::new(Cache::default()),
            gates: Mutex::new(Gates::default()),
            stopping: AtomicBool::new(false),
            budget: Arc::new(Semaphore::new(limit)),
            sequence: AtomicUsize::new(0),
            pod,
        })
    }
    pub fn healthy(&self) -> bool {
        !self.stopping.load(Ordering::Acquire)
            && self
                .cache
                .read()
                .unwrap()
                .date
                .is_some_and(|d| d.elapsed() < Duration::from_secs(5))
    }
    pub async fn refresh(&self) -> anyhow::Result<()> {
        let routing = self.control.routes().await?;
        for route in &routing.routes {
            anyhow::ensure!(paydirt::has_domain(&route.app, 10), "invalid routed App ID");
            for target in &route.targets {
                anyhow::ensure!(
                    paydirt::has_domain(&target.placement, 11)
                        && target.address.parse::<std::net::SocketAddr>().is_ok(),
                    "invalid routing target"
                );
            }
        }
        let wanted: HashSet<_> = routing
            .routes
            .iter()
            .flat_map(|r| r.targets.iter().map(|t| t.placement.clone()))
            .collect();
        let mut gates = self.gates.lock().unwrap();
        for gate in gates.all.values() {
            if gate.placement.as_ref().is_some_and(|p| !wanted.contains(p)) {
                gate.close();
            }
        }
        // A final gate stays listed in /stats for the linger, then frees its
        // place in the observer capacity.
        gates.all.retain(|_, g| !g.expired());
        gates.placements.retain(|_, g| !g.closed());
        gates.waiting.retain(|_, g| !g.closed());
        *self.cache.write().unwrap() = Cache {
            routing,
            date: Some(Instant::now()),
        };
        Ok(())
    }
    fn route(&self, key: &Key) -> Result<Route, Failure> {
        if !self.healthy() {
            return Err(Failure(503, "proxy routing unavailable"));
        }
        let cache = self.cache.read().unwrap();
        let route = cache
            .routing
            .routes
            .iter()
            .find(|r| match key {
                Key::Host(h) => r.port == 0 && r.hosts.contains(h),
                Key::Port(p) => r.port == *p,
            })
            .cloned()
            .ok_or(Failure(404, "App not found"))?;
        if route.suspended {
            return Err(Failure(503, "App is suspended"));
        }
        Ok(route)
    }
    /// The route, if its App asked for the lobby page.
    pub fn lobby(&self, key: &Key) -> Option<Route> {
        self.route(key).ok().filter(|r| r.lobby)
    }
    fn gate(&self, route: &Route, placement: Vec<u8>) -> Result<Arc<Gate>, Failure> {
        let mut gates = self.gates.lock().unwrap();
        if let Some(g) = gates.placements.get(&placement)
            && !g.closed()
        {
            return Ok(g.clone());
        }
        self.create(&mut gates, route, Some(placement))
    }
    /// Queues a cold-start request on its App's waiting gate. Only the first
    /// request after the gate closed registers a new one, so a burst costs one
    /// observer however many requests it holds. `waiting` bounds the requests
    /// this proxy queues for the App; over it, answer as the controller does
    /// when its limit refuses a registration.
    fn wait(&self, route: &Route) -> Result<(Arc<Gate>, Waiting), Failure> {
        let full = Failure(429, "activation registration unavailable");
        let limit = if route.waiting == 0 {
            128
        } else {
            route.waiting
        };
        let mut gates = self.gates.lock().unwrap();
        if let Some(g) = gates.waiting.get(&route.app) {
            match g.join(limit) {
                Join::Joined(waiting) => return Ok((g.clone(), waiting)),
                Join::Full => return Err(full),
                Join::Closed => {}
            }
        }
        let gate = self.create(&mut gates, route, None)?;
        gates.waiting.insert(route.app.clone(), gate.clone());
        match gate.join(limit) {
            Join::Joined(waiting) => Ok((gate, waiting)),
            _ => unreachable!("a new waiting gate admits its first request"),
        }
    }
    fn create(
        &self,
        gates: &mut Gates,
        route: &Route,
        placement: Option<Vec<u8>>,
    ) -> Result<Arc<Gate>, Failure> {
        if gates.all.len() >= 4096 {
            return Err(Failure(503, "observer capacity exhausted"));
        }
        let gate = Gate::new(
            &route.tenant,
            placement.clone(),
            &route.app,
            self.pod.as_ref(),
        );
        gates.all.insert(gate.id.clone(), gate.clone());
        if let Some(p) = placement {
            gates.placements.insert(p, gate.clone());
        }
        tokio::spawn(gate.clone().run(self.control.clone()));
        Ok(gate)
    }
    pub async fn target(&self, key: Key, deadline: Option<Instant>) -> Result<Target, Failure> {
        let permit = self
            .budget
            .clone()
            .try_acquire_owned()
            .map_err(|_| Failure(429, "proxy capacity exhausted"))?;
        let first = self.route(&key)?;
        let limit = deadline
            .unwrap_or_else(|| Instant::now() + Duration::from_millis(first.wait_ms.max(1)))
            .min(Instant::now() + Duration::from_millis(first.wait_ms.max(1)));
        let result =
            tokio::time::timeout_at(tokio::time::Instant::from_std(limit), async {
                let mut waiting = None;
                let mut wake = Instant::now() - Duration::from_secs(10);
                loop {
                    let route = self.route(&key)?;
                    if route.app != first.app {
                        return Err(Failure(503, "App was replaced"));
                    }
                    let offset = self.sequence.fetch_add(1, Ordering::Relaxed);
                    for n in 0..route.targets.len() {
                        let endpoint = &route.targets[(n + offset) % route.targets.len()];
                        let gate = self.gate(&route, endpoint.placement.clone())?;
                        if !gate.ready().await {
                            continue;
                        }
                        let current = self.route(&key)?;
                        if current.app != first.app {
                            return Err(Failure(503, "App was replaced"));
                        }
                        if !current.targets.iter().any(|t| {
                            t.placement == endpoint.placement && t.address == endpoint.address
                        }) {
                            continue;
                        }
                        if let Some(admission) = gate.enter() {
                            drop(waiting.take());
                            return Ok(Target {
                                group_key: gate.group_key,
                                endpoint: endpoint.clone(),
                                protocol: route.protocol,
                                _admission: admission,
                                _permit: permit,
                            });
                        }
                    }
                    if waiting.is_none() {
                        let (gate, guard) = self.wait(&route)?;
                        waiting = Some(guard);
                        if !gate.ready().await {
                            return Err(Failure(
                                gate.failure(),
                                "activation registration unavailable",
                            ));
                        }
                    }
                    if wake.elapsed() >= Duration::from_secs(1) {
                        if let Err(error) = self
                            .control
                            .rpc::<App>(
                                "AppService/Wake",
                                &route.tenant,
                                &json!({"ref":{"id":STANDARD.encode(&route.app)}}),
                            )
                            .await
                        {
                            log::warn!("App {} wake: {error}", STANDARD.encode(&route.app));
                            // Anything but a definitive refusal may pass before the deadline.
                            if let Some(Rejected(400 | 401 | 403 | 404, _)) = error.downcast_ref() {
                                return Err(Failure(503, "App activation unavailable"));
                            }
                        }
                        wake = Instant::now();
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await;
        result.unwrap_or(Err(Failure(504, "App startup deadline exceeded")))
    }
    /// Cumulative gate counters served from memory. Only identifiers and
    /// counters are included; App manifests, env and Secrets never reach a gate.
    /// Every registered gate is listed, activation gates without a placement,
    /// until it has been final for the linger. A listing that shows a gate
    /// closed without active streams is how the controller learns it ended.
    pub fn stats(&self) -> Value {
        let gates: Vec<_> = self.gates.lock().unwrap().all.values().cloned().collect();
        let mut observers = BTreeMap::new();
        let mut waiting = BTreeMap::<(&str, &[u8]), u32>::new();
        for gate in &gates {
            let m = gate.measure();
            // An unregistered gate is not yet an observer the controller knows.
            if m.registered {
                let mut observer = json!({
                    "id": gate.id,
                    "tenant": gate.tenant,
                    "app": {"id": STANDARD.encode(&gate.app)},
                    "active": m.active,
                    "started": m.started.to_string(),
                    "busyMs": m.busy_ms.to_string(),
                    "closed": m.closed,
                });
                if let Some(ref placement) = gate.placement {
                    observer["placement"] = json!({"id": STANDARD.encode(placement)});
                }
                observers.insert(gate.id.as_str(), observer);
            }
            // Requests, not gates: every waiting gate is shared by the
            // cold-start requests of its App.
            if gate.placement.is_none() && m.waiters > 0 {
                *waiting
                    .entry((gate.tenant.as_str(), gate.app.as_slice()))
                    .or_default() += m.waiters;
            }
        }
        json!({
            "session": self.session,
            "observers": observers.into_values().collect::<Vec<_>>(),
            "apps": waiting
                .into_iter()
                .map(|((tenant, app), waiting)| json!({
                    "tenant": tenant,
                    "app": {"id": STANDARD.encode(app)},
                    "waiting": waiting,
                }))
                .collect::<Vec<_>>(),
        })
    }
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        for gate in self.gates.lock().unwrap().all.values() {
            gate.close();
        }
    }
    pub fn drained(&self) -> bool {
        self.gates
            .lock()
            .unwrap()
            .all
            .values()
            .all(|g| g.is_final())
    }
}
