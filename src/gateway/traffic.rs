use super::control::{Control, Rejected};
use crate::proto::wafl::Traffic;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU16, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;

#[derive(Default)]
struct Counts {
    active: u32,
    started: u64,
    nanos: u128,
    date: Option<Instant>,
    sequence: u64,
    registered: bool,
    closed: bool,
    finished: bool,
    /// Cold-start requests sharing a waiting gate.
    waiters: u32,
}
impl Counts {
    fn integrate(&mut self) {
        let now = Instant::now();
        if let Some(date) = self.date {
            self.nanos += date.elapsed().as_nanos() * u128::from(self.active);
        }
        self.date = Some(now);
    }
    fn busy_ms(&self) -> u64 {
        (self.nanos / 1_000_000).min(u128::from(u64::MAX)) as u64
    }
}

/// Cumulative counters of one gate, integrated up to the time of reading.
pub(super) struct Measure {
    pub active: u32,
    pub started: u64,
    pub busy_ms: u64,
    pub closed: bool,
    pub registered: bool,
    pub waiters: u32,
}

pub(super) enum Join {
    Joined(Waiting),
    Full,
    Closed,
}

/// The lifecycle a Report answer carries. A controller that stores closure
/// only once every stream has ended omits `active`; an older one stores a
/// closure with its open streams, which is not final.
#[derive(serde::Deserialize)]
struct Reported {
    #[serde(default)]
    draining: bool,
    #[serde(default)]
    closed: bool,
    #[serde(default)]
    active: u32,
}

static GROUP: AtomicU64 = AtomicU64::new(1);
pub(super) struct Gate {
    pub group_key: u64,
    pub id: String,
    failure: AtomicU16,
    pub placement: Option<Vec<u8>>,
    pub tenant: String,
    pub app: Vec<u8>,
    request: Value,
    counts: Mutex<Counts>,
    changed: Notify,
}
impl Gate {
    pub fn new(
        tenant: &str,
        placement: Option<Vec<u8>>,
        app: &[u8],
        pod: Option<&(String, String)>,
    ) -> Arc<Self> {
        let mut id = *uuid::Uuid::new_v4().as_bytes();
        id[6] = (id[6] & 15) | 0x80;
        id[8] = 0x80;
        id[9] = 13;
        let id = STANDARD.encode(id);
        let mut request = json!({"id":id,"session":uuid::Uuid::new_v4().to_string()});
        if let Some(ref p) = placement {
            request["placement"] = json!({"id":STANDARD.encode(p)});
        } else {
            request["app"] = json!({"id":STANDARD.encode(app)});
        }
        // The controller makes this Pod own the observer; Kubernetes collects
        // it once the Pod object is deleted.
        if let Some((name, uid)) = pod {
            request["proxyPod"] = json!(name);
            request["proxyPodUid"] = json!(uid);
        }
        Arc::new(Self {
            failure: AtomicU16::new(503),
            group_key: GROUP.fetch_add(1, Ordering::Relaxed),
            id,
            placement,
            tenant: tenant.into(),
            app: app.into(),
            request,
            counts: Mutex::new(Counts::default()),
            changed: Notify::new(),
        })
    }
    pub fn close(&self) {
        let mut c = self.counts.lock().unwrap();
        c.closed = true;
        self.changed.notify_waiters();
    }
    pub fn failure(&self) -> u16 {
        self.failure.load(Ordering::Relaxed)
    }
    pub fn closed(&self) -> bool {
        self.counts.lock().unwrap().closed
    }
    pub fn finished(&self) -> bool {
        self.counts.lock().unwrap().finished
    }
    pub fn enter(self: &Arc<Self>) -> Option<Admission> {
        let mut c = self.counts.lock().unwrap();
        if !c.registered || c.closed {
            return None;
        }
        c.integrate();
        c.active += 1;
        c.started += 1;
        Some(Admission(self.clone()))
    }
    pub async fn ready(&self) -> bool {
        loop {
            let notify = self.changed.notified();
            {
                let c = self.counts.lock().unwrap();
                if c.closed {
                    return false;
                }
                if c.registered {
                    return true;
                }
            }
            tokio::select! { _ = notify => {}, _ = tokio::time::sleep(Duration::from_millis(100)) => {} }
        }
    }
    /// A controller that cannot verify this proxy's Pod refuses the owner with
    /// invalid_argument, and nothing is stored. Register without an owner then,
    /// as a proxy without the downward API would. Every gate tries the owner
    /// again, so ownership starts once every controller accepts it.
    async fn add(&self, control: &Control) -> anyhow::Result<Traffic> {
        let result = control
            .rpc::<Traffic>("TrafficService/Add", &self.tenant, &self.request)
            .await;
        let refused = result
            .as_ref()
            .err()
            .and_then(|e| e.downcast_ref::<Rejected>());
        if !refused.is_some_and(|r| r.1 == "invalid_argument")
            || self.request.get("proxyPod").is_none()
        {
            return result;
        }
        log::warn!(
            "observer {} registered without its proxy Pod owner",
            self.id
        );
        let mut plain = self.request.clone();
        if let Some(fields) = plain.as_object_mut() {
            fields.remove("proxyPod");
            fields.remove("proxyPodUid");
        }
        control
            .rpc::<Traffic>("TrafficService/Add", &self.tenant, &plain)
            .await
    }
    pub async fn run(self: Arc<Self>, control: Control) {
        // This task owns registration through completion, even when the request
        // which created the gate is cancelled while Add is in flight.
        let mut uncertain = false;
        loop {
            match self.add(&control).await {
                Ok(value) => {
                    let mut c = self.counts.lock().unwrap();
                    c.registered = true;
                    c.closed |= value.draining || value.closed;
                    if self.placement.is_none() {
                        c.active = if c.closed { 0 } else { 1 };
                        c.started = 1;
                        c.date = Some(Instant::now());
                    }
                    self.changed.notify_waiters();
                    break;
                }
                Err(error) => {
                    log::warn!("observer {} registration: {error}", self.id);
                    let status = error.downcast_ref::<Rejected>().map(|e| e.0);
                    if status == Some(429) {
                        self.failure.store(429, Ordering::Relaxed);
                    }
                    let rejected = matches!(status, Some(400 | 404 | 409 | 412 | 429));
                    // A registration may have committed before a lost response.
                    // Get also recovers an observer whose Pod has since vanished.
                    if let Ok(value) = control
                        .rpc::<Traffic>(
                            "TrafficService/Get",
                            &self.tenant,
                            &json!({"ref":{"id":self.id}}),
                        )
                        .await
                    {
                        if value.session != self.request["session"].as_str().unwrap_or("") {
                            self.close();
                            return;
                        }
                        let mut c = self.counts.lock().unwrap();
                        c.registered = true;
                        c.closed |= value.draining || value.closed;
                        if self.placement.is_none() {
                            c.active = if c.closed { 0 } else { 1 };
                            c.started = 1;
                            c.date = Some(Instant::now());
                        }
                        self.changed.notify_waiters();
                        break;
                    }
                    // Never open a socket after uncertain registration. A failed
                    // attempt is closed locally; retry its receipt in background.
                    self.close();
                    if rejected && !uncertain {
                        self.counts.lock().unwrap().finished = true;
                        return;
                    }
                    uncertain = true;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
        loop {
            let (sequence, active, started, busy, closed) = {
                let mut c = self.counts.lock().unwrap();
                c.integrate();
                c.sequence += 1;
                (c.sequence, c.active, c.started, c.busy_ms(), c.closed)
            };
            let request = json!({"ref":{"id":self.id},"sequence":sequence.to_string(),"active":active,"started":started.to_string(),"busyMs":busy.to_string(),"closed":closed});
            match control
                .rpc::<Reported>("TrafficService/Report", &self.tenant, &request)
                .await
            {
                Ok(value) => {
                    if value.draining || value.closed {
                        self.close();
                    }
                    if closed && active == 0 && value.closed && value.active == 0 {
                        self.counts.lock().unwrap().finished = true;
                        self.changed.notify_waiters();
                        return;
                    }
                }
                Err(error) => log::warn!("observer {} report: {error}", self.id),
            }
            tokio::time::sleep(Duration::from_millis(if self.closed() { 100 } else { 500 })).await;
        }
    }
    pub fn measure(&self) -> Measure {
        let mut c = self.counts.lock().unwrap();
        c.integrate();
        Measure {
            active: c.active,
            started: c.started,
            busy_ms: c.busy_ms(),
            closed: c.closed,
            registered: c.registered,
            waiters: c.waiters,
        }
    }
    /// Queues one more cold-start request on this waiting gate, unless `limit`
    /// requests already wait on it. The observer stays the controller's one
    /// waiting request (active 1) for as long as any request waits.
    pub fn join(self: &Arc<Self>, limit: u32) -> Join {
        let mut c = self.counts.lock().unwrap();
        if c.closed {
            return Join::Closed;
        }
        if c.waiters >= limit {
            return Join::Full;
        }
        c.waiters += 1;
        Join::Joined(Waiting(self.clone()))
    }
}

pub(super) struct Admission(Arc<Gate>);
impl Drop for Admission {
    fn drop(&mut self) {
        let mut c = self.0.counts.lock().unwrap();
        c.integrate();
        c.active -= 1;
        self.0.changed.notify_waiters();
    }
}
/// One request waiting on a shared waiting gate; the last one closes it.
pub(super) struct Waiting(Arc<Gate>);
impl Drop for Waiting {
    fn drop(&mut self) {
        let mut c = self.0.counts.lock().unwrap();
        c.waiters -= 1;
        if c.waiters > 0 {
            return;
        }
        c.integrate();
        c.active = 0;
        c.closed = true;
        self.0.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn registered() -> Arc<Gate> {
        let gate = Gate::new("default", Some(vec![11; 16]), &[10; 16], None);
        gate.counts.lock().unwrap().registered = true;
        gate
    }
    // The values Report sends after one integration step.
    fn report(gate: &Gate) -> (u32, u64, u64, bool) {
        let mut c = gate.counts.lock().unwrap();
        c.integrate();
        (c.active, c.started, c.busy_ms(), c.closed)
    }
    #[test]
    fn measure_matches_report_during_and_after_a_request() {
        let gate = registered();
        let admission = gate.enter().unwrap();
        std::thread::sleep(Duration::from_millis(30));
        let (active, started, busy, closed) = report(&gate);
        let m = gate.measure();
        assert_eq!((m.active, m.started, m.closed), (active, started, closed));
        assert_eq!((m.active, m.started), (1, 1));
        // Reading integrates up to now, as the next Report would.
        assert!(m.busy_ms >= busy && busy >= 30);
        drop(admission);
        let m = gate.measure();
        std::thread::sleep(Duration::from_millis(20));
        let (active, started, busy, closed) = report(&gate);
        assert_eq!(
            (m.active, m.started, m.busy_ms, m.closed),
            (active, started, busy, closed)
        );
        assert_eq!((active, started), (0, 1));
        let _second = gate.enter().unwrap();
        gate.close();
        let m = gate.measure();
        assert_eq!((m.active, m.started, m.closed), (1, 2, true));
        assert!(gate.enter().is_none(), "a closed gate admitted a request");
    }
    #[test]
    fn registration_names_the_proxy_pod() {
        let pod = ("wafl-proxy-0".to_string(), "uid".to_string());
        let gate = Gate::new("default", None, &[10; 16], Some(&pod));
        assert_eq!(gate.request["proxyPod"], "wafl-proxy-0");
        assert_eq!(gate.request["proxyPodUid"], "uid");
        let gate = Gate::new("default", Some(vec![11; 16]), &[10; 16], None);
        assert!(gate.request.get("proxyPod").is_none());
    }
    // A controller that refuses the proxy Pod fields still registers the gate
    // without them; the next gate offers them again.
    #[tokio::test]
    async fn registration_without_owner_after_refusal() {
        use paydirt_server::axum::{self, Json, http::StatusCode, routing::post};
        let bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
        let seen = bodies.clone();
        let router = axum::Router::new()
            .route(
                "/wafl.TrafficService/Add",
                post(move |Json(body): Json<Value>| {
                    let seen = seen.clone();
                    async move {
                        seen.lock().unwrap().push(body.clone());
                        if body.get("proxyPod").is_some() {
                            return (StatusCode::BAD_REQUEST, Json(json!({"code":"invalid_argument","message":"unknown proxy Pod"})));
                        }
                        (StatusCode::OK, Json(json!({"id":body["id"],"session":body["session"]})))
                    }
                }),
            )
            .route(
                "/wafl.TrafficService/Report",
                post(|Json(body): Json<Value>| async move { Json(json!({"id":body["ref"]["id"]})) }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control = Control::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let pod = ("wafl-proxy-0".to_string(), "uid".to_string());
        for n in 1..=2 {
            let gate = Gate::new("default", Some(vec![11; 16]), &[10; 16], Some(&pod));
            tokio::spawn(gate.clone().run(control.clone()));
            let ready = tokio::time::timeout(Duration::from_secs(5), gate.ready()).await;
            assert_eq!(ready.ok(), Some(true), "gate {n} did not register");
            assert!(gate.enter().is_some(), "gate {n} refused traffic");
            let bodies = bodies.lock().unwrap();
            assert_eq!(bodies.len(), 2 * n);
            assert_eq!(
                bodies[2 * n - 2]["proxyPod"],
                "wafl-proxy-0",
                "gate {n} did not offer its owner"
            );
            let retry = &bodies[2 * n - 1];
            assert!(retry.get("proxyPod").is_none() && retry.get("proxyPodUid").is_none());
            assert_eq!(retry["id"], bodies[2 * n - 2]["id"]);
            gate.close();
        }
    }
    #[test]
    fn waiting_gate_closes_after_its_last_request() {
        let gate = Gate::new("default", None, &[10; 16], None);
        {
            let mut c = gate.counts.lock().unwrap();
            (c.registered, c.active, c.started) = (true, 1, 1);
        }
        let Join::Joined(first) = gate.join(2) else {
            panic!("first request refused")
        };
        let Join::Joined(second) = gate.join(2) else {
            panic!("second request refused")
        };
        assert!(matches!(gate.join(2), Join::Full));
        drop(first);
        let m = gate.measure();
        assert_eq!((m.waiters, m.active, m.closed), (1, 1, false));
        drop(second);
        let m = gate.measure();
        assert_eq!((m.waiters, m.active, m.started, m.closed), (0, 0, 1, true));
        assert!(matches!(gate.join(2), Join::Closed));
    }
    #[test]
    fn measure_does_not_double_count_busy_time() {
        let gate = registered();
        let start = Instant::now();
        let admission = gate.enter().unwrap();
        for _ in 0..5 {
            std::thread::sleep(Duration::from_millis(10));
            gate.measure();
        }
        drop(admission);
        let elapsed = start.elapsed().as_millis() as u64;
        let read = gate.measure().busy_ms;
        assert!((50..=elapsed).contains(&read), "{read}ms of {elapsed}ms");
    }
}
