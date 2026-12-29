//! Exercise the real Pingora executable, including its connection pool and FIN
//! handling. Kubernetes tests separately cover real WASM and the controller.
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use paydirt_server::axum::{
    self, Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    net::SocketAddr,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use wafl_runner::proto::wafl::{Route, RouteTarget, Routing};

fn id(domain: u8, seed: u8) -> Vec<u8> {
    let mut id = vec![seed; 16];
    id[6] = 0x80;
    id[8] = 0x80;
    id[9] = domain;
    id
}
struct Mock {
    routes: Mutex<Routing>,
    targets: HashMap<Vec<u8>, RouteTarget>,
    observations: Mutex<HashMap<String, Value>>,
    available: AtomicBool,
    wakes: AtomicUsize,
    calls: AtomicUsize,
    /// App whose waiting registrations are refused as a full activation queue.
    refused: Option<Vec<u8>>,
    /// Statuses that fail the next Wakes, last first.
    failures: Mutex<Vec<StatusCode>>,
}
async fn routes(State(s): State<Arc<Mock>>) -> (StatusCode, Json<Value>) {
    if !s.available.load(Ordering::SeqCst) {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({})));
    }
    (
        StatusCode::OK,
        Json(serde_json::to_value(&*s.routes.lock().unwrap()).unwrap()),
    )
}
async fn wake(State(s): State<Arc<Mock>>, Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
    s.wakes.fetch_add(1, Ordering::SeqCst);
    if let Some(status) = s.failures.lock().unwrap().pop() {
        return (status, Json(json!({})));
    }
    let app = STANDARD
        .decode(body["ref"]["id"].as_str().unwrap())
        .unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut snapshot = s.routes.lock().unwrap();
        for route in &mut snapshot.routes {
            if route.app == app
                && let Some(target) = s.targets.get(&app)
            {
                route.targets = vec![target.clone()];
            }
        }
    });
    (StatusCode::OK, Json(json!({})))
}
async fn traffic(
    State(s): State<Arc<Mock>>,
    Path(method): Path<String>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let mut records = s.observations.lock().unwrap();
    if method == "Add" {
        let key = body["id"].as_str().unwrap().to_owned();
        let waiting = body.get("app").is_some();
        // The controller stores the waiting observer closed, then refuses it.
        if let Some(app) = &s.refused
            && body["app"]["id"] == STANDARD.encode(app)
        {
            let mut v = body.clone();
            v["activation"] = json!(true);
            v["active"] = json!(0);
            v["started"] = json!("1");
            v["closed"] = json!(true);
            records.insert(key, v);
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({"code":"resource_exhausted","message":"activation queue full"})),
            );
        }
        let record = records.entry(key).or_insert_with(|| {
            let mut v = body.clone();
            v["activation"] = json!(waiting);
            v["active"] = json!(if waiting { 1 } else { 0 });
            v["started"] = json!(if waiting { "1" } else { "0" });
            v["closed"] = json!(false);
            v
        });
        return (StatusCode::OK, Json(record.clone()));
    }
    let key = body["ref"]["id"].as_str().unwrap();
    let Some(record) = records.get_mut(key) else {
        return (StatusCode::NOT_FOUND, Json(json!({})));
    };
    (StatusCode::OK, Json(record.clone()))
}
fn free() -> SocketAddr {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap()
}
struct Proxy(Child);
impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
async fn stats(client: &reqwest::Client, control: SocketAddr) -> Value {
    let response = client
        .get(format!("http://{control}/stats"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/json");
    let stats: Value = response.json().await.unwrap();
    // Identifiers and counters only: no manifests, env or Secrets.
    let mut keys: Vec<_> = stats.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, ["apps", "observers", "session"]);
    for observer in stats["observers"].as_array().unwrap() {
        let mut keys: Vec<_> = observer.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        // Activation gates have no placement.
        let mut want = vec![
            "active", "app", "busyMs", "closed", "id", "started", "tenant",
        ];
        if observer.get("placement").is_some() {
            want.push("placement");
            want.sort();
        }
        assert_eq!(keys, want);
    }
    stats
}
// The listed gates of a placement.
fn listed(stats: &Value, placement: &[u8]) -> Vec<Value> {
    stats["observers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o["placement"]["id"] == STANDARD.encode(placement))
        .cloned()
        .collect()
}
// The open listed gate of a placement.
fn open_gate(stats: &Value, placement: &[u8]) -> Option<Value> {
    listed(stats, placement)
        .into_iter()
        .find(|o| o["closed"] == false)
}
// The listed activation gates of an App.
fn activation(stats: &Value, app: &[u8]) -> Vec<Value> {
    stats["observers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|o| o.get("placement").is_none() && o["app"]["id"] == STANDARD.encode(app))
        .cloned()
        .collect()
}
fn busy(v: &Value) -> u64 {
    v["busyMs"].as_str().unwrap().parse().unwrap()
}
async fn until(mut condition: impl AsyncFnMut() -> bool) {
    for _ in 0..100 {
        if condition().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("condition timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pingora_cold_http_pool_generations_tcp_drain_and_staleness() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_app = id(10, 1);
    let tcp_app = id(10, 2);
    let mut initial = Routing {
        version: 1,
        routes: vec![
            Route {
                app: http_app.clone(),
                tenant: "default".into(),
                hosts: vec!["proxy.test".into()],
                protocol: "http".into(),
                wait_ms: 3000,
                waiting: 10,
                ..Default::default()
            },
            Route {
                app: tcp_app.clone(),
                tenant: "default".into(),
                port: 10000,
                protocol: "tcp".into(),
                wait_ms: 3000,
                waiting: 10,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    initial.routes.push(Route {
        app: id(10, 4),
        tenant: "default".into(),
        hosts: vec!["waiting.test".into()],
        protocol: "h2c".into(),
        wait_ms: 30_000,
        waiting: 10,
        ..Default::default()
    });
    let s = Arc::new(Mock {
        routes: Mutex::new(initial),
        targets: HashMap::from([
            (
                http_app,
                RouteTarget {
                    placement: id(11, 1),
                    address: backend.local_addr().unwrap().to_string(),
                    ..Default::default()
                },
            ),
            (
                tcp_app,
                RouteTarget {
                    placement: id(11, 2),
                    address: tcp.local_addr().unwrap().to_string(),
                    ..Default::default()
                },
            ),
        ]),
        observations: Mutex::new(HashMap::new()),
        available: AtomicBool::new(true),
        wakes: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        refused: None,
        failures: Mutex::default(),
    });
    let backend_state = s.clone();
    let connections = Arc::new(AtomicUsize::new(0));
    let connection_count = connections.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            let number = connection_count.fetch_add(1, Ordering::SeqCst);
            let state = backend_state.clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(
                    move |request: hyper::Request<hyper::body::Incoming>| {
                        let state = state.clone();
                        async move {
                            state.calls.fetch_add(1, Ordering::SeqCst);
                            if request.uri().path() == "/fail" {
                                return Err(std::io::Error::other(
                                    "backend committed then disconnected",
                                ));
                            }
                            if request.uri().path() == "/hold" {
                                tokio::time::sleep(Duration::from_secs(60)).await;
                            }
                            let body = request.into_body().collect().await.unwrap().to_bytes();
                            Ok::<_, std::io::Error>(
                                hyper::Response::builder()
                                    .header("x-connection", number.to_string())
                                    .body(Full::new(body))
                                    .unwrap(),
                            )
                        }
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = tcp.accept().await.unwrap();
            tokio::spawn(async move {
                stream.write_all(b"ready\n").await.unwrap();
                let mut buf = [0u8; 4096];
                loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(n) => n,
                        Err(_) => return,
                    };
                    if n == 0 {
                        break;
                    }
                    if stream.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                let _ = stream.write_all(b"done\n").await;
            });
        }
    });
    let control = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", control.local_addr().unwrap());
    let app = Router::new()
        .route("/proxy", get(routes))
        .route("/wafl.AppService/Wake", post(wake))
        .route("/wafl.TrafficService/{method}", post(traffic))
        .with_state(s.clone());
    tokio::spawn(async move {
        axum::serve(control, app).await.unwrap();
    });
    let listen = free();
    let health = free();
    let control_listen = free();
    let certificates = tempfile::tempdir().unwrap();
    let certificate = certificates.path().join("cert.pem");
    let key = certificates.path().join("key.pem");
    let tls = free();
    assert!(
        Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=proxy.test",
                "-keyout",
                key.to_str().unwrap(),
                "-out",
                certificate.to_str().unwrap()
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    );
    let mut proxy = Proxy(
        Command::new(env!("CARGO_BIN_EXE_wafl"))
            .args([
                "serve",
                "proxy",
                "--controller",
                &origin,
                "--listen",
                &listen.to_string(),
                "--health",
                &health.to_string(),
                "--control",
                &control_listen.to_string(),
                "--tls-listen",
                &tls.to_string(),
                "--tls-cert",
                certificate.to_str().unwrap(),
                "--tls-key",
                key.to_str().unwrap(),
                "--tcp-ip",
                "127.0.0.2",
                "--drain-seconds",
                "1",
            ])
            .env("RUST_LOG", "error")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let health = format!("http://{health}/health");
    let url = format!("http://{listen}");
    until(async || {
        client
            .get(&health)
            .send()
            .await
            .is_ok_and(|r| r.status() == 200)
    })
    .await;
    let payload = Bytes::from(vec![0x8fu8; 80_000]);
    let response = client
        .post(&url)
        .header("host", "proxy.test")
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let first = response.headers()["x-connection"].clone();
    assert_eq!(response.bytes().await.unwrap(), payload);
    assert_eq!(s.wakes.load(Ordering::SeqCst), 1);
    let response = client
        .get(&url)
        .header("host", "proxy.test")
        .send()
        .await
        .unwrap();
    assert_eq!(response.headers()["x-connection"], first);
    response.bytes().await.unwrap();
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    let secure = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let response = secure
        .get(format!("https://{tls}/"))
        .header("host", "proxy.test")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    response.bytes().await.unwrap();
    // Reusing the same address for a different execution must use a new pool.
    s.routes.lock().unwrap().routes[0].targets[0].placement = id(11, 3);
    tokio::time::sleep(Duration::from_millis(650)).await;
    let response = client
        .get(&url)
        .header("host", "proxy.test")
        .send()
        .await
        .unwrap();
    assert_ne!(response.headers()["x-connection"], first);
    response.bytes().await.unwrap();
    // The placement that left the routes closed its gate by itself, with no
    // answer from the controller, and admitted nothing more.
    let left = listed(&stats(&client, control_listen).await, &id(11, 1));
    assert!(
        left.len() == 1
            && left[0]["closed"] == true
            && left[0]["active"] == 0
            && left[0]["started"] == "3",
        "{left:?}"
    );
    let before = s.calls.load(Ordering::SeqCst);
    let _ = client
        .post(format!("{url}/fail"))
        .header("host", "proxy.test")
        .body("once")
        .send()
        .await;
    assert_eq!(
        s.calls.load(Ordering::SeqCst),
        before + 1,
        "proxy replayed a failed request"
    );
    // After requests end, the listing carries the counters.
    until(async || {
        let stats = stats(&client, control_listen).await;
        open_gate(&stats, &id(11, 3)).is_some_and(|o| o["active"] == 0 && o["started"] == "2")
    })
    .await;
    let first_stats = stats(&client, control_listen).await;
    let session = first_stats["session"].as_str().unwrap().to_owned();
    assert!(uuid::Uuid::parse_str(&session).is_ok());
    let observer = open_gate(&first_stats, &id(11, 3)).unwrap();
    assert_eq!(observer["tenant"], "default");
    assert_eq!(observer["app"]["id"], STANDARD.encode(id(10, 1)));
    // The statistics are never served on App-facing or health listeners.
    for host in ["stats.test", "127.0.0.1"] {
        let response = client
            .get(format!("{url}/stats"))
            .header("host", host)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404);
        assert!(!response.text().await.unwrap().contains(&session));
    }
    let response = client
        .get(health.replace("/health", "/stats"))
        .send()
        .await
        .unwrap();
    assert!(!response.text().await.unwrap().contains(&session));
    let response = client
        .get(format!("http://{control_listen}/proxy"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    let mut stream = TcpStream::connect("127.0.0.2:10000").await.unwrap();
    let mut greeting = [0u8; 6];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut greeting))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&greeting, b"ready\n");
    assert_eq!(s.wakes.load(Ordering::SeqCst), 2);
    // Withdrawal stops new admissions, but holds the existing TCP connection.
    s.routes.lock().unwrap().routes[1].suspended = true;
    s.routes.lock().unwrap().routes[1].targets.clear();
    until(async || {
        listed(&stats(&client, control_listen).await, &id(11, 2))
            .iter()
            .any(|v| v["closed"] == true && v["active"] == 1)
    })
    .await;
    stream.write_all(b"binary\x00\xff").await.unwrap();
    stream.shutdown().await.unwrap();
    let mut output = vec![];
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut output))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output, b"binary\x00\xffdone\n");
    // Once its streams end, the gate is listed final for the leader to read.
    until(async || {
        listed(&stats(&client, control_listen).await, &id(11, 2))
            .iter()
            .any(|v| v["closed"] == true && v["active"] == 0)
    })
    .await;
    let (mut h2, connection) = h2::client::handshake(TcpStream::connect(listen).await.unwrap())
        .await
        .unwrap();
    let driver = tokio::spawn(connection);
    let request = http::Request::builder()
        .method("POST")
        .uri("http://waiting.test/")
        .header("content-type", "application/grpc")
        .header("grpc-timeout", "100m")
        .body(())
        .unwrap();
    let (deadline, _) = h2.send_request(request, true).unwrap();
    let deadline = tokio::time::timeout(Duration::from_secs(5), deadline)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(deadline.status(), 200);
    assert_eq!(deadline.headers()["grpc-status"], "4");
    let waiting_app = STANDARD.encode(id(10, 4));
    until(async || {
        activation(&stats(&client, control_listen).await, &id(10, 4))
            .iter()
            .any(|v| v["closed"] == true && v["active"] == 0)
    })
    .await;
    let request = http::Request::builder()
        .method("POST")
        .uri("http://waiting.test/")
        .header("content-type", "application/grpc")
        .body(())
        .unwrap();
    let (cancelled, mut cancel_stream) = h2.send_request(request, true).unwrap();
    until(async || {
        activation(&stats(&client, control_listen).await, &id(10, 4))
            .iter()
            .any(|v| v["active"] == 1 && v["closed"] == false)
    })
    .await;
    let waiting = stats(&client, control_listen).await;
    assert_eq!(
        waiting["apps"],
        json!([{"tenant": "default", "app": {"id": waiting_app}, "waiting": 1}])
    );
    assert!(
        waiting["observers"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|o| o["app"]["id"] == waiting_app)
            .all(|o| o.get("placement").is_none()),
        "a waiting request was listed with a placement"
    );
    cancel_stream.send_reset(h2::Reason::CANCEL);
    drop(cancelled);
    until(async || {
        activation(&stats(&client, control_listen).await, &id(10, 4))
            .iter()
            .all(|v| v["closed"] == true && v["active"] == 0)
    })
    .await;
    assert_eq!(stats(&client, control_listen).await["apps"], json!([]));
    drop(h2);
    driver.abort();
    let slow_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let hold_url = format!("{url}/hold");
    let held = tokio::spawn(async move {
        slow_client
            .get(hold_url)
            .header("host", "proxy.test")
            .send()
            .await
    });
    // During a request, busy time keeps integrating.
    until(async || {
        let stats = stats(&client, control_listen).await;
        open_gate(&stats, &id(11, 3))
            .is_some_and(|o| o["active"] == 1 && busy(&o) > busy(&observer) + 200)
    })
    .await;
    assert_eq!(stats(&client, control_listen).await["session"], session);
    s.available.store(false, Ordering::SeqCst);
    until(async || {
        client
            .get(&health)
            .send()
            .await
            .is_ok_and(|r| r.status() == 503)
    })
    .await;
    assert_eq!(
        client
            .get(&url)
            .header("host", "proxy.test")
            .send()
            .await
            .unwrap()
            .status(),
        503
    );
    Command::new("kill")
        .args(["-TERM", &proxy.0.id().to_string()])
        .status()
        .unwrap();
    // Shutdown stops every App-facing listener, but /stats keeps answering:
    // the leader learns from it that the drained gates ended.
    until(async || {
        let stats = stats(&client, control_listen).await;
        stats["observers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|o| o["closed"] == true && o["active"] == 0)
            && !listed(&stats, &id(11, 3)).is_empty()
    })
    .await;
    until(async || proxy.0.try_wait().unwrap().is_some()).await;
    assert!(
        held.await.unwrap().is_err(),
        "overdue HTTP stream survived proxy drain"
    );
}

fn send(
    h2: &mut h2::client::SendRequest<Bytes>,
    host: &str,
    grpc: bool,
    timeout: Option<&str>,
) -> (h2::client::ResponseFuture, h2::SendStream<Bytes>) {
    let mut request = http::Request::builder()
        .method("POST")
        .uri(format!("http://{host}/"));
    if grpc {
        request = request.header("content-type", "application/grpc");
    }
    if let Some(timeout) = timeout {
        request = request.header("grpc-timeout", timeout);
    }
    h2.send_request(request.body(()).unwrap(), true).unwrap()
}
// Status, gRPC status and message, and body length of an answer.
async fn answer(
    response: h2::client::ResponseFuture,
) -> (u16, Option<String>, Option<String>, Option<String>) {
    let response = tokio::time::timeout(Duration::from_secs(10), response)
        .await
        .unwrap()
        .unwrap();
    let header = |k: &str| {
        response
            .headers()
            .get(k)
            .map(|v| v.to_str().unwrap().to_owned())
    };
    (
        response.status().as_u16(),
        header("grpc-status"),
        header("grpc-message"),
        header("content-length"),
    )
}

// A cold-start burst for one App registers one waiting observer, which stays
// open until its last request leaves. The proxy bounds the requests it queues
// by the App's waiting limit and answers over it exactly as it does when the
// controller refuses a waiting registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_start_burst_shares_one_waiting_observer() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = backend.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let router = Router::new().route("/", post(|| async { "ok" }));
        axum::serve(backend, router).await.unwrap();
    });
    let (burst, refused) = (id(10, 7), id(10, 8));
    let route = |app: &[u8], host: &str| Route {
        app: app.to_vec(),
        tenant: "default".into(),
        hosts: vec![host.into()],
        protocol: "http".into(),
        wait_ms: 30_000,
        waiting: 3,
        ..Default::default()
    };
    let s = Arc::new(Mock {
        routes: Mutex::new(Routing {
            version: 1,
            routes: vec![route(&burst, "burst.test"), route(&refused, "refused.test")],
            ..Default::default()
        }),
        // Wake never makes a target appear; the test releases it.
        targets: HashMap::new(),
        observations: Mutex::new(HashMap::new()),
        available: AtomicBool::new(true),
        wakes: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        refused: Some(refused.clone()),
        failures: Mutex::default(),
    });
    let control = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", control.local_addr().unwrap());
    let router = Router::new()
        .route("/proxy", get(routes))
        .route("/wafl.AppService/Wake", post(wake))
        .route("/wafl.TrafficService/{method}", post(traffic))
        .with_state(s.clone());
    tokio::spawn(async move { axum::serve(control, router).await.unwrap() });
    let (listen, health, control_listen) = (free(), free(), free());
    let _proxy = Proxy(
        Command::new(env!("CARGO_BIN_EXE_wafl"))
            .args([
                "serve",
                "proxy",
                "--controller",
                &origin,
                "--listen",
                &listen.to_string(),
                "--health",
                &health.to_string(),
                "--control",
                &control_listen.to_string(),
                "--http-only",
            ])
            .env("RUST_LOG", "error")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    until(async || {
        client
            .get(format!("http://{health}/health"))
            .send()
            .await
            .is_ok_and(|r| r.status() == 200)
    })
    .await;
    // Registrations the controller received.
    let registrations = |app: &[u8]| -> Vec<Value> {
        s.observations
            .lock()
            .unwrap()
            .values()
            .filter(|v| v["activation"] == true && v["app"]["id"] == STANDARD.encode(app))
            .cloned()
            .collect()
    };
    let queued = async || -> u64 {
        stats(&client, control_listen).await["apps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["app"]["id"] == STANDARD.encode(&burst))
            .map_or(0, |a| a["waiting"].as_u64().unwrap())
    };
    let gates = async |app: &[u8]| activation(&stats(&client, control_listen).await, app);
    let open = |v: &Value| v["active"] == 1 && v["closed"] == false;
    let (mut h2, connection) = h2::client::handshake(TcpStream::connect(listen).await.unwrap())
        .await
        .unwrap();
    tokio::spawn(connection);

    let (first, mut first_stream) = send(&mut h2, "burst.test", false, None);
    let (second, _) = send(&mut h2, "burst.test", false, None);
    let (third, _) = send(&mut h2, "burst.test", false, None);
    until(async || queued().await == 3).await;
    // Wake repeats while the requests wait.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let waiting = registrations(&burst);
    assert_eq!(waiting.len(), 1, "one observer per request: {waiting:?}");
    let waiting = gates(&burst).await;
    assert!(waiting.len() == 1 && open(&waiting[0]), "{waiting:?}");
    assert!(s.wakes.load(Ordering::SeqCst) >= 1);

    // Over the limit, and as the controller's refusal is answered.
    let (over, _) = send(&mut h2, "burst.test", false, None);
    let (over_grpc, _) = send(&mut h2, "burst.test", true, None);
    let over = (answer(over).await, answer(over_grpc).await);
    let (full, _) = send(&mut h2, "refused.test", false, None);
    let full = answer(full).await;
    let (full_grpc, _) = send(&mut h2, "refused.test", true, None);
    let full = (full, answer(full_grpc).await);
    assert_eq!(over, full);
    assert_eq!(
        over,
        (
            (429, None, None, Some("0".into())),
            (
                200,
                Some("8".into()),
                Some("activation registration unavailable".into()),
                Some("0".into())
            )
        )
    );
    assert!(!registrations(&refused).is_empty());
    assert!(
        gates(&refused)
            .await
            .iter()
            .all(|v| v["closed"] == true && v["active"] == 0),
        "a refused gate was listed open"
    );
    assert_eq!(
        registrations(&burst).len(),
        1,
        "a refused request registered"
    );
    assert_eq!(queued().await, 3);

    // A cancelled request leaves the queue; the others keep the observer.
    first_stream.send_reset(h2::Reason::CANCEL);
    drop(first);
    until(async || queued().await == 2).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(open(&gates(&burst).await[0]));
    let (fourth, _) = send(&mut h2, "burst.test", false, None);
    until(async || queued().await == 3).await;
    assert_eq!(registrations(&burst).len(), 1);

    s.routes.lock().unwrap().routes[0].targets = vec![RouteTarget {
        placement: id(11, 7),
        address: address.clone(),
        ..Default::default()
    }];
    for response in [second, third, fourth] {
        assert_eq!(answer(response).await.0, 200);
    }
    until(async || {
        let waiting = gates(&burst).await;
        waiting.len() == 1 && waiting[0]["active"] == 0 && waiting[0]["closed"] == true
    })
    .await;
    assert_eq!(queued().await, 0);

    // The next cold start registers a new observer.
    s.routes.lock().unwrap().routes[0].targets.clear();
    tokio::time::sleep(Duration::from_millis(750)).await;
    let (late, _) = send(&mut h2, "burst.test", true, Some("700m"));
    until(async || registrations(&burst).len() == 2).await;
    assert_eq!(answer(late).await.1.as_deref(), Some("4"));
    until(async || {
        gates(&burst)
            .await
            .iter()
            .all(|v| v["active"] == 0 && v["closed"] == true)
    })
    .await;
    // Final gates leave the listing after the linger, without any answer.
    until(async || gates(&burst).await.is_empty()).await;
}

// A failed Wake leaves the cold-start request waiting for the next one; only a
// definitive refusal ends it before its deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_start_outlives_a_failed_wake() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = backend.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let router = Router::new().route("/", get(|| async { "ok" }));
        axum::serve(backend, router).await.unwrap();
    });
    let app = id(10, 9);
    let s = Arc::new(Mock {
        routes: Mutex::new(Routing {
            version: 1,
            routes: vec![Route {
                app: app.clone(),
                tenant: "default".into(),
                hosts: vec!["wake.test".into()],
                protocol: "http".into(),
                wait_ms: 10_000,
                ..Default::default()
            }],
            ..Default::default()
        }),
        targets: HashMap::from([(
            app,
            RouteTarget {
                placement: id(11, 9),
                address,
                ..Default::default()
            },
        )]),
        observations: Mutex::default(),
        available: AtomicBool::new(true),
        wakes: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        refused: None,
        failures: Mutex::new(vec![StatusCode::SERVICE_UNAVAILABLE, StatusCode::NOT_FOUND]),
    });
    let control = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", control.local_addr().unwrap());
    let router = Router::new()
        .route("/proxy", get(routes))
        .route("/wafl.AppService/Wake", post(wake))
        .route("/wafl.TrafficService/{method}", post(traffic))
        .with_state(s.clone());
    tokio::spawn(async move { axum::serve(control, router).await.unwrap() });
    let (listen, health, control_listen) = (free(), free(), free());
    let _proxy = Proxy(
        Command::new(env!("CARGO_BIN_EXE_wafl"))
            .args(["serve", "proxy", "--http-only", "--controller", &origin])
            .args(["--listen", &listen.to_string()])
            .args(["--health", &health.to_string()])
            .args(["--control", &control_listen.to_string()])
            .env("RUST_LOG", "error")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    until(async || {
        client
            .get(format!("http://{health}/health"))
            .send()
            .await
            .is_ok_and(|r| r.status() == 200)
    })
    .await;
    let request = async || {
        client
            .get(format!("http://{listen}/"))
            .header("host", "wake.test")
            .send()
            .await
            .unwrap()
            .status()
    };
    assert_eq!(request().await, 503);
    assert_eq!(s.wakes.load(Ordering::SeqCst), 1);
    assert_eq!(request().await, 200);
    assert_eq!(s.wakes.load(Ordering::SeqCst), 3);
}

// An App with the lobby on answers browser navigations with the page after the
// grace and serves the paths the page reads; everything else is as without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lobby_answers_navigations_during_cold_start() {
    const READY: &str = "/.well-known/wafl/lobby/ready";
    const STAGE: &str = "/.well-known/wafl/lobby/stage";
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = RouteTarget {
        placement: id(11, 10),
        address: backend.local_addr().unwrap().to_string(),
        ..Default::default()
    };
    tokio::spawn(async move {
        let echo = async |uri: http::Uri| uri.path().to_owned();
        axum::serve(backend, Router::new().fallback(echo))
            .await
            .unwrap();
    });
    let s = Arc::new(Mock {
        routes: Mutex::new(Routing {
            version: 1,
            routes: vec![
                Route {
                    app: id(10, 10),
                    tenant: "default".into(),
                    hosts: vec!["lobby.test".into()],
                    protocol: "http".into(),
                    wait_ms: 2000,
                    lobby: true,
                    stage: "preparing".into(),
                    ..Default::default()
                },
                Route {
                    app: id(10, 11),
                    tenant: "default".into(),
                    hosts: vec!["plain.test".into()],
                    protocol: "http".into(),
                    wait_ms: 2000,
                    targets: vec![RouteTarget {
                        placement: id(11, 11),
                        ..target.clone()
                    }],
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
        // Wake never makes a target appear; the test releases it.
        targets: HashMap::new(),
        observations: Mutex::default(),
        available: AtomicBool::new(true),
        wakes: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        refused: None,
        failures: Mutex::default(),
    });
    let control = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", control.local_addr().unwrap());
    let router = Router::new()
        .route("/proxy", get(routes))
        .route("/wafl.AppService/Wake", post(wake))
        .route("/wafl.TrafficService/{method}", post(traffic))
        .with_state(s.clone());
    tokio::spawn(async move { axum::serve(control, router).await.unwrap() });
    let (listen, health, control_listen) = (free(), free(), free());
    let _proxy = Proxy(
        Command::new(env!("CARGO_BIN_EXE_wafl"))
            .args(["serve", "proxy", "--http-only", "--controller", &origin])
            .args(["--listen", &listen.to_string()])
            .args(["--health", &health.to_string()])
            .args(["--control", &control_listen.to_string()])
            .env("RUST_LOG", "error")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    until(async || {
        client
            .get(format!("http://{health}/health"))
            .send()
            .await
            .is_ok_and(|r| r.status() == 200)
    })
    .await;
    let request = |host: &str, path: &str| {
        client
            .get(format!("http://{listen}{path}"))
            .header("host", host)
    };
    let navigate = || {
        request("lobby.test", "/page")
            .header("sec-fetch-mode", "navigate")
            .header("sec-fetch-dest", "document")
    };

    let response = request("lobby.test", STAGE).send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"stage":"preparing","ready":false})
    );
    assert_eq!(s.wakes.load(Ordering::SeqCst), 0);

    // The page after the grace, over HTTP/2 too; others wait for waitMs.
    let (mut h2, connection) = h2::client::handshake(TcpStream::connect(listen).await.unwrap())
        .await
        .unwrap();
    tokio::spawn(connection);
    let page = http::Request::get("http://lobby.test/page")
        .header("sec-fetch-mode", "navigate")
        .header("sec-fetch-dest", "document")
        .body(())
        .unwrap();
    let start = std::time::Instant::now();
    let timed = async |request: reqwest::RequestBuilder| {
        let response = request.send().await.unwrap();
        (response, start.elapsed())
    };
    let (page, (lobby, grace), (fetch, fetched), (ready, waited)) = tokio::join!(
        h2.send_request(page, true).unwrap().0,
        timed(navigate()),
        timed(request("lobby.test", "/page").header("sec-fetch-mode", "cors")),
        timed(request("lobby.test", READY)),
    );
    assert_eq!(lobby.status(), 503);
    assert_eq!(lobby.headers()["content-type"], "text/html; charset=utf-8");
    assert_eq!(lobby.headers()["cache-control"], "no-store");
    assert_eq!(lobby.headers()["retry-after"], "1");
    let lobby = lobby.text().await.unwrap();
    assert!(lobby.contains("/.well-known/wafl/lobby/"));
    let (page, mut stream) = page.unwrap().into_parts();
    assert_eq!(page.status, 503);
    let mut body = Vec::new();
    while let Some(chunk) = stream.data().await {
        body.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(body, lobby.as_bytes());
    let (second, limit) = (Duration::from_secs(1), Duration::from_secs(2));
    assert!((second..limit).contains(&grace), "{grace:?}");
    assert!(fetch.status() == 504 && ready.status() == 504);
    assert!(fetched >= limit && waited >= limit);

    // A target within the grace takes the navigation; `ready` is not forwarded.
    let release = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        s.routes.lock().unwrap().routes[0].targets = vec![target];
    };
    let (page, ready, ()) = tokio::join!(
        navigate().send(),
        request("lobby.test", READY).send(),
        release
    );
    let (page, ready) = (page.unwrap(), ready.unwrap());
    assert_eq!(page.status(), 200);
    assert_eq!(page.text().await.unwrap(), "/page");
    assert_eq!(ready.status(), 204);
    assert_eq!(ready.headers()["cache-control"], "no-store");
    let stage = request("lobby.test", STAGE).send().await.unwrap();
    assert_eq!(stage.json::<Value>().await.unwrap()["ready"], true);

    // Without the lobby the paths belong to the App.
    for path in [READY, STAGE] {
        let response = request("plain.test", path).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), path);
    }
}
