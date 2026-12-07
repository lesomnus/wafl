use super::state::State;
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Request, Response, body::Incoming, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use pingora::{server::ShutdownWatch, services::background::BackgroundService};
use std::{convert::Infallible, sync::Arc, sync::Mutex, time::Duration};

/// Control listener. It reveals per-App load, so it is bound apart from every
/// App-facing listener and must only be reachable by the controller.
///
/// Pingora stops every listening service when shutdown starts, but the leader
/// learns that a gate ended only by reading it here. This listener therefore
/// runs as a background service that ignores shutdown and answers until the
/// process exits, after the grace period.
pub(super) struct Stats {
    pub state: Arc<State>,
    pub listener: Mutex<Option<std::net::TcpListener>>,
}
impl Stats {
    pub fn bind(state: Arc<State>, address: std::net::SocketAddr) -> anyhow::Result<Self> {
        let listener = std::net::TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            state,
            listener: Mutex::new(Some(listener)),
        })
    }
}
fn respond(state: &State, request: &Request<Incoming>) -> Response<Full<Bytes>> {
    let (status, body) = if request.uri().path() != "/stats" {
        (404, vec![])
    } else if request.method() != http::Method::GET {
        (405, vec![])
    } else {
        (200, serde_json::to_vec(&state.stats()).unwrap())
    };
    let mut response = Response::builder().status(status);
    if status == 200 {
        response = response.header("content-type", "application/json");
    }
    response.body(Full::new(Bytes::from(body))).unwrap()
}
#[async_trait]
impl BackgroundService for Stats {
    async fn start(&self, _shutdown: ShutdownWatch) {
        let Some(listener) = self.listener.lock().unwrap().take() else {
            return;
        };
        let listener = match tokio::net::TcpListener::from_std(listener) {
            Ok(listener) => listener,
            Err(error) => {
                log::error!("statistics listener: {error}");
                return;
            }
        };
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) => {
                    log::warn!("statistics accept: {error}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let state = self.state.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<Incoming>| {
                    let response = respond(&state, &request);
                    async move { Ok::<_, Infallible>(response) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .timer(TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(10))
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    }
}
