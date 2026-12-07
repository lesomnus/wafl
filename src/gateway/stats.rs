use super::state::State;
use async_trait::async_trait;
use pingora::{apps::http_app::ServeHttp, protocols::http::ServerSession};
use std::sync::Arc;

/// Control listener. It reveals per-App load, so it is bound apart from every
/// App-facing listener and must only be reachable by the controller.
pub(super) struct Stats {
    pub state: Arc<State>,
}
#[async_trait]
impl ServeHttp for Stats {
    async fn response(&self, session: &mut ServerSession) -> http::Response<Vec<u8>> {
        let request = session.req_header();
        let (status, body) = if request.uri.path() != "/stats" {
            (404, vec![])
        } else if request.method != http::Method::GET {
            (405, vec![])
        } else {
            (200, serde_json::to_vec(&self.state.stats()).unwrap())
        };
        let mut response = http::Response::builder()
            .status(status)
            .header("content-length", body.len());
        if status == 200 {
            response = response.header("content-type", "application/json");
        }
        response.body(body).unwrap()
    }
}
