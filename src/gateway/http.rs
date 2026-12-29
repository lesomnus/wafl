use super::state::{Failure, Key, State, Target};
use async_trait::async_trait;
use bytes::Bytes;
use pingora::{
    Error, ErrorType, Result,
    http::{RequestHeader, ResponseHeader},
    prelude::{HttpPeer, ProxyHttp, Session},
};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) struct Http {
    pub state: Arc<State>,
    pub health: bool,
}
#[derive(Default)]
pub(super) struct Context {
    target: Option<Target>,
    deadline: Option<Instant>,
}

pub(super) fn grpc_timeout(value: &str) -> Option<Duration> {
    if !(2..=9).contains(&value.len()) {
        return None;
    }
    let (digits, unit) = value.split_at(value.len() - 1);
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = digits.parse::<u64>().ok()?;
    let nanos = match unit {
        "H" => 3_600_000_000_000,
        "M" => 60_000_000_000,
        "S" => 1_000_000_000,
        "m" => 1_000_000,
        "u" => 1_000,
        "n" => 1,
        _ => return None,
    };
    Some(Duration::from_nanos(n.saturating_mul(nanos)))
}
/// What a request asks of an App with the lobby on; other requests are None.
enum Lobby {
    /// A browser navigation, answered with the page when no target is ready.
    Page,
    Ready,
    Stage,
}
fn lobby(request: &RequestHeader) -> Option<Lobby> {
    let is = |name, value| request.headers.get(name).is_some_and(|v| v == value);
    if request.method != http::Method::GET {
        return None;
    }
    match request.uri.path() {
        "/.well-known/wafl/lobby/ready" => Some(Lobby::Ready),
        "/.well-known/wafl/lobby/stage" => Some(Lobby::Stage),
        _ if is("sec-fetch-mode", "navigate") && is("sec-fetch-dest", "document") => {
            Some(Lobby::Page)
        }
        // Browsers send no Sec-Fetch-* over plain HTTP, only these.
        _ if request.headers.get("sec-fetch-mode").is_none()
            && is("upgrade-insecure-requests", "1")
            && request
                .headers
                .get("accept")
                .is_some_and(|v| v.to_str().is_ok_and(|v| v.contains("text/html"))) =>
        {
            Some(Lobby::Page)
        }
        _ => None,
    }
}
async fn answer(
    session: &mut Session,
    status: u16,
    headers: &[(&'static str, &str)],
    body: Bytes,
) -> Result<bool> {
    let mut response = ResponseHeader::build(status, None)?;
    response.insert_header("cache-control", "no-store")?;
    for (name, value) in headers {
        response.insert_header(*name, *value)?;
    }
    if status != 204 {
        response.insert_header("content-length", body.len().to_string())?;
    }
    let end = body.is_empty();
    session
        .write_response_header(Box::new(response), end)
        .await?;
    if !end {
        session.write_response_body(Some(body), true).await?;
    }
    Ok(true)
}
async fn reject(session: &mut Session, Failure(status, message): Failure) -> Result<bool> {
    let grpc = session
        .req_header()
        .headers
        .get("content-type")
        .is_some_and(|v| v.as_bytes().starts_with(b"application/grpc"));
    let mut response = ResponseHeader::build(if grpc { 200 } else { status }, None)?;
    response.insert_header("content-length", "0")?;
    if grpc {
        response.insert_header("content-type", "application/grpc")?;
        response.insert_header(
            "grpc-status",
            match status {
                504 => "4",
                429 => "8",
                400 => "3",
                _ => "14",
            },
        )?;
        response.insert_header("grpc-message", message)?;
    }
    session
        .write_response_header(Box::new(response), true)
        .await?;
    Ok(true)
}
#[async_trait]
impl ProxyHttp for Http {
    type CTX = Context;
    fn new_ctx(&self) -> Context {
        Context::default()
    }
    async fn request_filter(&self, session: &mut Session, ctx: &mut Context) -> Result<bool> {
        if self.health {
            return reject(
                session,
                Failure(
                    if self.state.healthy() { 200 } else { 503 },
                    "proxy readiness",
                ),
            )
            .await;
        }
        let host = session
            .req_header()
            .uri
            .authority()
            .map(|v| v.as_str())
            .or_else(|| {
                session
                    .req_header()
                    .headers
                    .get("host")
                    .and_then(|v| v.to_str().ok())
            })
            .unwrap_or("");
        let host = host
            .parse::<http::uri::Authority>()
            .map(|a| a.host().to_ascii_lowercase());
        let Ok(host) = host else {
            return reject(session, Failure(400, "invalid request authority")).await;
        };
        if let Some(value) = session.req_header().headers.get("grpc-timeout") {
            let Some(timeout) = value.to_str().ok().and_then(grpc_timeout) else {
                return reject(session, Failure(400, "invalid grpc-timeout")).await;
            };
            ctx.deadline = Instant::now().checked_add(timeout);
        }
        let key = Key::Host(host);
        let lobby = lobby(session.req_header())
            .and_then(|lobby| self.state.lobby(&key).map(|route| (lobby, route)));
        let mut deadline = ctx.deadline;
        match &lobby {
            Some((Lobby::Stage, route)) => {
                let body = json!({"stage": route.stage, "ready": !route.targets.is_empty()});
                let headers = [("content-type", "application/json")];
                return answer(session, 200, &headers, body.to_string().into()).await;
            }
            Some((Lobby::Page, _)) => {
                let grace = Instant::now() + Duration::from_secs(1);
                deadline = Some(deadline.map_or(grace, |d| d.min(grace)));
            }
            _ => {}
        }
        let selection = self.state.target(key, deadline);
        let target = if let Some(closed) = session.downstream_session.watch_h2_stream_close() {
            tokio::select! {result=selection=>result,_=closed=>return Ok(true)}
        } else {
            selection.await
        };
        match (target, lobby) {
            (Ok(target), Some((Lobby::Ready, _))) => {
                drop(target);
                answer(session, 204, &[], Bytes::new()).await
            }
            (Err(Failure(504, _)), Some((Lobby::Page, _))) => {
                let headers = [
                    ("content-type", "text/html; charset=utf-8"),
                    ("retry-after", "1"),
                ];
                let page = Bytes::from_static(include_bytes!("lobby.html"));
                answer(session, 503, &headers, page).await
            }
            (Ok(target), _) => {
                ctx.target = Some(target);
                session.set_keepalive(Some(60));
                Ok(false)
            }
            (Err(error), _) => reject(session, error).await,
        }
    }
    async fn upstream_peer(
        &self,
        _session: &mut Session,
        ctx: &mut Context,
    ) -> Result<Box<HttpPeer>> {
        let target = ctx
            .target
            .as_ref()
            .ok_or_else(|| Error::explain(ErrorType::HTTPStatus(503), "no admitted target"))?;
        let mut peer = HttpPeer::new(&target.endpoint.address, false, String::new());
        peer.group_key = target.group_key;
        peer.options.connection_timeout = Some(Duration::from_secs(5));
        peer.options.total_connection_timeout = Some(Duration::from_secs(5));
        peer.options.idle_timeout = Some(Duration::from_secs(60));
        if target.protocol == "h2c" {
            peer.options.set_http_version(2, 2);
        }
        Ok(Box::new(peer))
    }
    async fn upstream_request_filter(
        &self,
        _session: &mut Session,
        request: &mut RequestHeader,
        ctx: &mut Context,
    ) -> Result<()> {
        request.remove_header("wafl-instance");
        if let Some(deadline) = ctx.deadline {
            let millis = deadline
                .saturating_duration_since(Instant::now())
                .as_millis()
                .max(1);
            // Round up to seconds for deadlines beyond the eight-digit wire bound.
            let value = if millis <= 99_999_999 {
                format!("{millis}m")
            } else {
                format!("{}S", millis.div_ceil(1000).min(99_999_999))
            };
            request.insert_header("grpc-timeout", value)?;
        }
        Ok(())
    }
    async fn logging(&self, _session: &mut Session, _error: Option<&Error>, ctx: &mut Context) {
        ctx.target.take();
    }
}

// Keep Pingora's protocol engine while bounding every HTTP/2 stream during
// process drain. Cancelling the owned session drops its admission guard before
// the reporting runtime stops, including streams whose application never ends.
pub(super) struct Transport {
    pub inner: Arc<pingora::proxy::HttpProxy<Http>>,
    pub grace: u64,
}
#[async_trait]
impl pingora::apps::HttpServerApp for Transport {
    async fn process_new_http(
        self: &Arc<Self>,
        session: pingora::protocols::http::ServerSession,
        shutdown: &pingora::server::ShutdownWatch,
    ) -> Option<pingora::apps::ReusedHttpStream> {
        if *shutdown.borrow() {
            return None;
        }
        let mut signal = shutdown.clone();
        let request = self.inner.process_new_http(session, shutdown);
        tokio::pin!(request);
        tokio::select! {
            result=&mut request=>result,
            _=signal.changed()=>tokio::time::timeout(Duration::from_secs(self.grace),request).await.ok().flatten(),
        }
    }
    fn server_options(&self) -> Option<&pingora::apps::HttpServerOptions> {
        self.inner.server_options.as_ref()
    }
    fn h2_options(&self) -> Option<pingora::protocols::http::v2::server::H2Options> {
        self.inner.h2_options.clone()
    }
    async fn http_cleanup(&self) {
        self.inner.http_cleanup().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn grpc_deadline_contract() {
        assert_eq!(grpc_timeout("10m"), Some(Duration::from_millis(10)));
        assert_eq!(grpc_timeout("1S"), Some(Duration::from_secs(1)));
        assert!(grpc_timeout("99999999H").is_some());
        for v in ["", "10", "1x", "123456789S", "-1S"] {
            assert_eq!(grpc_timeout(v), None);
        }
    }
    #[test]
    fn lobby_page_is_for_browser_navigations() {
        let page = |method: &str, headers: &[(&'static str, &str)]| {
            let mut request = RequestHeader::build(method, b"/", None).unwrap();
            for (name, value) in headers {
                request.insert_header(*name, *value).unwrap();
            }
            matches!(lobby(&request), Some(Lobby::Page))
        };
        let secure = [
            ("sec-fetch-mode", "navigate"),
            ("sec-fetch-dest", "document"),
        ];
        let plain = [
            ("upgrade-insecure-requests", "1"),
            ("accept", "text/html,*/*;q=0.8"),
        ];
        assert!(page("GET", &secure));
        assert!(page("GET", &plain));
        assert!(!page("POST", &secure));
        assert!(!page("GET", &[("accept", "text/html")]));
        assert!(!page(
            "GET",
            &[("sec-fetch-mode", "navigate"), ("sec-fetch-dest", "iframe")]
        ));
        // A fetch() names its mode, so the plain-HTTP headers do not apply.
        assert!(!page(
            "GET",
            &[("sec-fetch-mode", "cors"), plain[0], plain[1]]
        ));
    }
}
