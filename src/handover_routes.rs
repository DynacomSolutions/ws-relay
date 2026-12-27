use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use http::header::{CONNECTION, HOST};
use http::{Method, Request, Uri};
use http_body_util::{BodyExt, Empty};
use hyper::client::conn::http1 as client_http1;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::config::UpstreamTarget;

const ROUTES_POLL_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_ROUTES_BODY_BYTES: usize = 262_144;

/// Parsed snapshot of `t3-init`'s `/handover-routes` JSON payload.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HandoverRoutesSnapshot {
    /// Active pod HTTP target (Pod B during a blue-green handover, or the sole active pod).
    pub active_target: Option<UpstreamTarget>,
    /// Map of `threadId -> draining pod HTTP target` for active turns still completing on Pod A.
    pub pinned_threads: HashMap<String, UpstreamTarget>,
}

#[derive(Debug, Deserialize)]
struct RawHandoverRoutes {
    #[serde(rename = "activeTarget")]
    active_target: Option<String>,
    #[serde(rename = "pinnedThreads", default)]
    pinned_threads: HashMap<String, String>,
}

impl HandoverRoutesSnapshot {
    /// Parse a `/handover-routes` JSON body. Invalid target URLs are ignored rather than
    /// rejecting the entire snapshot.
    pub fn parse_json(raw: &str) -> Result<Self, String> {
        let parsed: RawHandoverRoutes =
            serde_json::from_str(raw).map_err(|e| format!("invalid handover routes JSON: {e}"))?;
        let active_target = parsed
            .active_target
            .as_deref()
            .and_then(|u| UpstreamTarget::parse(u).ok());
        let mut pinned_threads = HashMap::new();
        for (tid, url) in parsed.pinned_threads {
            if tid.is_empty() {
                continue;
            }
            if let Ok(target) = UpstreamTarget::parse(&url) {
                pinned_threads.insert(tid, target);
            }
        }
        Ok(Self {
            active_target,
            pinned_threads,
        })
    }
}

/// Shared, thread-safe blue-green handover routing table updated by a background poller.
#[derive(Debug)]
pub struct HandoverRouter {
    fallback: UpstreamTarget,
    routes_url: Option<String>,
    poll_interval: Duration,
    state: RwLock<HandoverRoutesSnapshot>,
}

impl HandoverRouter {
    pub fn new(
        fallback: UpstreamTarget,
        routes_url: Option<String>,
        poll_interval: Duration,
    ) -> Self {
        Self {
            fallback,
            routes_url,
            poll_interval,
            state: RwLock::new(HandoverRoutesSnapshot::default()),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.routes_url.is_some()
    }

    /// Update the live snapshot directly (used by the poller and unit tests).
    pub fn update(&self, snapshot: HandoverRoutesSnapshot) {
        if let Ok(mut guard) = self.state.write() {
            *guard = snapshot;
        }
    }

    /// Clear the live snapshot back to fallback-only routing.
    pub fn clear(&self) {
        self.update(HandoverRoutesSnapshot::default());
    }

    /// Return the current default target: `activeTarget` (Pod B) when known, otherwise the
    /// configured static `--upstream` fallback.
    pub fn active_target(&self) -> UpstreamTarget {
        if let Ok(guard) = self.state.read()
            && let Some(ref active) = guard.active_target
        {
            return active.clone();
        }
        self.fallback.clone()
    }

    /// Resolve the upstream target for a request carrying an optional `thread_id`.
    /// - If `thread_id` is currently pinned to a draining pod (Pod A), returns that pod's target.
    /// - Otherwise returns `active_target()` (Pod B when ready, else static `--upstream`).
    pub fn resolve_for_thread(&self, thread_id: Option<&str>) -> UpstreamTarget {
        if let Ok(guard) = self.state.read() {
            if let Some(tid) = thread_id
                && let Some(pinned) = guard.pinned_threads.get(tid)
            {
                return pinned.clone();
            }
            if let Some(ref active) = guard.active_target {
                return active.clone();
            }
        }
        self.fallback.clone()
    }

    /// Return true if `thread_id` is currently pinned to a draining pod.
    pub fn is_thread_pinned(&self, thread_id: &str) -> bool {
        self.state
            .read()
            .ok()
            .is_some_and(|g| g.pinned_threads.contains_key(thread_id))
    }

    /// Current number of pinned active threads (for diagnostics/tests).
    pub fn pinned_count(&self) -> usize {
        self.state
            .read()
            .ok()
            .map(|g| g.pinned_threads.len())
            .unwrap_or(0)
    }

    /// Spawn the background poller task if `routes_url` is configured.
    pub fn spawn_poller(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let url = self.routes_url.clone()?;
        let router = Arc::clone(self);
        let interval = self.poll_interval.max(Duration::from_millis(100));
        Some(tokio::spawn(async move {
            let mut last_logged_active: Option<String> = None;
            let mut last_pinned_count: usize = 0;
            let mut consecutive_failures: u32 = 0;
            loop {
                match fetch_handover_routes(&url).await {
                    Ok(snapshot) => {
                        consecutive_failures = 0;
                        let active_str =
                            snapshot.active_target.as_ref().map(|t| t.authority.clone());
                        let pinned_len = snapshot.pinned_threads.len();
                        if active_str != last_logged_active || pinned_len != last_pinned_count {
                            info!(
                                active_target = active_str.as_deref().unwrap_or("fallback"),
                                pinned_threads = pinned_len,
                                "updated blue-green handover routes"
                            );
                            last_logged_active = active_str;
                            last_pinned_count = pinned_len;
                        }
                        router.update(snapshot);
                    }
                    Err(err) => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        if consecutive_failures == 1 || consecutive_failures.is_multiple_of(30) {
                            warn!(
                                url = %url,
                                failures = consecutive_failures,
                                error = %err,
                                "handover routes poll failed; keeping fallback/last routes"
                            );
                        } else {
                            debug!(url = %url, error = %err, "handover routes poll failed");
                        }
                        // After 5 consecutive poll failures, clear stale routes so traffic falls
                        // back to the static `--upstream` Service rather than a dead pod IP.
                        if consecutive_failures >= 5 {
                            router.clear();
                            last_logged_active = None;
                            last_pinned_count = 0;
                        }
                    }
                }
                tokio::select! {
                    _ = tokio::time::sleep(interval) => {}
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
        }))
    }
}

/// Extract a T3 `threadId` from an HTTP request's headers, query string, or path.
///
/// Checks (in priority order):
/// 1. `x-t3-thread-id` header
/// 2. `threadId` or `thread_id` query parameter
/// 3. `/threads/<id>` or `/api/threads/<id>` path segment
pub fn extract_thread_id_from_http(headers: &http::HeaderMap, uri: &Uri) -> Option<String> {
    if let Some(val) = headers.get("x-t3-thread-id")
        && let Ok(s) = val.to_str()
    {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(query) = uri.query() {
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && (k == "threadId" || k == "thread_id")
                && !v.is_empty()
            {
                return Some(v.to_string());
            }
        }
    }
    let segments: Vec<&str> = uri.path().split('/').filter(|s| !s.is_empty()).collect();
    for pair in segments.windows(2) {
        if pair[0] == "threads" && !pair[1].is_empty() {
            return Some(pair[1].to_string());
        }
    }
    None
}

async fn fetch_handover_routes(raw_url: &str) -> Result<HandoverRoutesSnapshot, String> {
    let target = UpstreamTarget::parse(raw_url)?;
    let uri: Uri = raw_url
        .parse()
        .map_err(|e| format!("invalid routes URL '{raw_url}': {e}"))?;
    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/handover-routes");

    let addr = target.socket_addr_string();
    let stream = tokio::time::timeout(ROUTES_POLL_TIMEOUT, TcpStream::connect(&addr))
        .await
        .map_err(|_| format!("connect timeout to {addr}"))?
        .map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_nodelay(true);

    let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| format!("http1 handshake {addr}: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method(Method::GET)
        .uri(path_and_query)
        .header(HOST, target.authority.as_str())
        .header(CONNECTION, "close")
        .body(Empty::<bytes::Bytes>::new())
        .map_err(|e| format!("build request: {e}"))?;

    let resp = tokio::time::timeout(ROUTES_POLL_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| format!("request timeout to {addr}"))?
        .map_err(|e| format!("send request to {addr}: {e}"))?;

    if !resp.status().is_success() {
        return Err(format!("non-2xx status {} from {raw_url}", resp.status()));
    }

    let body = tokio::time::timeout(ROUTES_POLL_TIMEOUT, resp.into_body().collect())
        .await
        .map_err(|_| format!("body read timeout from {addr}"))?
        .map_err(|e| format!("body read error from {addr}: {e}"))?
        .to_bytes();
    if body.len() > MAX_ROUTES_BODY_BYTES {
        return Err(format!(
            "handover routes body too large ({} bytes)",
            body.len()
        ));
    }
    let text =
        std::str::from_utf8(&body).map_err(|e| format!("handover routes body not UTF-8: {e}"))?;
    HandoverRoutesSnapshot::parse_json(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderMap;

    #[test]
    fn resolves_active_target_for_unpinned_and_draining_pod_for_pinned_threads() {
        let fallback = UpstreamTarget::parse("http://127.0.0.1:3773").unwrap();
        let router = HandoverRouter::new(fallback.clone(), None, Duration::from_millis(500));

        // Before any snapshot, everything routes to fallback.
        assert_eq!(router.resolve_for_thread(None).authority, "127.0.0.1:3773");
        assert_eq!(
            router.resolve_for_thread(Some("t-1")).authority,
            "127.0.0.1:3773"
        );

        // Pod B becomes active while Pod A drains t-1 and t-2.
        let snap = HandoverRoutesSnapshot::parse_json(
            r#"{
                "activeTarget": "http://10.42.0.11:3773",
                "pinnedThreads": {
                    "t-1": "http://10.42.0.10:3773",
                    "t-2": "http://10.42.0.10:3773"
                },
                "pods": []
            }"#,
        )
        .unwrap();
        router.update(snap);

        // New connections, MCP requests (no threadId), idle threads, and new turns go to Pod B.
        assert_eq!(router.resolve_for_thread(None).authority, "10.42.0.11:3773");
        assert_eq!(
            router.resolve_for_thread(Some("t-idle")).authority,
            "10.42.0.11:3773"
        );
        // Pinned active threads stay on Pod A.
        assert_eq!(
            router.resolve_for_thread(Some("t-1")).authority,
            "10.42.0.10:3773"
        );
        assert_eq!(
            router.resolve_for_thread(Some("t-2")).authority,
            "10.42.0.10:3773"
        );
        assert!(router.is_thread_pinned("t-1"));
        assert!(!router.is_thread_pinned("t-idle"));

        // When t-1 finishes its turn on Pod A, it flips immediately to Pod B while t-2 stays on Pod A.
        let snap2 = HandoverRoutesSnapshot::parse_json(
            r#"{
                "activeTarget": "http://10.42.0.11:3773",
                "pinnedThreads": {
                    "t-2": "http://10.42.0.10:3773"
                },
                "pods": []
            }"#,
        )
        .unwrap();
        router.update(snap2);
        assert_eq!(
            router.resolve_for_thread(Some("t-1")).authority,
            "10.42.0.11:3773"
        );
        assert_eq!(
            router.resolve_for_thread(Some("t-2")).authority,
            "10.42.0.10:3773"
        );

        // Once Pod A drains completely (0 pinned threads), all threads go to Pod B.
        router.update(
            HandoverRoutesSnapshot::parse_json(
                r#"{"activeTarget": "http://10.42.0.11:3773", "pinnedThreads": {}}"#,
            )
            .unwrap(),
        );
        assert_eq!(router.pinned_count(), 0);
        assert_eq!(
            router.resolve_for_thread(Some("t-2")).authority,
            "10.42.0.11:3773"
        );
    }

    #[test]
    fn extracts_thread_id_from_header_query_or_path() {
        let mut headers = HeaderMap::new();
        headers.insert("x-t3-thread-id", "hdr-thread".parse().unwrap());
        let uri: Uri = "/api/threads/path-thread?threadId=query-thread"
            .parse()
            .unwrap();
        assert_eq!(
            extract_thread_id_from_http(&headers, &uri).as_deref(),
            Some("hdr-thread")
        );

        let empty = HeaderMap::new();
        assert_eq!(
            extract_thread_id_from_http(&empty, &uri).as_deref(),
            Some("query-thread")
        );

        let path_only: Uri = "/api/threads/path-thread/messages".parse().unwrap();
        assert_eq!(
            extract_thread_id_from_http(&empty, &path_only).as_deref(),
            Some("path-thread")
        );

        let no_thread: Uri = "/mcp".parse().unwrap();
        assert_eq!(extract_thread_id_from_http(&empty, &no_thread), None);
    }
}
