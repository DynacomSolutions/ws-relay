use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use http::header::{CONNECTION, CONTENT_LENGTH, HOST};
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
    #[serde(
        rename = "activeTarget",
        deserialize_with = "deserialize_required_nullable_string"
    )]
    active_target: Option<String>,
    #[serde(rename = "pinnedThreads")]
    pinned_threads: HashMap<String, String>,
}

fn deserialize_required_nullable_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer)
}

impl HandoverRoutesSnapshot {
    /// Parse a `/handover-routes` JSON body. Rejects the snapshot if `activeTarget` or any
    /// `pinnedThreads` target URL is invalid so malformed payloads count as failed polls rather
    /// than silently clearing known-good routes.
    pub fn parse_json(raw: &str) -> Result<Self, String> {
        let parsed: RawHandoverRoutes =
            serde_json::from_str(raw).map_err(|e| format!("invalid handover routes JSON: {e}"))?;
        let active_target = match parsed.active_target.as_deref() {
            Some(u) => Some(
                UpstreamTarget::parse_http(u)
                    .map_err(|err| format!("invalid activeTarget in handover routes: {err}"))?,
            ),
            None => None,
        };
        let mut pinned_threads = HashMap::new();
        for (tid, url) in parsed.pinned_threads {
            if tid.is_empty() {
                continue;
            }
            let target = UpstreamTarget::parse_http(&url)
                .map_err(|err| format!("invalid pinnedThreads target for '{tid}': {err}"))?;
            pinned_threads.insert(tid, target);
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
                let poll_result = tokio::select! {
                    res = fetch_handover_routes(&url) => res,
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                };
                match poll_result {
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

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Panic-free percent-decoder for URI query parameter values and path segments.
/// Valid `%XX` hex escapes are decoded; malformed escapes are preserved literally and invalid
/// UTF-8 sequences are replaced lossily.
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Extract a T3 `threadId` from an HTTP request's headers, query string, or path.
///
/// Checks (in priority order):
/// 1. `x-t3-thread-id` header
/// 2. `threadId` or `thread_id` query parameter (percent-decoded)
/// 3. `/threads/<id>` or `/api/threads/<id>` path segment (percent-decoded)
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
                let decoded = percent_decode(v);
                if !decoded.is_empty() {
                    return Some(decoded);
                }
            }
        }
    }
    let segments: Vec<&str> = uri.path().split('/').filter(|s| !s.is_empty()).collect();
    for pair in segments.windows(2) {
        if pair[0] == "threads" && !pair[1].is_empty() {
            let decoded = percent_decode(pair[1]);
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
    }
    None
}

async fn fetch_handover_routes(raw_url: &str) -> Result<HandoverRoutesSnapshot, String> {
    let target = UpstreamTarget::parse_http(raw_url)?;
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

    if let Some(cl) = resp
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        && cl > MAX_ROUTES_BODY_BYTES as u64
    {
        return Err(format!(
            "handover routes body too large (Content-Length {cl} exceeds {MAX_ROUTES_BODY_BYTES} bytes)"
        ));
    }

    let mut body_stream = resp.into_body();
    let body = tokio::time::timeout(ROUTES_POLL_TIMEOUT, async {
        let mut buf = Vec::new();
        while let Some(frame_res) = body_stream.frame().await {
            let frame = frame_res.map_err(|e| format!("body read error from {addr}: {e}"))?;
            if let Some(data) = frame.data_ref() {
                if buf.len().saturating_add(data.len()) > MAX_ROUTES_BODY_BYTES {
                    return Err(format!(
                        "handover routes body too large (exceeds {MAX_ROUTES_BODY_BYTES} bytes)"
                    ));
                }
                buf.extend_from_slice(data);
            }
        }
        Ok::<_, String>(buf)
    })
    .await
    .map_err(|_| format!("body read timeout from {addr}"))??;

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

    #[test]
    fn m2_extracts_percent_encoded_thread_ids_without_panicking() {
        let empty = HeaderMap::new();

        // Query param percent-encoded thread ID (e.g. mcp%3Aabc-123 -> mcp:abc-123).
        let q_uri: Uri = "/ws?threadId=mcp%3Aabc-123&other=1".parse().unwrap();
        assert_eq!(
            extract_thread_id_from_http(&empty, &q_uri).as_deref(),
            Some("mcp:abc-123")
        );

        // Path segment percent-encoded thread ID.
        let p_uri: Uri = "/api/threads/mcp%3Aabc-123/messages".parse().unwrap();
        assert_eq!(
            extract_thread_id_from_http(&empty, &p_uri).as_deref(),
            Some("mcp:abc-123")
        );

        // Lowercase hex and malformed escapes do not panic and decode valid sequences cleanly.
        assert_eq!(percent_decode("mcp%3aabc%2F123"), "mcp:abc/123");
        assert_eq!(percent_decode("bad%ZZ%2%"), "bad%ZZ%2%");
    }

    #[test]
    fn m5_parse_json_rejects_invalid_active_target_and_pinned_target() {
        for bad_json in [
            r#"{"activeTarget": "https://10.42.0.11:3773", "pinnedThreads": {}}"#,
            r#"{"activeTarget": "not a url", "pinnedThreads": {}}"#,
            r#"{"activeTarget": "", "pinnedThreads": {}}"#,
            r#"{"activeTarget": "http://", "pinnedThreads": {}}"#,
            r#"{"activeTarget": "http://10.42.0.11:3773", "pinnedThreads": {"t-1": "https://10.42.0.10:3773"}}"#,
            r#"{"activeTarget": "http://10.42.0.11:99999", "pinnedThreads": {}}"#,
            r#"{"activeTarget": "http://10.42.0.11:0", "pinnedThreads": {}}"#,
            r#"{}"#,
            r#"{"error": "boom"}"#,
            r#"{"activeTarget": "http://10.42.0.11:3773"}"#,
            r#"{"pinnedThreads": {}}"#,
        ] {
            assert!(
                HandoverRoutesSnapshot::parse_json(bad_json).is_err(),
                "expected invalid snapshot {bad_json} to fail parsing"
            );
        }
        // Explicit `activeTarget: null` with `pinnedThreads` remains valid.
        let null_active =
            HandoverRoutesSnapshot::parse_json(r#"{"activeTarget": null, "pinnedThreads": {}}"#)
                .unwrap();
        assert_eq!(null_active.active_target, None);
        assert!(null_active.pinned_threads.is_empty());
    }

    #[tokio::test]
    async fn m3_fetch_handover_routes_aborts_oversized_streaming_body() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let bytes_written = Arc::new(AtomicUsize::new(0));
        let written_clone = Arc::clone(&bytes_written);

        // Serve a chunked HTTP/1.1 response that streams far more than MAX_ROUTES_BODY_BYTES
        // without setting Content-Length, verifying the client aborts mid-stream.
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 512];
            let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut req_buf).await;
            let header = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
            if socket.write_all(header).await.is_err() {
                return;
            }
            let chunk_data = vec![b'a'; 16 * 1024];
            let chunk_hdr = format!("{:x}\r\n", chunk_data.len());
            // Attempt to send 8 MiB (32x the 256 KiB cap).
            for _ in 0..512 {
                if socket.write_all(chunk_hdr.as_bytes()).await.is_err()
                    || socket.write_all(&chunk_data).await.is_err()
                    || socket.write_all(b"\r\n").await.is_err()
                {
                    break;
                }
                written_clone.fetch_add(chunk_data.len(), Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
            let _ = socket.write_all(b"0\r\n\r\n").await;
        });

        let err = fetch_handover_routes(&format!("http://{addr}/handover-routes"))
            .await
            .expect_err("oversized chunked /handover-routes response must be rejected");
        assert!(
            err.contains("too large"),
            "expected 'too large' error, got: {err}"
        );
        let _ = server.await;
        assert!(
            bytes_written.load(Ordering::Relaxed) < 4 * 1024 * 1024,
            "client should abort reading well before full 8 MiB stream (wrote {} bytes)",
            bytes_written.load(Ordering::Relaxed)
        );
    }

    #[tokio::test]
    async fn m5_poller_preserves_good_routes_for_four_invalid_active_targets_then_falls_back() {
        use bytes::Bytes;
        use http::{Response, StatusCode};
        use http_body_util::Full;
        use hyper::body::Incoming;
        use hyper::server::conn::http1 as server_http1;
        use hyper::service::service_fn;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;

        let poll_count = Arc::new(AtomicUsize::new(0));
        let poll_count_srv = Arc::clone(&poll_count);
        let payload = Arc::new(RwLock::new(
            r#"{"activeTarget":"http://10.42.0.11:3773","pinnedThreads":{"t-1":"http://10.42.0.10:3773"}}"#.to_string(),
        ));
        let payload_srv = Arc::clone(&payload);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let payload = Arc::clone(&payload_srv);
                let polls = Arc::clone(&poll_count_srv);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        polls.fetch_add(1, Ordering::SeqCst);
                        let body = payload.read().unwrap().clone();
                        async move {
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = server_http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });

        let fallback = UpstreamTarget::parse("http://127.0.0.1:3773").unwrap();
        let router = Arc::new(HandoverRouter::new(
            fallback,
            Some(format!("http://{addr}/handover-routes")),
            Duration::from_millis(100),
        ));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = router.spawn_poller(shutdown_rx).unwrap();

        // Wait for the initial valid poll to populate routes.
        for _ in 0..30 {
            if router.active_target().authority == "10.42.0.11:3773" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(router.active_target().authority, "10.42.0.11:3773");
        assert_eq!(
            router.resolve_for_thread(Some("t-1")).authority,
            "10.42.0.10:3773"
        );

        // Switch server to return invalid activeTarget (non-http scheme).
        *payload.write().unwrap() =
            r#"{"activeTarget":"https://bad-target:3773","pinnedThreads":{}}"#.to_string();
        let base_polls = poll_count.load(Ordering::SeqCst);

        // Wait until 2..=3 failed polls have occurred: good routes must STILL be preserved.
        for _ in 0..40 {
            let failed = poll_count.load(Ordering::SeqCst).saturating_sub(base_polls);
            if failed >= 2 {
                assert!(
                    failed <= 4,
                    "test observed {failed} failures before checking preservation"
                );
                assert_eq!(
                    router.active_target().authority,
                    "10.42.0.11:3773",
                    "good activeTarget must be preserved before 5 consecutive failures"
                );
                assert_eq!(
                    router.resolve_for_thread(Some("t-1")).authority,
                    "10.42.0.10:3773",
                    "good pinnedThreads must be preserved before 5 consecutive failures"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // After >= 5 consecutive invalid polls, router must fall back to static `--upstream`.
        for _ in 0..50 {
            if router.active_target().authority == "127.0.0.1:3773" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        assert_eq!(router.active_target().authority, "127.0.0.1:3773");
        assert_eq!(router.pinned_count(), 0);

        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }
}
