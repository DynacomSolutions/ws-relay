use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{
    ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD, AUTHORIZATION, COOKIE, HOST,
    HeaderName, HeaderValue, ORIGIN, PROXY_AUTHORIZATION,
};
use http::{HeaderMap, Method, StatusCode};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// Default maximum number of cached `GET`/`HEAD` entries retained in memory.
pub const DEFAULT_MAX_GET_ENTRIES: usize = 256;

/// Default maximum number of cached `OPTIONS` CORS preflight variants retained in memory.
pub const DEFAULT_MAX_OPTIONS_ENTRIES: usize = 256;

/// Default maximum number of concurrent background hold-cache refreshes allowed in flight.
pub const DEFAULT_MAX_CONCURRENT_REFRESHES: usize = 64;

/// Cache key distinguishing regular GET/HEAD hold-cache entries from CORS `OPTIONS` preflight
/// variants so differing `Host` / `X-Forwarded-*` / `Origin` / requested method / requested
/// headers never cross-contaminate.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum HoldCacheKey {
    /// Shared unauthenticated GET/HEAD response keyed by path and normalized host/forwarding/origin headers.
    GetHead {
        path: String,
        host: Option<String>,
        x_forwarded_host: Option<String>,
        x_forwarded_proto: Option<String>,
        x_forwarded_port: Option<String>,
        origin: Option<String>,
    },
    /// CORS preflight `OPTIONS` response keyed by path, host/forwarding, and normalized CORS request headers.
    Options {
        path: String,
        host: Option<String>,
        x_forwarded_host: Option<String>,
        x_forwarded_proto: Option<String>,
        x_forwarded_port: Option<String>,
        origin: Option<String>,
        request_method: Option<String>,
        request_headers: Option<String>,
    },
}

const BYPASS_CREDENTIAL_HEADERS: [&str; 6] = [
    "dpop",
    "x-api-key",
    "x-auth-token",
    "x-access-token",
    "x-csrf-token",
    "x-xsrf-token",
];

impl HoldCacheKey {
    /// Builds a cache key for a hold-cache-eligible request.
    ///
    /// Returns `None` if:
    /// - any request carries the RFC 7239 `Forwarded` header (bypassed to avoid unkeyed parameter poisoning);
    /// - a `GET`/`HEAD` request carries authentication/credential headers (`Authorization`,
    ///   `Cookie`, `Proxy-Authorization`, `DPoP`, `X-Api-Key`, `X-Auth-Token`, `X-Access-Token`,
    ///   `X-Csrf-Token`, `X-Xsrf-Token`);
    /// - any request carries malformed (non-UTF-8) or duplicate key headers (`Host`,
    ///   `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Forwarded-Port`, `Origin`,
    ///   `Access-Control-Request-Method`).
    pub fn for_request(method: &Method, path: &str, headers: &HeaderMap) -> Option<Self> {
        if headers.contains_key("forwarded") {
            return None;
        }
        let host = normalize_single_lowercase(headers, &HOST)?;
        let x_forwarded_host =
            normalize_single_lowercase(headers, &HeaderName::from_static("x-forwarded-host"))?;
        let x_forwarded_proto =
            normalize_single_lowercase(headers, &HeaderName::from_static("x-forwarded-proto"))?;
        let x_forwarded_port =
            normalize_single_lowercase(headers, &HeaderName::from_static("x-forwarded-port"))?;
        let origin = normalize_origin(headers)?;

        if *method == Method::OPTIONS {
            Some(Self::Options {
                path: path.to_string(),
                host,
                x_forwarded_host,
                x_forwarded_proto,
                x_forwarded_port,
                origin,
                request_method: normalize_request_method(headers)?,
                request_headers: normalize_request_headers(headers)?,
            })
        } else {
            if headers.contains_key(AUTHORIZATION)
                || headers.contains_key(COOKIE)
                || headers.contains_key(PROXY_AUTHORIZATION)
                || BYPASS_CREDENTIAL_HEADERS
                    .iter()
                    .any(|name| headers.contains_key(*name))
            {
                return None;
            }
            Some(Self::GetHead {
                path: path.to_string(),
                host,
                x_forwarded_host,
                x_forwarded_proto,
                x_forwarded_port,
                origin,
            })
        }
    }

    pub fn is_options(&self) -> bool {
        matches!(self, Self::Options { .. })
    }
}

fn normalize_single_lowercase(headers: &HeaderMap, name: &HeaderName) -> Option<Option<String>> {
    let mut iter = headers.get_all(name).iter();
    let Some(first) = iter.next() else {
        return Some(None);
    };
    if iter.next().is_some() {
        return None;
    }
    let val = first.to_str().ok()?.trim();
    if val.is_empty() {
        return Some(None);
    }
    Some(Some(val.to_ascii_lowercase()))
}

fn normalize_origin(headers: &HeaderMap) -> Option<Option<String>> {
    let mut iter = headers.get_all(ORIGIN).iter();
    let Some(first) = iter.next() else {
        return Some(None);
    };
    if iter.next().is_some() {
        // Multiple Origin headers are ambiguous; do not cache or serve cached preflight.
        return None;
    }
    let val = first.to_str().ok()?.trim();
    if val.is_empty() {
        return Some(None);
    }
    // Preserve exact Origin case because Fetch compares Access-Control-Allow-Origin
    // byte-for-byte against the request Origin.
    Some(Some(val.to_string()))
}

fn normalize_request_method(headers: &HeaderMap) -> Option<Option<String>> {
    let mut iter = headers.get_all(ACCESS_CONTROL_REQUEST_METHOD).iter();
    let Some(first) = iter.next() else {
        return Some(None);
    };
    if iter.next().is_some() {
        return None;
    }
    let val = first.to_str().ok()?.trim();
    if val.is_empty() {
        return Some(None);
    }
    Some(Some(val.to_ascii_uppercase()))
}

fn normalize_request_headers(headers: &HeaderMap) -> Option<Option<String>> {
    let mut tokens: Vec<String> = Vec::new();
    for val in headers.get_all(ACCESS_CONTROL_REQUEST_HEADERS) {
        let raw = val.to_str().ok()?;
        for part in raw.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                tokens.push(trimmed.to_ascii_lowercase());
            }
        }
    }
    if tokens.is_empty() {
        return Some(None);
    }
    tokens.sort();
    tokens.dedup();
    Some(Some(tokens.join(",")))
}

/// Filters headers retained for a cached `OPTIONS` CORS preflight response, preserving
/// `Access-Control-Allow-*`, `Access-Control-Max-Age`, `Access-Control-Expose-Headers`, `Vary`,
/// `Allow`, `Cache-Control`, `Content-Type`, and `Content-Length` while avoiding unrelated
/// response headers.
pub fn filter_options_cache_headers(headers: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (name, value) in headers {
        if should_preserve_options_header(name) {
            out.append(name.clone(), value.clone());
        }
    }
    out
}

fn should_preserve_options_header(name: &HeaderName) -> bool {
    let lower = name.as_str();
    lower.starts_with("access-control-allow-")
        || matches!(
            lower,
            "access-control-max-age"
                | "access-control-expose-headers"
                | "vary"
                | "allow"
                | "cache-control"
                | "content-type"
                | "content-length"
        )
}

/// Cached successful HTTP response served only during an upstream handover gap.
#[derive(Debug, Clone)]
pub struct CachedResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub cached_at: Instant,
}

#[derive(Debug)]
struct StoreEntry {
    response: CachedResponse,
    seq: u64,
}

/// Result published by a singleflight hold-cache refresh leader to coalesced followers.
#[derive(Debug, Clone)]
pub enum RefreshOutcome {
    /// Upstream returned a cacheable response that was inserted into the store.
    Cached(CachedResponse),
    /// Upstream responded with a non-cacheable response (e.g., 4xx/5xx, `no-store`, or oversized).
    NotCached,
    /// Upstream failed or was unreachable.
    Failed,
}

/// Role assigned to a caller attempting to refresh a cached key.
#[derive(Debug)]
pub enum RefreshRole {
    /// Caller owns the in-flight refresh and must resolve `RefreshGuard` on completion.
    Leader(Box<RefreshGuard>),
    /// Another caller is already refreshing this key; await the receiver up to `fallback_after`.
    Follower(watch::Receiver<Option<RefreshOutcome>>),
    /// All concurrent background refresh permits are in use.
    Saturated,
}

#[derive(Debug)]
struct StoreState {
    entries: HashMap<HoldCacheKey, StoreEntry>,
    inflight_refreshes: HashMap<HoldCacheKey, Arc<watch::Sender<Option<RefreshOutcome>>>>,
    max_get_entries: usize,
    max_options_entries: usize,
    next_seq: u64,
}

/// RAII guard that removes a key from `inflight_refreshes`, notifies coalesced followers, and
/// releases the concurrency semaphore permit when a refresh finishes or is aborted.
#[derive(Debug)]
pub struct RefreshGuard {
    store: Arc<HoldCacheStore>,
    key: HoldCacheKey,
    tx: Option<Arc<watch::Sender<Option<RefreshOutcome>>>>,
    _permit: OwnedSemaphorePermit,
}

impl RefreshGuard {
    /// Completes the refresh with an explicit outcome and wakes any coalesced followers.
    pub fn finish(mut self, outcome: RefreshOutcome) {
        if let Ok(mut guard) = self.store.state.write() {
            guard.inflight_refreshes.remove(&self.key);
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(outcome));
        }
    }
}

impl Drop for RefreshGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            if let Ok(mut guard) = self.store.state.write() {
                guard.inflight_refreshes.remove(&self.key);
            }
            let _ = tx.send(Some(RefreshOutcome::Failed));
        }
    }
}

/// Bounded in-memory cache for opt-in hold-window fallback responses on configured paths.
#[derive(Debug)]
pub struct HoldCacheStore {
    state: RwLock<StoreState>,
    refresh_semaphore: Arc<Semaphore>,
}

impl Default for HoldCacheStore {
    fn default() -> Self {
        Self::with_max_options_entries(DEFAULT_MAX_OPTIONS_ENTRIES)
    }
}

impl HoldCacheStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_options_entries(max_options_entries: usize) -> Self {
        Self {
            state: RwLock::new(StoreState {
                entries: HashMap::new(),
                inflight_refreshes: HashMap::new(),
                max_get_entries: DEFAULT_MAX_GET_ENTRIES,
                max_options_entries: max_options_entries.max(1),
                next_seq: 0,
            }),
            refresh_semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_REFRESHES)),
        }
    }

    /// Joins an existing in-flight refresh for `key` if one is running, or begins a new one
    /// bounded by `refresh_semaphore`.
    pub fn begin_or_join_refresh(self: &Arc<Self>, key: &HoldCacheKey) -> RefreshRole {
        let Ok(mut guard) = self.state.write() else {
            return RefreshRole::Saturated;
        };
        if let Some(tx) = guard.inflight_refreshes.get(key) {
            return RefreshRole::Follower(tx.subscribe());
        }
        let Ok(permit) = Arc::clone(&self.refresh_semaphore).try_acquire_owned() else {
            return RefreshRole::Saturated;
        };
        let (tx, _rx) = watch::channel(None);
        let tx = Arc::new(tx);
        guard
            .inflight_refreshes
            .insert(key.clone(), Arc::clone(&tx));
        RefreshRole::Leader(Box::new(RefreshGuard {
            store: Arc::clone(self),
            key: key.clone(),
            tx: Some(tx),
            _permit: permit,
        }))
    }

    /// Subscribes to an already-in-flight refresh for `key` without starting a new one.
    pub fn subscribe_refresh(
        &self,
        key: &HoldCacheKey,
    ) -> Option<watch::Receiver<Option<RefreshOutcome>>> {
        let guard = self.state.read().ok()?;
        guard.inflight_refreshes.get(key).map(|tx| tx.subscribe())
    }

    pub fn get_fresh(&self, key: &HoldCacheKey, max_age: Duration) -> Option<CachedResponse> {
        let guard = self.state.read().ok()?;
        let entry = guard.entries.get(key)?;
        if entry.response.cached_at.elapsed() <= max_age {
            Some(entry.response.clone())
        } else {
            None
        }
    }

    pub fn insert(&self, key: HoldCacheKey, status: StatusCode, headers: HeaderMap, body: Bytes) {
        if let Ok(mut guard) = self.state.write() {
            if !guard.entries.contains_key(&key) {
                let is_opts = key.is_options();
                let limit = if is_opts {
                    guard.max_options_entries
                } else {
                    guard.max_get_entries
                };
                let count = guard
                    .entries
                    .keys()
                    .filter(|k| k.is_options() == is_opts)
                    .count();
                if count >= limit {
                    // Evict the oldest entry in the same bucket so untrusted/varying Host,
                    // Origin, or CORS headers cannot cause unbounded memory growth.
                    let oldest_key = guard
                        .entries
                        .iter()
                        .filter(|(k, _)| k.is_options() == is_opts)
                        .min_by_key(|(_, v)| v.seq)
                        .map(|(k, _)| k.clone());
                    if let Some(evict) = oldest_key {
                        guard.entries.remove(&evict);
                    }
                }
            }
            let seq = guard.next_seq;
            guard.next_seq = guard.next_seq.wrapping_add(1);
            guard.entries.insert(
                key,
                StoreEntry {
                    response: CachedResponse {
                        status,
                        headers,
                        body,
                        cached_at: Instant::now(),
                    },
                    seq,
                },
            );
        }
    }

    /// Ensures `Content-Length` matches `body.len()` on stored responses, or omits it on `204 No
    /// Content` per RFC 9110.
    pub fn normalize_content_length(headers: &mut HeaderMap, status: StatusCode, body_len: usize) {
        headers.remove(http::header::TRANSFER_ENCODING);
        if status == StatusCode::NO_CONTENT {
            headers.remove(http::header::CONTENT_LENGTH);
        } else {
            headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from(body_len));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::{
        ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS,
        ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN, CONTENT_TYPE, VARY,
    };

    #[test]
    fn stores_and_returns_fresh_entries() {
        let store = HoldCacheStore::new();
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        let key = HoldCacheKey::for_request(
            &Method::GET,
            "/.well-known/t3/environment",
            &HeaderMap::new(),
        )
        .unwrap();
        store.insert(
            key.clone(),
            StatusCode::OK,
            headers,
            Bytes::from_static(br#"{"ok":true}"#),
        );

        let entry = store
            .get_fresh(&key, Duration::from_secs(60))
            .expect("fresh entry");
        assert_eq!(entry.status, StatusCode::OK);
        assert_eq!(entry.body, Bytes::from_static(br#"{"ok":true}"#));

        let head_key = HoldCacheKey::for_request(
            &Method::HEAD,
            "/.well-known/t3/environment",
            &HeaderMap::new(),
        )
        .unwrap();
        assert_eq!(key, head_key);

        let other = HoldCacheKey::for_request(&Method::GET, "/other", &HeaderMap::new()).unwrap();
        assert!(store.get_fresh(&other, Duration::from_secs(60)).is_none());
    }

    #[test]
    fn expires_stale_entries() {
        let store = HoldCacheStore::new();
        let key = HoldCacheKey::for_request(
            &Method::GET,
            "/.well-known/t3/environment",
            &HeaderMap::new(),
        )
        .unwrap();
        store.insert(
            key.clone(),
            StatusCode::OK,
            HeaderMap::new(),
            Bytes::from_static(b"ok"),
        );

        if let Ok(mut guard) = store.state.write()
            && let Some(entry) = guard.entries.get_mut(&key)
        {
            entry.response.cached_at = Instant::now() - Duration::from_secs(10);
        }

        assert!(store.get_fresh(&key, Duration::from_secs(5)).is_none());
    }

    #[test]
    fn options_keys_normalize_and_isolate_origins_methods_and_headers() {
        let mut h1 = HeaderMap::new();
        h1.insert(ORIGIN, HeaderValue::from_static("https://app.example.com"));
        h1.insert(
            ACCESS_CONTROL_REQUEST_METHOD,
            HeaderValue::from_static("get"),
        );
        h1.insert(
            ACCESS_CONTROL_REQUEST_HEADERS,
            HeaderValue::from_static("X-Foo, Authorization, x-foo"),
        );

        let mut h2 = HeaderMap::new();
        h2.insert(
            ORIGIN,
            HeaderValue::from_static("  https://app.example.com  "),
        );
        h2.insert(
            ACCESS_CONTROL_REQUEST_METHOD,
            HeaderValue::from_static("GET"),
        );
        h2.insert(
            ACCESS_CONTROL_REQUEST_HEADERS,
            HeaderValue::from_static("authorization, x-foo"),
        );

        let k1 = HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &h1)
            .unwrap();
        let k2 = HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &h2)
            .unwrap();
        assert_eq!(k1, k2);

        let mut other_origin = h2.clone();
        other_origin.insert(
            ORIGIN,
            HeaderValue::from_static("https://other.example.com"),
        );
        let k_other = HoldCacheKey::for_request(
            &Method::OPTIONS,
            "/.well-known/t3/environment",
            &other_origin,
        )
        .unwrap();
        assert_ne!(k1, k_other);

        // Origin case is preserved so byte-for-byte Access-Control-Allow-Origin checks cannot
        // cross-contaminate across differently cased origins.
        let mut upper_origin = h2.clone();
        upper_origin.insert(ORIGIN, HeaderValue::from_static("https://App.Example.com"));
        let k_upper = HoldCacheKey::for_request(
            &Method::OPTIONS,
            "/.well-known/t3/environment",
            &upper_origin,
        )
        .unwrap();
        assert_ne!(k1, k_upper);

        let mut other_method = h2.clone();
        other_method.insert(
            ACCESS_CONTROL_REQUEST_METHOD,
            HeaderValue::from_static("POST"),
        );
        let k_post = HoldCacheKey::for_request(
            &Method::OPTIONS,
            "/.well-known/t3/environment",
            &other_method,
        )
        .unwrap();
        assert_ne!(k1, k_post);

        // Duplicate Origin headers refuse caching.
        let mut dup_origin = h2.clone();
        dup_origin.append(ORIGIN, HeaderValue::from_static("https://second.example"));
        assert!(
            HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &dup_origin)
                .is_none()
        );

        // Host and X-Forwarded-Host must isolate OPTIONS preflight entries across tenants.
        let mut host_a = h2.clone();
        host_a.insert(HOST, HeaderValue::from_static("tenant-a.example"));
        let mut host_b = h2.clone();
        host_b.insert(HOST, HeaderValue::from_static("tenant-b.example"));
        assert_ne!(
            HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &host_a)
                .unwrap(),
            HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &host_b)
                .unwrap()
        );

        let mut xfh_a = host_a.clone();
        xfh_a.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("edge-a.example"),
        );
        let mut xfh_b = host_a.clone();
        xfh_b.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("edge-b.example"),
        );
        assert_ne!(
            HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &xfh_a)
                .unwrap(),
            HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &xfh_b)
                .unwrap()
        );

        let get_key =
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h1).unwrap();
        assert_ne!(k1, get_key);
    }

    #[test]
    fn get_keys_isolate_host_origin_and_bypass_auth_headers() {
        let mut h_good = HeaderMap::new();
        h_good.insert(HOST, HeaderValue::from_static("good.test"));
        h_good.insert(ORIGIN, HeaderValue::from_static("https://good.test"));

        let mut h_good_upper = HeaderMap::new();
        h_good_upper.insert(HOST, HeaderValue::from_static("GOOD.TEST"));
        h_good_upper.insert(ORIGIN, HeaderValue::from_static("https://good.test"));

        let k_good =
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_good)
                .expect("unauthenticated GET is cacheable");
        let k_good_upper =
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_good_upper)
                .unwrap();
        assert_eq!(k_good, k_good_upper);

        let mut h_evil_host = h_good.clone();
        h_evil_host.insert(HOST, HeaderValue::from_static("evil.test"));
        let k_evil_host =
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_evil_host)
                .unwrap();
        assert_ne!(k_good, k_evil_host);

        let mut h_xfh = h_good.clone();
        h_xfh.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("edge.other.test"),
        );
        let k_xfh =
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_xfh).unwrap();
        assert_ne!(k_good, k_xfh);

        let mut h_evil_origin = h_good.clone();
        h_evil_origin.insert(ORIGIN, HeaderValue::from_static("https://evil.test"));
        let k_evil_origin =
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_evil_origin)
                .unwrap();
        assert_ne!(k_good, k_evil_origin);

        // Authorization and Cookie bypass the hold cache completely.
        let mut h_auth = h_good.clone();
        h_auth.insert(AUTHORIZATION, HeaderValue::from_static("Bearer alice"));
        assert!(
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_auth)
                .is_none()
        );

        let mut h_cookie = h_good.clone();
        h_cookie.insert(COOKIE, HeaderValue::from_static("session=abc"));
        assert!(
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_cookie)
                .is_none()
        );

        // Forwarding proto/port isolate keys; RFC 7239 Forwarded and custom credential headers bypass.
        let mut h_proto = h_good.clone();
        h_proto.insert(
            HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("https"),
        );
        assert_ne!(
            k_good,
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_proto)
                .unwrap()
        );

        let mut h_port = h_good.clone();
        h_port.insert(
            HeaderName::from_static("x-forwarded-port"),
            HeaderValue::from_static("8443"),
        );
        assert_ne!(
            k_good,
            HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_port)
                .unwrap()
        );

        for bypass_header in [
            "forwarded",
            "proxy-authorization",
            "dpop",
            "x-api-key",
            "x-auth-token",
            "x-access-token",
            "x-csrf-token",
            "x-xsrf-token",
        ] {
            let mut h_bypass = h_good.clone();
            h_bypass.insert(
                HeaderName::from_static(bypass_header),
                HeaderValue::from_static("secret-or-forwarded"),
            );
            assert!(
                HoldCacheKey::for_request(&Method::GET, "/.well-known/t3/environment", &h_bypass)
                    .is_none(),
                "header '{bypass_header}' must bypass hold cache"
            );
        }
    }

    #[test]
    fn options_cache_enforces_entry_bound_without_evicting_get_head() {
        let store = HoldCacheStore::with_max_options_entries(2);
        let get_key = HoldCacheKey::for_request(
            &Method::GET,
            "/.well-known/t3/environment",
            &HeaderMap::new(),
        )
        .unwrap();
        store.insert(
            get_key.clone(),
            StatusCode::OK,
            HeaderMap::new(),
            Bytes::from_static(b"get-body"),
        );

        let make_opt_key = |origin: &str| {
            let mut h = HeaderMap::new();
            h.insert(ORIGIN, HeaderValue::from_str(origin).unwrap());
            HoldCacheKey::for_request(&Method::OPTIONS, "/.well-known/t3/environment", &h).unwrap()
        };

        let k1 = make_opt_key("https://origin-1.example");
        let k2 = make_opt_key("https://origin-2.example");
        let k3 = make_opt_key("https://origin-3.example");

        store.insert(
            k1.clone(),
            StatusCode::NO_CONTENT,
            HeaderMap::new(),
            Bytes::new(),
        );
        store.insert(
            k2.clone(),
            StatusCode::NO_CONTENT,
            HeaderMap::new(),
            Bytes::new(),
        );
        store.insert(
            k3.clone(),
            StatusCode::NO_CONTENT,
            HeaderMap::new(),
            Bytes::new(),
        );

        assert!(store.get_fresh(&k1, Duration::from_secs(60)).is_none());
        assert!(store.get_fresh(&k2, Duration::from_secs(60)).is_some());
        assert!(store.get_fresh(&k3, Duration::from_secs(60)).is_some());
        assert!(store.get_fresh(&get_key, Duration::from_secs(60)).is_some());
    }

    #[test]
    fn filter_options_cache_headers_preserves_cors_and_vary() {
        let mut h = HeaderMap::new();
        h.insert(
            ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("app://t3"),
        );
        h.insert(
            ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, HEAD, OPTIONS"),
        );
        h.insert(
            ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("authorization, content-type"),
        );
        h.insert(
            ACCESS_CONTROL_ALLOW_CREDENTIALS,
            HeaderValue::from_static("true"),
        );
        h.insert(
            VARY,
            HeaderValue::from_static("Origin, Access-Control-Request-Method"),
        );
        h.insert(
            HeaderName::from_static("x-unrelated-debug"),
            HeaderValue::from_static("drop-me"),
        );

        let filtered = filter_options_cache_headers(&h);
        assert_eq!(
            filtered.get(ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
            "app://t3"
        );
        assert_eq!(
            filtered.get(ACCESS_CONTROL_ALLOW_METHODS).unwrap(),
            "GET, HEAD, OPTIONS"
        );
        assert_eq!(
            filtered.get(ACCESS_CONTROL_ALLOW_HEADERS).unwrap(),
            "authorization, content-type"
        );
        assert_eq!(
            filtered.get(ACCESS_CONTROL_ALLOW_CREDENTIALS).unwrap(),
            "true"
        );
        assert_eq!(
            filtered.get(VARY).unwrap(),
            "Origin, Access-Control-Request-Method"
        );
        assert!(filtered.get("x-unrelated-debug").is_none());
    }
}
