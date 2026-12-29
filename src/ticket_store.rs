use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::header::{
    AUTHORIZATION, CONTENT_TYPE, COOKIE, HOST, HeaderMap, HeaderName, HeaderValue, ORIGIN,
};
use serde_json::Value;
use tokio::time::Instant;

use crate::ws_relay::redact_uri_str;

/// Reusable caller credentials captured from a WebSocket ticket mint POST request.
///
/// Custom `Debug` ensures no token, cookie, or query secret is ever printed.
#[derive(Clone)]
pub struct MintCredential {
    pub mint_uri: String,
    pub host: Option<HeaderValue>,
    pub x_forwarded_host: Option<HeaderValue>,
    pub x_forwarded_for: Option<HeaderValue>,
    pub origin: Option<HeaderValue>,
    pub content_type: Option<HeaderValue>,
    pub authorization: Option<HeaderValue>,
    pub cookie: Option<HeaderValue>,
    pub request_body: Bytes,
}

impl fmt::Debug for MintCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MintCredential")
            .field("mint_uri", &redact_uri_str(&self.mint_uri))
            .field("has_host", &self.host.is_some())
            .field("has_x_forwarded_host", &self.x_forwarded_host.is_some())
            .field("has_origin", &self.origin.is_some())
            .field("has_authorization", &self.authorization.is_some())
            .field("has_cookie", &self.cookie.is_some())
            .field("body_len", &self.request_body.len())
            .finish()
    }
}

impl MintCredential {
    /// Returns true if the request carries a reusable `Authorization: Bearer ...` or `Cookie`
    /// header without DPoP proof binding.
    pub fn has_capturable_credential(headers: &HeaderMap) -> bool {
        if has_dpop_headers(headers) {
            return false;
        }
        extract_bearer_authorization(headers).is_some() || extract_cookie_header(headers).is_some()
    }

    /// Captures reusable mint credentials from an HTTP POST request.
    ///
    /// Returns `None` if the request is DPoP-bound or carries neither a `Bearer` token nor a
    /// non-empty `Cookie` header.
    pub fn from_http_request(
        uri: &http::Uri,
        headers: &HeaderMap,
        request_body: Bytes,
    ) -> Option<Self> {
        Self::from_http_request_with_options(uri, headers, request_body, false)
    }

    /// Captures reusable mint credentials from an HTTP POST request, optionally omitting
    /// `X-Forwarded-For` from the stored credential.
    ///
    /// Returns `None` if the request is DPoP-bound or carries neither a `Bearer` token nor a
    /// non-empty `Cookie` header.
    pub fn from_http_request_with_options(
        uri: &http::Uri,
        headers: &HeaderMap,
        request_body: Bytes,
        omit_forwarded_for: bool,
    ) -> Option<Self> {
        if has_dpop_headers(headers) {
            return None;
        }
        let authorization = extract_bearer_authorization(headers);
        let cookie = extract_cookie_header(headers);
        if authorization.is_none() && cookie.is_none() {
            return None;
        }

        let mint_uri = uri
            .path_and_query()
            .map(|pq| pq.as_str().to_string())
            .unwrap_or_else(|| "/".to_string());

        Some(Self {
            mint_uri,
            host: non_blank_header(headers, &HOST),
            x_forwarded_host: non_blank_header(
                headers,
                &HeaderName::from_static("x-forwarded-host"),
            ),
            x_forwarded_for: if omit_forwarded_for {
                None
            } else {
                non_blank_header(headers, &HeaderName::from_static("x-forwarded-for"))
            },
            origin: non_blank_header(headers, &ORIGIN),
            content_type: non_blank_header(headers, &CONTENT_TYPE),
            authorization,
            cookie,
            request_body,
        })
    }
}

fn has_dpop_headers(headers: &HeaderMap) -> bool {
    let has_dpop_header = headers
        .get_all("dpop")
        .iter()
        .any(|v| !v.as_bytes().iter().all(|b| b.is_ascii_whitespace()));
    if has_dpop_header {
        return true;
    }
    headers.get_all(AUTHORIZATION).iter().any(|v| {
        v.to_str()
            .ok()
            .map(str::trim_start)
            .is_some_and(|s| s.len() >= 5 && s[..5].eq_ignore_ascii_case("dpop "))
    })
}

fn extract_bearer_authorization(headers: &HeaderMap) -> Option<HeaderValue> {
    let val = headers.get(AUTHORIZATION)?;
    let raw = val.to_str().ok()?.trim();
    if raw.len() > 7 && raw[..7].eq_ignore_ascii_case("bearer ") && !raw[7..].trim().is_empty() {
        Some(val.clone())
    } else {
        None
    }
}

fn extract_cookie_header(headers: &HeaderMap) -> Option<HeaderValue> {
    let mut parts: Vec<&str> = Vec::new();
    for val in headers.get_all(COOKIE) {
        if let Ok(s) = val.to_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed);
            }
        }
    }
    if parts.is_empty() {
        return None;
    }
    HeaderValue::from_str(&parts.join("; ")).ok()
}

fn non_blank_header(headers: &HeaderMap, name: &HeaderName) -> Option<HeaderValue> {
    headers
        .get(name)
        .filter(|v| !v.as_bytes().iter().all(|b| b.is_ascii_whitespace()))
        .cloned()
}

struct TicketEntry {
    credential: MintCredential,
    expires_at: Instant,
    active_sessions: usize,
    seq: u64,
}

struct StoreState {
    entries: HashMap<String, TicketEntry>,
    next_seq: u64,
}

/// Bounded in-memory association from short-lived minted WebSocket tickets to the caller's
/// reusable HTTP credential.
///
/// Entries expire after `pending_ttl` when unclaimed and are evicted immediately when the last
/// WebSocket session referencing a ticket closes.
pub struct WsTicketStore {
    inner: Mutex<StoreState>,
    max_entries: usize,
    pending_ttl: Duration,
}

impl fmt::Debug for WsTicketStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let len = self
            .inner
            .lock()
            .map(|state| state.entries.len())
            .unwrap_or(0);
        f.debug_struct("WsTicketStore")
            .field("len", &len)
            .field("max_entries", &self.max_entries)
            .field("pending_ttl", &self.pending_ttl)
            .finish()
    }
}

impl WsTicketStore {
    pub fn new(max_entries: usize, pending_ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(StoreState {
                entries: HashMap::new(),
                next_seq: 0,
            }),
            max_entries,
            pending_ttl,
        }
    }

    pub fn insert(&self, ticket: String, credential: MintCredential) {
        self.insert_at(ticket, credential, Instant::now());
    }

    fn insert_at(&self, ticket: String, credential: MintCredential, now: Instant) {
        if ticket.is_empty() || self.max_entries == 0 {
            return;
        }
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        prune_expired_locked(&mut state, now);

        let seq = state.next_seq;
        state.next_seq = state.next_seq.wrapping_add(1);
        let expires_at = now + self.pending_ttl;

        if let Some(existing) = state.entries.get_mut(&ticket) {
            existing.credential = credential;
            existing.expires_at = expires_at;
            existing.seq = seq;
            return;
        }

        while state.entries.len() >= self.max_entries {
            let oldest_idle_key = state
                .entries
                .iter()
                .filter(|(_, entry)| entry.active_sessions == 0)
                .min_by_key(|(_, entry)| entry.seq)
                .map(|(key, _)| key.clone());
            let Some(evict_key) = oldest_idle_key else {
                // All slots are held by active WebSocket sessions; keep memory bounded without
                // disrupting live sessions.
                return;
            };
            state.entries.remove(&evict_key);
        }

        state.entries.insert(
            ticket,
            TicketEntry {
                credential,
                expires_at,
                active_sessions: 0,
                seq,
            },
        );
    }

    /// Attaches an active WebSocket session to a previously minted ticket.
    ///
    /// The returned `TicketLease` retains the credential for the session's lifetime and evicts
    /// the entry on `Drop` once no active sessions reference it.
    pub fn attach(self: &Arc<Self>, ticket: &str) -> Option<TicketLease> {
        self.attach_at(ticket, Instant::now())
    }

    fn attach_at(self: &Arc<Self>, ticket: &str, now: Instant) -> Option<TicketLease> {
        if ticket.is_empty() {
            return None;
        }
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        prune_expired_locked(&mut state, now);

        let entry = state.entries.get_mut(ticket)?;
        if entry.active_sessions == 0 && now >= entry.expires_at {
            state.entries.remove(ticket);
            return None;
        }
        entry.active_sessions += 1;
        let credential = entry.credential.clone();

        Some(TicketLease {
            store: Arc::clone(self),
            ticket: ticket.to_string(),
            credential,
        })
    }

    /// Removes an unclaimed pending entry (for example when the WebSocket upgrade already carried
    /// persistent `Cookie` or `Authorization` credentials).
    pub fn discard_pending(&self, ticket: &str) {
        if ticket.is_empty() {
            return;
        }
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .entries
            .get(ticket)
            .is_some_and(|entry| entry.active_sessions == 0)
        {
            state.entries.remove(ticket);
        }
    }

    /// Removes all unclaimed entries whose TTL has elapsed.
    pub fn prune_expired(&self) -> usize {
        self.prune_expired_at(Instant::now())
    }

    fn prune_expired_at(&self, now: Instant) -> usize {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        prune_expired_locked(&mut state, now)
    }

    /// Current number of entries stored in the map.
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn release(&self, ticket: &str) {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.entries.get_mut(ticket) {
            entry.active_sessions = entry.active_sessions.saturating_sub(1);
            if entry.active_sessions == 0 {
                state.entries.remove(ticket);
            }
        }
    }
}

fn prune_expired_locked(state: &mut StoreState, now: Instant) -> usize {
    let before = state.entries.len();
    state
        .entries
        .retain(|_, entry| entry.active_sessions > 0 || now < entry.expires_at);
    before.saturating_sub(state.entries.len())
}

/// Active WebSocket session lease over a stored `MintCredential`.
///
/// Dropping the lease releases and evicts the ticket entry when no sessions remain.
pub struct TicketLease {
    store: Arc<WsTicketStore>,
    ticket: String,
    credential: MintCredential,
}

impl TicketLease {
    pub fn credential(&self) -> &MintCredential {
        &self.credential
    }
}

impl fmt::Debug for TicketLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TicketLease")
            .field("ticket", &"[REDACTED]")
            .field("credential", &self.credential)
            .finish()
    }
}

impl Drop for TicketLease {
    fn drop(&mut self) {
        self.store.release(&self.ticket);
    }
}

/// Extracts a non-empty string field at `field_path` from a JSON response body.
pub fn extract_ticket_from_json(body: &[u8], field_path: &[String]) -> Option<String> {
    if field_path.is_empty() {
        return None;
    }
    let parsed: Value = serde_json::from_slice(body).ok()?;
    let mut cur = &parsed;
    for seg in field_path {
        cur = cur.as_object()?.get(seg)?;
    }
    let ticket = cur.as_str()?.trim();
    if ticket.is_empty() {
        None
    } else {
        Some(ticket.to_string())
    }
}

/// Extracts and percent-decodes the first non-empty value for `target_key` from a URI's query.
pub fn extract_query_param(uri: &str, target_key: &str) -> Option<String> {
    let without_frag = uri.split_once('#').map_or(uri, |(before, _)| before);
    let (_, query) = without_frag.split_once('?')?;
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        if let Some((key, val)) = pair.split_once('=')
            && key == target_key
        {
            let decoded = percent_decode(val);
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
    }
    None
}

/// Returns true if `target_key` appears in the URI's query string.
pub fn has_query_param(uri: &str, target_key: &str) -> bool {
    let without_frag = uri.split_once('#').map_or(uri, |(before, _)| before);
    let Some((_, query)) = without_frag.split_once('?') else {
        return false;
    };
    query
        .split('&')
        .any(|pair| !pair.is_empty() && pair.split_once('=').map_or(pair, |(k, _)| k) == target_key)
}

/// Replaces (or appends) `key=value` in a URI's query string, percent-encoding `value`.
pub fn replace_query_param(uri: &str, key: &str, value: &str) -> String {
    let (without_frag, frag) = match uri.split_once('#') {
        Some((before, f)) => (before, Some(f)),
        None => (uri, None),
    };
    let (base, query) = match without_frag.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (without_frag, None),
    };

    let mut pairs: Vec<String> = Vec::new();
    if let Some(q) = query {
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let pair_key = pair.split_once('=').map_or(pair, |(k, _)| k);
            if pair_key != key {
                pairs.push(pair.to_string());
            }
        }
    }
    pairs.push(format!("{key}={}", percent_encode_query_value(value)));

    let mut out = format!("{base}?{}", pairs.join("&"));
    if let Some(f) = frag {
        out.push('#');
        out.push_str(f);
    }
    out
}

/// Percent-encodes a query parameter value using RFC 3986 unreserved characters.
pub fn percent_encode_query_value(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0F) as usize] as char);
        }
    }
    out
}

/// Percent-decodes `%XX` sequences in a query parameter value without altering `+`.
pub fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| input.to_string())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bearer_cred(token: &str) -> MintCredential {
        let mut headers = HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("t3.hq0.dynacom.dev"));
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        let uri: http::Uri = "/api/auth/websocket-ticket/rpc".parse().unwrap();
        MintCredential::from_http_request(&uri, &headers, Bytes::new()).unwrap()
    }

    #[test]
    fn mint_credential_captures_bearer_and_cookie_and_rejects_dpop() {
        let uri: http::Uri = "/api/auth/websocket-ticket/rpc".parse().unwrap();

        let mut bearer_headers = HeaderMap::new();
        bearer_headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer secret-tok"));
        let cred = MintCredential::from_http_request(&uri, &bearer_headers, Bytes::new()).unwrap();
        assert_eq!(cred.authorization.as_ref().unwrap(), "Bearer secret-tok");
        assert!(cred.cookie.is_none());

        let mut cookie_headers = HeaderMap::new();
        cookie_headers.insert(COOKIE, HeaderValue::from_static("t3_session=sess-1"));
        let cred = MintCredential::from_http_request(&uri, &cookie_headers, Bytes::new()).unwrap();
        assert!(cred.authorization.is_none());
        assert_eq!(cred.cookie.as_ref().unwrap(), "t3_session=sess-1");

        // DPoP header or DPoP Authorization scheme must never be cached.
        let mut dpop_scheme = HeaderMap::new();
        dpop_scheme.insert(AUTHORIZATION, HeaderValue::from_static("DPoP bound-tok"));
        assert!(MintCredential::from_http_request(&uri, &dpop_scheme, Bytes::new()).is_none());

        let mut bearer_with_dpop = HeaderMap::new();
        bearer_with_dpop.insert(AUTHORIZATION, HeaderValue::from_static("Bearer secret-tok"));
        bearer_with_dpop.insert(
            HeaderName::from_static("dpop"),
            HeaderValue::from_static("proof-jwt"),
        );
        assert!(MintCredential::from_http_request(&uri, &bearer_with_dpop, Bytes::new()).is_none());

        // Missing auth/cookie returns None.
        assert!(MintCredential::from_http_request(&uri, &HeaderMap::new(), Bytes::new()).is_none());
    }

    #[test]
    fn mint_credential_omits_x_forwarded_for_when_configured() {
        let uri: http::Uri = "/api/auth/websocket-ticket/rpc".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer secret-tok"));
        headers.insert(
            HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("203.0.113.9"),
        );
        headers.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("app.example.com"),
        );
        headers.insert(
            http::header::FORWARDED,
            HeaderValue::from_static("for=203.0.113.9"),
        );

        let captured =
            MintCredential::from_http_request_with_options(&uri, &headers, Bytes::new(), false)
                .unwrap();
        assert_eq!(captured.x_forwarded_for.as_ref().unwrap(), "203.0.113.9");
        assert_eq!(
            captured.x_forwarded_host.as_ref().unwrap(),
            "app.example.com"
        );

        let omitted =
            MintCredential::from_http_request_with_options(&uri, &headers, Bytes::new(), true)
                .unwrap();
        assert!(omitted.x_forwarded_for.is_none());
        assert_eq!(
            omitted.x_forwarded_host.as_ref().unwrap(),
            "app.example.com"
        );
    }

    #[test]
    fn debug_formatting_never_leaks_secrets() {
        let store = Arc::new(WsTicketStore::new(16, Duration::from_secs(60)));
        let cred = bearer_cred("super-secret-bearer-token-999");
        let cred_dbg = format!("{cred:?}");
        assert!(!cred_dbg.contains("super-secret-bearer-token-999"));

        store.insert("secret-ws-ticket-xyz".to_string(), cred);
        let store_dbg = format!("{store:?}");
        assert!(!store_dbg.contains("secret-ws-ticket-xyz"));
        assert!(!store_dbg.contains("super-secret-bearer-token-999"));

        let lease = store.attach("secret-ws-ticket-xyz").unwrap();
        let lease_dbg = format!("{lease:?}");
        assert!(!lease_dbg.contains("secret-ws-ticket-xyz"));
        assert!(!lease_dbg.contains("super-secret-bearer-token-999"));
    }

    #[test]
    fn ticket_store_enforces_ttl_capacity_and_eviction_on_drop() {
        let store = Arc::new(WsTicketStore::new(2, Duration::from_secs(10)));
        let base = Instant::now();

        store.insert_at("t1".into(), bearer_cred("tok-1"), base);
        store.insert_at(
            "t2".into(),
            bearer_cred("tok-2"),
            base + Duration::from_secs(1),
        );
        assert_eq!(store.len(), 2);

        // Inserting a third entry evicts oldest idle entry (t1).
        store.insert_at(
            "t3".into(),
            bearer_cred("tok-3"),
            base + Duration::from_secs(2),
        );
        assert_eq!(store.len(), 2);
        assert!(
            store
                .attach_at("t1", base + Duration::from_secs(2))
                .is_none()
        );

        // Attach t2 before TTL expires.
        let lease_t2 = store
            .attach_at("t2", base + Duration::from_secs(5))
            .expect("t2 active");

        // Advance past TTL: idle t3 expires, but active t2 stays alive.
        let pruned = store.prune_expired_at(base + Duration::from_secs(20));
        assert_eq!(pruned, 1);
        assert_eq!(store.len(), 1);
        assert!(
            store
                .attach_at("t3", base + Duration::from_secs(20))
                .is_none()
        );

        // Dropping the lease evicts t2 immediately.
        drop(lease_t2);
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn query_param_helpers_extract_replace_and_encode_cleanly() {
        let uri = "ws://t3-hq0:3773/ws?orchestrationProtocol=2&wsTicket=old%2Bticket%2F1%3D#frag";
        assert_eq!(
            extract_query_param(uri, "wsTicket").as_deref(),
            Some("old+ticket/1=")
        );
        assert!(has_query_param(uri, "orchestrationProtocol"));
        assert!(!has_query_param(uri, "dpop"));

        let replaced = replace_query_param(uri, "wsTicket", "fresh+val/2=");
        assert_eq!(
            replaced,
            "ws://t3-hq0:3773/ws?orchestrationProtocol=2&wsTicket=fresh%2Bval%2F2%3D#frag"
        );
        assert_eq!(
            extract_query_param(&replaced, "wsTicket").as_deref(),
            Some("fresh+val/2=")
        );

        assert_eq!(
            replace_query_param("ws://t3-hq0:3773/ws", "wsTicket", "abc.123_~-"),
            "ws://t3-hq0:3773/ws?wsTicket=abc.123_~-"
        );
    }

    #[test]
    fn extract_ticket_from_json_supports_top_level_and_nested_fields() {
        let body = br#"{"ticket":"abc-123","nested":{"token":"def-456"},"empty":"   "}"#;
        assert_eq!(
            extract_ticket_from_json(body, &["ticket".to_string()]).as_deref(),
            Some("abc-123")
        );
        assert_eq!(
            extract_ticket_from_json(body, &["nested".to_string(), "token".to_string()]).as_deref(),
            Some("def-456")
        );
        assert!(extract_ticket_from_json(body, &["empty".to_string()]).is_none());
        assert!(extract_ticket_from_json(body, &["missing".to_string()]).is_none());
        assert!(extract_ticket_from_json(b"not-json", &["ticket".to_string()]).is_none());
    }
}
