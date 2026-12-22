use std::collections::HashMap;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, StatusCode};

/// Cached successful HTTP response served only during an upstream handover gap.
#[derive(Debug, Clone)]
pub struct CachedResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub cached_at: Instant,
}

/// Bounded in-memory cache for opt-in hold-window fallback responses on configured paths.
#[derive(Debug, Default)]
pub struct HoldCacheStore {
    entries: RwLock<HashMap<String, CachedResponse>>,
}

impl HoldCacheStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_fresh(&self, path: &str, max_age: Duration) -> Option<CachedResponse> {
        let guard = self.entries.read().ok()?;
        let entry = guard.get(path)?;
        if entry.cached_at.elapsed() <= max_age {
            Some(entry.clone())
        } else {
            None
        }
    }

    pub fn insert(&self, path: String, status: StatusCode, headers: HeaderMap, body: Bytes) {
        if let Ok(mut guard) = self.entries.write() {
            guard.insert(
                path,
                CachedResponse {
                    status,
                    headers,
                    body,
                    cached_at: Instant::now(),
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::{CONTENT_TYPE, HeaderValue};

    #[test]
    fn stores_and_returns_fresh_entries() {
        let store = HoldCacheStore::new();
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        store.insert(
            "/.well-known/t3/environment".to_string(),
            StatusCode::OK,
            headers,
            Bytes::from_static(br#"{"ok":true}"#),
        );

        let entry = store
            .get_fresh("/.well-known/t3/environment", Duration::from_secs(60))
            .expect("fresh entry");
        assert_eq!(entry.status, StatusCode::OK);
        assert_eq!(entry.body, Bytes::from_static(br#"{"ok":true}"#));
        assert!(store.get_fresh("/other", Duration::from_secs(60)).is_none());
    }

    #[test]
    fn expires_stale_entries() {
        let store = HoldCacheStore::new();
        store.insert(
            "/.well-known/t3/environment".to_string(),
            StatusCode::OK,
            HeaderMap::new(),
            Bytes::from_static(b"ok"),
        );

        if let Ok(mut guard) = store.entries.write()
            && let Some(entry) = guard.get_mut("/.well-known/t3/environment")
        {
            entry.cached_at = Instant::now() - Duration::from_secs(10);
        }

        assert!(
            store
                .get_fresh("/.well-known/t3/environment", Duration::from_secs(5))
                .is_none()
        );
    }
}
