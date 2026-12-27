use std::fmt::Write;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

/// Lock-free Prometheus metrics for ws-relay.
#[derive(Debug, Default)]
pub struct Metrics {
    pub active_websockets: AtomicI64,
    pub websocket_connections_total: AtomicU64,
    pub upstream_reconnects_total: AtomicU64,
    pub seamless_handovers_total: AtomicU64,
    pub failed_handovers_total: AtomicU64,
    pub initial_connect_failures_total: AtomicU64,
    pub handover_client_disconnects_total: AtomicU64,
    pub orphaned_requests_total: AtomicU64,
    pub buffered_drops_total: AtomicU64,
    pub recorded_evictions_total: AtomicU64,
    pub hold_app_pongs_total: AtomicU64,
    pub hold_cache_hits_total: AtomicU64,
    pub hold_cache_slow_hits_total: AtomicU64,
    pub hold_cache_options_hits_total: AtomicU64,
    pub ws_ticket_remints_total: AtomicU64,
    pub ws_ticket_remint_failures_total: AtomicU64,
    pub http_requests_total: AtomicU64,
    pub http_errors_total: AtomicU64,
}

impl Metrics {
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let _ = writeln!(
            out,
            "# HELP ws_relay_active_websockets Current number of open downstream WebSocket connections."
        );
        let _ = writeln!(out, "# TYPE ws_relay_active_websockets gauge");
        let _ = writeln!(
            out,
            "ws_relay_active_websockets {}",
            self.active_websockets.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_websocket_connections_total Total accepted downstream WebSocket connections."
        );
        let _ = writeln!(out, "# TYPE ws_relay_websocket_connections_total counter");
        let _ = writeln!(
            out,
            "ws_relay_websocket_connections_total {}",
            self.websocket_connections_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_upstream_reconnects_total Total upstream WebSocket reconnect attempts."
        );
        let _ = writeln!(out, "# TYPE ws_relay_upstream_reconnects_total counter");
        let _ = writeln!(
            out,
            "ws_relay_upstream_reconnects_total {}",
            self.upstream_reconnects_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_seamless_handovers_total Total upstream handovers completed without dropping downstream."
        );
        let _ = writeln!(out, "# TYPE ws_relay_seamless_handovers_total counter");
        let _ = writeln!(
            out,
            "ws_relay_seamless_handovers_total {}",
            self.seamless_handovers_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_failed_handovers_total Total upstream handovers that timed out."
        );
        let _ = writeln!(out, "# TYPE ws_relay_failed_handovers_total counter");
        let _ = writeln!(
            out,
            "ws_relay_failed_handovers_total {}",
            self.failed_handovers_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_initial_connect_failures_total Total initial upstream WebSocket connection failures (including upstream HTTP rejections such as 4xx)."
        );
        let _ = writeln!(
            out,
            "# TYPE ws_relay_initial_connect_failures_total counter"
        );
        let _ = writeln!(
            out,
            "ws_relay_initial_connect_failures_total {}",
            self.initial_connect_failures_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_handover_client_disconnects_total Total downstream clients that disconnected during an upstream handover."
        );
        let _ = writeln!(
            out,
            "# TYPE ws_relay_handover_client_disconnects_total counter"
        );
        let _ = writeln!(
            out,
            "ws_relay_handover_client_disconnects_total {}",
            self.handover_client_disconnects_total
                .load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_orphaned_requests_total Total in-flight RPC requests orphaned by an upstream disconnect during handover."
        );
        let _ = writeln!(out, "# TYPE ws_relay_orphaned_requests_total counter");
        let _ = writeln!(
            out,
            "ws_relay_orphaned_requests_total {}",
            self.orphaned_requests_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_buffered_drops_total Total client frames dropped because the handover buffer was full."
        );
        let _ = writeln!(out, "# TYPE ws_relay_buffered_drops_total counter");
        let _ = writeln!(
            out,
            "ws_relay_buffered_drops_total {}",
            self.buffered_drops_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_recorded_evictions_total Total recorded subscriptions evicted due to recorder count or byte caps."
        );
        let _ = writeln!(out, "# TYPE ws_relay_recorded_evictions_total counter");
        let _ = writeln!(
            out,
            "ws_relay_recorded_evictions_total {}",
            self.recorded_evictions_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_hold_app_pongs_total Total application-level pong frames synthesized during handover."
        );
        let _ = writeln!(out, "# TYPE ws_relay_hold_app_pongs_total counter");
        let _ = writeln!(
            out,
            "ws_relay_hold_app_pongs_total {}",
            self.hold_app_pongs_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_hold_cache_hits_total Total cached HTTP responses served during upstream handover gaps."
        );
        let _ = writeln!(out, "# TYPE ws_relay_hold_cache_hits_total counter");
        let _ = writeln!(
            out,
            "ws_relay_hold_cache_hits_total {}",
            self.hold_cache_hits_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_hold_cache_slow_hits_total Total cached HTTP responses served because upstream exceeded fallback_after while a background refresh continued."
        );
        let _ = writeln!(out, "# TYPE ws_relay_hold_cache_slow_hits_total counter");
        let _ = writeln!(
            out,
            "ws_relay_hold_cache_slow_hits_total {}",
            self.hold_cache_slow_hits_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_hold_cache_options_hits_total Total cached HTTP OPTIONS CORS preflight responses served during upstream handover gaps."
        );
        let _ = writeln!(out, "# TYPE ws_relay_hold_cache_options_hits_total counter");
        let _ = writeln!(
            out,
            "ws_relay_hold_cache_options_hits_total {}",
            self.hold_cache_options_hits_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_ws_ticket_remints_total Total WebSocket tickets successfully re-minted on upstream reconnect."
        );
        let _ = writeln!(out, "# TYPE ws_relay_ws_ticket_remints_total counter");
        let _ = writeln!(
            out,
            "ws_relay_ws_ticket_remints_total {}",
            self.ws_ticket_remints_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_ws_ticket_remint_failures_total Total WebSocket ticket re-mint attempts that failed."
        );
        let _ = writeln!(
            out,
            "# TYPE ws_relay_ws_ticket_remint_failures_total counter"
        );
        let _ = writeln!(
            out,
            "ws_relay_ws_ticket_remint_failures_total {}",
            self.ws_ticket_remint_failures_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_http_requests_total Total HTTP requests proxied to upstream."
        );
        let _ = writeln!(out, "# TYPE ws_relay_http_requests_total counter");
        let _ = writeln!(
            out,
            "ws_relay_http_requests_total {}",
            self.http_requests_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP ws_relay_http_errors_total Total HTTP proxy requests that failed."
        );
        let _ = writeln!(out, "# TYPE ws_relay_http_errors_total counter");
        let _ = writeln!(
            out,
            "ws_relay_http_errors_total {}",
            self.http_errors_total.load(Ordering::Relaxed)
        );

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_prometheus_includes_initial_connect_and_handover_disconnect_counters() {
        let metrics = Metrics::default();
        metrics
            .initial_connect_failures_total
            .fetch_add(3, Ordering::Relaxed);
        metrics
            .handover_client_disconnects_total
            .fetch_add(2, Ordering::Relaxed);

        let rendered = metrics.render_prometheus();
        assert!(rendered.contains("ws_relay_initial_connect_failures_total 3\n"));
        assert!(rendered.contains("ws_relay_handover_client_disconnects_total 2\n"));
    }
}
