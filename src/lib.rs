pub mod config;
pub mod hold_cache;
pub mod http_proxy;
pub mod metrics;
pub mod recorder;
pub mod ticket_store;
pub mod ws_relay;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::header::{CONNECTION, CONTENT_TYPE, HeaderValue};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::config::{MIN_HTTP_MAX_BUF_BYTES, RuntimeConfig};
use crate::hold_cache::HoldCacheStore;
use crate::http_proxy::{
    ProxyBody, RetryBodyBudget, UpstreamHttpPool, handle_readyz, handle_request,
};
use crate::metrics::Metrics;
use crate::recorder::GlobalHandoverBufferBudget;
use crate::ticket_store::WsTicketStore;

const OVERFLOW_PROBE_PERMITS: usize = 8;
const OVERFLOW_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(1);
const OVERFLOW_MAX_BUF_BYTES: usize = MIN_HTTP_MAX_BUF_BYTES;
const HEALTH_LISTENER_MAX_CONNECTIONS: usize = 32;
const HEALTH_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(2);

async fn handle_overflow_request(
    req: Request<Incoming>,
    health_path: Arc<str>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let is_health = (req.method() == Method::GET || req.method() == Method::HEAD)
        && req.uri().path() == health_path.as_ref();

    let (status, body) = if is_health {
        (StatusCode::OK, Bytes::from_static(b"ok\n"))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Bytes::from_static(b"service unavailable\n"),
        )
    };

    let resp = Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(CONNECTION, "close")
        .body(Full::new(body))
        .expect("overflow response");
    Ok(resp)
}

async fn handle_health_listener_request(
    req: Request<Incoming>,
    config: Arc<RuntimeConfig>,
    conn_semaphore: Arc<Semaphore>,
    http_pool: Arc<UpstreamHttpPool>,
    shutdown: watch::Receiver<bool>,
) -> Result<Response<ProxyBody>, std::convert::Infallible> {
    let is_probe_method = req.method() == Method::GET || req.method() == Method::HEAD;
    let path = req.uri().path();

    let mut resp = if is_probe_method && path == config.health_path {
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(
                Full::new(Bytes::from_static(b"ok\n"))
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .expect("health response")
    } else if is_probe_method && path == config.ready_path {
        if conn_semaphore.available_permits() == 0 {
            Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(
                    Full::new(Bytes::from_static(b"at connection capacity\n"))
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .expect("readyz capacity response")
        } else {
            handle_readyz(&config, &http_pool, &shutdown).await
        }
    } else {
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(
                Full::new(Bytes::from_static(b"not found\n"))
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .expect("health listener 404 response")
    };

    resp.headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("close"));
    Ok(resp)
}

/// Runs the ws-relay server on the given listener until shutdown is signalled.
pub async fn serve(
    config: RuntimeConfig,
    listener: TcpListener,
    shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    serve_with_health_listener(config, listener, None, shutdown_rx).await
}

/// Runs the ws-relay server with an optional dedicated probe listener for `/healthz` and `/readyz`.
pub async fn serve_with_health_listener(
    config: RuntimeConfig,
    listener: TcpListener,
    health_listener: Option<TcpListener>,
    shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let ticket_store = config.ws_ticket_mint.as_ref().map(|mint_cfg| {
        Arc::new(WsTicketStore::new(
            mint_cfg.cache_max_entries,
            mint_cfg.pending_ttl,
        ))
    });
    serve_with_ticket_store_and_health_listener(
        config,
        listener,
        health_listener,
        shutdown_rx,
        ticket_store,
    )
    .await
}

/// Runs the ws-relay server using a caller-provided optional [`WsTicketStore`].
pub async fn serve_with_ticket_store(
    config: RuntimeConfig,
    listener: TcpListener,
    shutdown_rx: watch::Receiver<bool>,
    ticket_store: Option<Arc<WsTicketStore>>,
) -> std::io::Result<()> {
    serve_with_ticket_store_and_health_listener(config, listener, None, shutdown_rx, ticket_store)
        .await
}

/// Runs the ws-relay server using a caller-provided optional [`WsTicketStore`] and optional
/// dedicated probe listener.
pub async fn serve_with_ticket_store_and_health_listener(
    config: RuntimeConfig,
    listener: TcpListener,
    health_listener: Option<TcpListener>,
    mut shutdown_rx: watch::Receiver<bool>,
    ticket_store: Option<Arc<WsTicketStore>>,
) -> std::io::Result<()> {
    let config = Arc::new(config);
    let metrics = Arc::new(Metrics::default());
    let hold_cache = config.hold_cache.as_ref().map(|hc| {
        Arc::new(HoldCacheStore::with_max_options_entries(
            hc.max_options_entries,
        ))
    });
    let conn_semaphore = Arc::new(Semaphore::new(config.max_connections));
    let overflow_semaphore = Arc::new(Semaphore::new(OVERFLOW_PROBE_PERMITS));
    let health_semaphore = Arc::new(Semaphore::new(HEALTH_LISTENER_MAX_CONNECTIONS));
    let health_path: Arc<str> = Arc::from(config.health_path.as_str());
    let retry_body_budget = Arc::new(RetryBodyBudget::new(config.max_total_http_retry_body_bytes));
    let http_pool = Arc::new(UpstreamHttpPool::default());
    let handover_buffer_budget = Arc::new(GlobalHandoverBufferBudget::new(
        config.max_total_buffer_bytes,
    ));
    let mut connections = JoinSet::new();
    let (drain_tx, mut drain_rx) = mpsc::channel::<()>(1);

    let sweep_task =
        if let (Some(mint_cfg), Some(store)) = (&config.ws_ticket_mint, ticket_store.as_ref()) {
            let store = Arc::clone(store);
            let interval = mint_cfg
                .pending_ttl
                .min(Duration::from_secs(60))
                .max(Duration::from_secs(1));
            let mut sweep_shutdown = shutdown_rx.clone();
            Some(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = tokio::time::sleep(interval) => {
                            let _ = store.prune_expired();
                        }
                        _ = sweep_shutdown.changed() => {
                            if *sweep_shutdown.borrow() {
                                break;
                            }
                        }
                    }
                }
            }))
        } else {
            None
        };

    if let Some(ref hl) = health_listener {
        info!(
            listen = %listener.local_addr()?,
            health_listen = %hl.local_addr()?,
            upstream = %config.upstream.authority,
            "ws-relay listening"
        );
    } else {
        info!(
            listen = %listener.local_addr()?,
            upstream = %config.upstream.authority,
            "ws-relay listening"
        );
    }

    loop {
        while connections.try_join_next().is_some() {}

        if *shutdown_rx.borrow() {
            info!("shutdown signal received; draining active connections");
            break;
        }

        tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    info!("shutdown signal received; draining active connections");
                    break;
                }
            }
            accepted = async {
                match health_listener.as_ref() {
                    Some(hl) => hl.accept().await,
                    None => std::future::pending().await,
                }
            } => {
                match accepted {
                    Ok((stream, peer_addr)) => {
                        if let Ok(health_permit) = Arc::clone(&health_semaphore).try_acquire_owned() {
                            let _ = stream.set_nodelay(true);
                            let cfg = Arc::clone(&config);
                            let sem = Arc::clone(&conn_semaphore);
                            let pool = Arc::clone(&http_pool);
                            let mut conn_shutdown = shutdown_rx.clone();
                            let svc_shutdown = shutdown_rx.clone();
                            let conn_drain = drain_tx.clone();

                            connections.spawn(async move {
                                let io = TokioIo::new(stream);
                                let service = service_fn(move |req| {
                                    handle_health_listener_request(
                                        req,
                                        Arc::clone(&cfg),
                                        Arc::clone(&sem),
                                        Arc::clone(&pool),
                                        svc_shutdown.clone(),
                                    )
                                });
                                let mut builder = http1::Builder::new();
                                builder
                                    .timer(TokioTimer::new())
                                    .header_read_timeout(HEALTH_HEADER_READ_TIMEOUT)
                                    .max_buf_size(OVERFLOW_MAX_BUF_BYTES)
                                    .keep_alive(false);
                                let conn = builder.serve_connection(io, service);
                                tokio::pin!(conn);

                                if *conn_shutdown.borrow() {
                                    conn.as_mut().graceful_shutdown();
                                    let _ = conn.await;
                                } else {
                                    loop {
                                        tokio::select! {
                                            res = &mut conn => {
                                                if let Err(err) = res {
                                                    debug!(error = %err, peer = %peer_addr, "health listener connection closed");
                                                }
                                                break;
                                            }
                                            changed = conn_shutdown.changed() => {
                                                if changed.is_err() || *conn_shutdown.borrow() {
                                                    conn.as_mut().graceful_shutdown();
                                                    let _ = conn.await;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }

                                drop(conn_drain);
                                drop(health_permit);
                            });
                        } else {
                            debug!(
                                peer = %peer_addr,
                                "health listener connection cap reached; rejecting incoming connection"
                            );
                            drop(stream);
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "failed to accept tcp connection on health listener");
                    }
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer_addr)) => {
                        if let Ok(permit) = Arc::clone(&conn_semaphore).try_acquire_owned() {
                            let _ = stream.set_nodelay(true);
                            let cfg = Arc::clone(&config);
                            let m = Arc::clone(&metrics);
                            let ts = ticket_store.clone();
                            let hc = hold_cache.clone();
                            let pool = Arc::clone(&http_pool);
                            let budget = Arc::clone(&retry_body_budget);
                            let ws_buffer_budget = Arc::clone(&handover_buffer_budget);
                            let mut conn_shutdown = shutdown_rx.clone();
                            let svc_shutdown = shutdown_rx.clone();
                            let conn_drain = drain_tx.clone();

                            connections.spawn(async move {
                                let header_read_timeout = cfg.http_header_read_timeout;
                                let max_buf_bytes = cfg.http_max_buf_bytes;
                                let (ws_guard_tx, mut ws_guard_rx) = mpsc::channel::<()>(1);

                                {
                                    let io = TokioIo::new(stream);
                                    let req_ws_guard = ws_guard_tx.clone();
                                    let service = service_fn(move |req| {
                                        handle_request(
                                            req,
                                            peer_addr,
                                            Arc::clone(&cfg),
                                            Arc::clone(&m),
                                            ts.clone(),
                                            hc.clone(),
                                            Arc::clone(&pool),
                                            Arc::clone(&budget),
                                            Arc::clone(&ws_buffer_budget),
                                            svc_shutdown.clone(),
                                            req_ws_guard.clone(),
                                        )
                                    });
                                    let mut builder = http1::Builder::new();
                                    builder
                                        .timer(TokioTimer::new())
                                        .header_read_timeout(header_read_timeout)
                                        .max_buf_size(max_buf_bytes);
                                    let conn = builder.serve_connection(io, service).with_upgrades();
                                    tokio::pin!(conn);

                                    if *conn_shutdown.borrow() {
                                        conn.as_mut().graceful_shutdown();
                                        let _ = conn.await;
                                    } else {
                                        loop {
                                            tokio::select! {
                                                res = &mut conn => {
                                                    if let Err(err) = res {
                                                        debug!(error = %err, peer = %peer_addr, "connection closed");
                                                    }
                                                    break;
                                                }
                                                changed = conn_shutdown.changed() => {
                                                    if changed.is_err() || *conn_shutdown.borrow() {
                                                        conn.as_mut().graceful_shutdown();
                                                        let _ = conn.await;
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }

                                // Hold the connection permit and drain guard until any upgraded
                                // WebSocket session spawned from this connection finishes.
                                drop(ws_guard_tx);
                                let _ = ws_guard_rx.recv().await;
                                drop(conn_drain);
                                drop(permit);
                            });
                        } else if let Ok(overflow_permit) =
                            Arc::clone(&overflow_semaphore).try_acquire_owned()
                        {
                            let _ = stream.set_nodelay(true);
                            let health_path = Arc::clone(&health_path);
                            let mut conn_shutdown = shutdown_rx.clone();
                            let conn_drain = drain_tx.clone();

                            connections.spawn(async move {
                                let io = TokioIo::new(stream);
                                let service = service_fn(move |req| {
                                    handle_overflow_request(req, Arc::clone(&health_path))
                                });
                                let mut builder = http1::Builder::new();
                                builder
                                    .timer(TokioTimer::new())
                                    .header_read_timeout(OVERFLOW_HEADER_READ_TIMEOUT)
                                    .max_buf_size(OVERFLOW_MAX_BUF_BYTES)
                                    .keep_alive(false);
                                let conn = builder.serve_connection(io, service);
                                tokio::pin!(conn);

                                if *conn_shutdown.borrow() {
                                    conn.as_mut().graceful_shutdown();
                                    let _ = conn.await;
                                } else {
                                    loop {
                                        tokio::select! {
                                            res = &mut conn => {
                                                if let Err(err) = res {
                                                    debug!(error = %err, peer = %peer_addr, "overflow connection closed");
                                                }
                                                break;
                                            }
                                            changed = conn_shutdown.changed() => {
                                                if changed.is_err() || *conn_shutdown.borrow() {
                                                    conn.as_mut().graceful_shutdown();
                                                    let _ = conn.await;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }

                                drop(conn_drain);
                                drop(overflow_permit);
                            });
                        } else {
                            debug!(
                                peer = %peer_addr,
                                max_connections = config.max_connections,
                                "connection cap and overflow pool reached; rejecting incoming connection"
                            );
                            drop(stream);
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "failed to accept tcp connection");
                    }
                }
            }
        }
    }

    // Close listening sockets before draining so the kernel stops completing new TCP
    // handshakes into an unaccepted backlog; clients fail fast instead of hanging.
    drop(listener);
    drop(health_listener);

    let drain_deadline = Instant::now() + config.shutdown_drain_timeout;
    let mut drained_cleanly = true;

    loop {
        let remaining = drain_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            if !connections.is_empty() {
                drained_cleanly = false;
                warn!(
                    remaining_connections = connections.len(),
                    timeout_ms = config.shutdown_drain_timeout.as_millis() as u64,
                    "shutdown drain deadline expired; aborting remaining connections"
                );
                connections.abort_all();
                while connections.join_next().await.is_some() {}
            }
            break;
        }
        match tokio::time::timeout(remaining, connections.join_next()).await {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {
                drained_cleanly = false;
                warn!(
                    remaining_connections = connections.len(),
                    timeout_ms = config.shutdown_drain_timeout.as_millis() as u64,
                    "shutdown drain deadline expired; aborting remaining connections"
                );
                connections.abort_all();
                while connections.join_next().await.is_some() {}
                break;
            }
        }
    }

    if let Some(mut task) = sweep_task {
        let remaining = drain_deadline.saturating_duration_since(Instant::now());
        if tokio::time::timeout(remaining.max(Duration::from_millis(50)), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }

    drop(drain_tx);
    let remaining = drain_deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        if !drain_rx.is_closed() {
            drained_cleanly = false;
            warn!(
                timeout_ms = config.shutdown_drain_timeout.as_millis() as u64,
                "shutdown drain deadline expired with detached tasks still active"
            );
        }
    } else if tokio::time::timeout(remaining, drain_rx.recv())
        .await
        .is_err()
    {
        drained_cleanly = false;
        warn!(
            timeout_ms = config.shutdown_drain_timeout.as_millis() as u64,
            "shutdown drain deadline expired while waiting for detached tasks"
        );
    }

    if drained_cleanly {
        info!("ws-relay drained cleanly");
    } else {
        info!("ws-relay shutdown completed after drain timeout");
    }
    Ok(())
}
