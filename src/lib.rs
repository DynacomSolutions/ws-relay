pub mod config;
pub mod hold_cache;
pub mod http_proxy;
pub mod metrics;
pub mod recorder;
pub mod ticket_store;
pub mod ws_relay;

use std::sync::Arc;
use std::time::Duration;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::config::RuntimeConfig;
use crate::hold_cache::HoldCacheStore;
use crate::http_proxy::handle_request;
use crate::metrics::Metrics;
use crate::ticket_store::WsTicketStore;

/// Runs the ws-relay server on the given listener until shutdown is signalled.
pub async fn serve(
    config: RuntimeConfig,
    listener: TcpListener,
    shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let ticket_store = config.ws_ticket_mint.as_ref().map(|mint_cfg| {
        Arc::new(WsTicketStore::new(
            mint_cfg.cache_max_entries,
            mint_cfg.pending_ttl,
        ))
    });
    serve_with_ticket_store(config, listener, shutdown_rx, ticket_store).await
}

/// Runs the ws-relay server using a caller-provided optional [`WsTicketStore`].
pub async fn serve_with_ticket_store(
    config: RuntimeConfig,
    listener: TcpListener,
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

    info!(
        listen = %listener.local_addr()?,
        upstream = %config.upstream.authority,
        "ws-relay listening"
    );

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("shutdown signal received; draining active connections");
                    break;
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let cfg = Arc::clone(&config);
                        let m = Arc::clone(&metrics);
                        let ts = ticket_store.clone();
                        let hc = hold_cache.clone();
                        let mut conn_shutdown = shutdown_rx.clone();
                        let svc_shutdown = shutdown_rx.clone();
                        let conn_drain = drain_tx.clone();

                        connections.spawn(async move {
                            let io = TokioIo::new(stream);
                            let service = service_fn(move |req| {
                                handle_request(
                                    req,
                                    peer_addr,
                                    Arc::clone(&cfg),
                                    Arc::clone(&m),
                                    ts.clone(),
                                    hc.clone(),
                                    svc_shutdown.clone(),
                                    conn_drain.clone(),
                                )
                            });
                            let conn = http1::Builder::new()
                                .serve_connection(io, service)
                                .with_upgrades();
                            tokio::pin!(conn);

                            tokio::select! {
                                res = &mut conn => {
                                    if let Err(err) = res {
                                        debug!(error = %err, peer = %peer_addr, "connection closed");
                                    }
                                }
                                _ = conn_shutdown.changed() => {
                                    if *conn_shutdown.borrow() {
                                        conn.as_mut().graceful_shutdown();
                                        let _ = conn.await;
                                    }
                                }
                            }
                        });
                    }
                    Err(err) => {
                        warn!(error = %err, "failed to accept tcp connection");
                    }
                }
            }
        }

        while connections.try_join_next().is_some() {}
    }

    while connections.join_next().await.is_some() {}
    if let Some(task) = sweep_task {
        let _ = task.await;
    }
    drop(drain_tx);
    let _ = drain_rx.recv().await;
    info!("ws-relay drained cleanly");
    Ok(())
}
