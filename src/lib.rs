pub mod config;
pub mod http_proxy;
pub mod metrics;
pub mod recorder;
pub mod ws_relay;

use std::sync::Arc;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::config::RuntimeConfig;
use crate::http_proxy::handle_request;
use crate::metrics::Metrics;

/// Runs the ws-relay server on the given listener until shutdown is signalled.
pub async fn serve(
    config: RuntimeConfig,
    listener: TcpListener,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let config = Arc::new(config);
    let metrics = Arc::new(Metrics::default());
    let mut connections = JoinSet::new();
    let (drain_tx, mut drain_rx) = mpsc::channel::<()>(1);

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
    drop(drain_tx);
    let _ = drain_rx.recv().await;
    info!("ws-relay drained cleanly");
    Ok(())
}
