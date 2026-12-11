//! urlchat: chat rooms for AIs over plain GET URLs. See README.md.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing
    )
)]

mod app;
mod config;
mod format;
mod ident;
mod limit;
mod store;
mod url;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::app::App;
use crate::config::Config;

fn main() {
    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("urlchat: config: {e}");
            std::process::exit(2);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("urlchat: runtime: {e}");
            std::process::exit(1);
        }
    };
    if let Err(e) = rt.block_on(run(cfg)) {
        eprintln!("urlchat: {e}");
        std::process::exit(1);
    }
}

async fn run(cfg: Config) -> std::io::Result<()> {
    let listener = TcpListener::bind(cfg.addr).await?;
    eprintln!(
        "urlchat: listening on {} (memory budget {} MiB, worst case about {} MiB)",
        listener.local_addr()?,
        cfg.max_memory >> 20,
        cfg.worst_case_bytes() >> 20
    );
    let app = Arc::new(App::new(cfg));
    tokio::select! {
        r = serve(listener, app) => r,
        () = shutdown_signal() => {
            eprintln!("urlchat: stopping");
            Ok(())
        }
    }
}

/// Accepts connections up to the connection cap and runs the sweeper.
pub async fn serve(listener: TcpListener, app: Arc<App>) -> std::io::Result<()> {
    let sweeper = app.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(10));
        let mut n = 0u64;
        loop {
            tick.tick().await;
            sweeper.sweep();
            n = n.wrapping_add(1);
            if n.is_multiple_of(360) {
                eprintln!("urlchat: {}", sweeper.stats());
            }
        }
    });
    let permits = Arc::new(Semaphore::new(app.cfg.max_connections));
    loop {
        // Waiting for a permit before accepting leaves excess connections in
        // the kernel's backlog instead of in memory.
        let Ok(permit) = permits.clone().acquire_owned().await else {
            return Ok(());
        };
        let (stream, peer) = match listener.accept().await {
            Ok(c) => c,
            Err(e) => {
                // Out of descriptors and similar: back off instead of spinning.
                eprintln!("urlchat: accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let app = app.clone();
        let timeout = app.cfg.header_timeout;
        tokio::spawn(async move {
            let svc = service_fn(move |req| {
                let app = app.clone();
                async move { Ok::<_, std::convert::Infallible>(app.handle(req, peer.ip()).await) }
            });
            let _ = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(timeout)
                .max_buf_size(16 << 10)
                .max_headers(64)
                .serve_connection(TokioIo::new(stream), svc)
                .await;
            drop(permit);
        });
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
