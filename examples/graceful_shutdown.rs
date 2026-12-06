//! A server that drains its connections gracefully on Ctrl-C.
//!
//! On the first Ctrl-C the server stops accepting, asks every connection to
//! finish its in-flight request, and aborts any connection still busy after a
//! grace period. It exits once every connection task has finished.
//!
//! Run with `cargo run --example graceful_shutdown --features "http1,server"`,
//! request `http://127.0.0.1:3000/`, and press Ctrl-C while it is sleeping.
use std::{
    convert::Infallible,
    net::SocketAddr,
    pin::pin,
    time::{Duration, Instant},
};

use bytes::Bytes;
use karmaio::runtime::{CancellationSource, CancellationToken, TaskTracker};
use vakya::{
    Request, Response,
    body::{Full, Incoming},
    server::conn::http1::Builder,
    service::service_fn,
};

/// How long in-flight requests may run after shutdown begins.
const GRACE: Duration = Duration::from_secs(5);

async fn hello(_: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    karmaio::time::sleep(Duration::from_secs(3)).await;
    Ok(Response::new(Full::new(Bytes::from("Hello World!"))))
}

#[karmaio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));
    let listener = karmaio::net::tcp::TcpListener::bind(addr).await?;
    println!("Listening on http://{addr}; press Ctrl-C to shut down");

    let shutdown = CancellationSource::new();
    let tracker = TaskTracker::new();
    let mut ctrl_c = pin!(karmaio::signal::ctrl_c()?);
    loop {
        // Ctrl-C is polled first. Dropping a pending accept on shutdown is fine:
        // the listener is about to close anyway.
        karmaio::select! {
            biased;
            _ = ctrl_c.as_mut() => break,
            accepted = listener.accept() => {
                let (socket, remote) = accepted?;
                tracker.spawn(serve(socket, remote, shutdown.token()));
            }
        }
    }

    println!("shutting down {} connection(s)", tracker.len());
    shutdown.cancel();
    tracker.close();
    tracker.wait().await;
    println!("all connections finished");
    Ok(())
}

async fn serve(socket: karmaio::net::tcp::TcpStream, remote: SocketAddr, shutdown: CancellationToken) {
    let connection = Builder::new().serve_connection(socket, service_fn(hello));
    let control = connection.control();
    // The connection future is pinned outside `select!`, so the shutdown
    // branch winning does not drop it: it keeps running below.
    let mut run = pin!(connection.run());
    let result = karmaio::select! {
        result = run.as_mut() => result,
        _ = shutdown.cancelled() => {
            // Stop admitting requests, and abort whatever is still running
            // once the grace period ends.
            control.graceful_shutdown_with_deadline(Instant::now() + GRACE);
            run.await
        }
    };
    match result {
        Ok(_) => println!("{remote}: connection closed"),
        Err(error) => println!("{remote}: connection ended with {error}"),
    }
}
