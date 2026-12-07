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
use vakya::{
    Request, Response,
    body::{Full, Incoming},
    connection::GracefulShutdown,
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

    let graceful = GracefulShutdown::new();
    let mut ctrl_c = pin!(karmaio::signal::ctrl_c()?);
    loop {
        // Ctrl-C is polled first. Dropping a pending accept on shutdown is fine:
        // the listener is about to close anyway.
        karmaio::select! {
            biased;
            _ = ctrl_c.as_mut() => break,
            accepted = listener.accept() => {
                let (socket, remote) = accepted?;
                let connection = Builder::new().serve_connection(socket, service_fn(hello));
                // The watched future joins the group now and drives the
                // connection on its own task.
                let watched = graceful.watch(connection);
                karmaio::runtime::spawn_local(async move {
                    match watched.await {
                        Ok(_) => println!("{remote}: connection closed"),
                        Err(error) => println!("{remote}: connection ended with {error}"),
                    }
                });
            }
        }
    }

    println!("shutting down {} connection(s)", graceful.count());
    // Stop admitting requests on every connection, and abort whatever is
    // still running once the grace period ends.
    graceful.shutdown_with_deadline(Instant::now() + GRACE).await;
    println!("all connections finished");
    Ok(())
}
