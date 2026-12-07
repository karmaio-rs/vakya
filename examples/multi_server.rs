//! Two servers on different ports, driven concurrently on one runtime thread.
//!
//! Run with `cargo run --example multi_server --features "http1,server"`, then
//! request `http://127.0.0.1:1337/` and `http://127.0.0.1:1338/`.
use std::{convert::Infallible, io, net::SocketAddr};

use bytes::Bytes;
use karmaio::net::tcp::TcpListener;
use vakya::{
    Request, Response,
    body::{Full, Incoming},
    server::conn::http1::Builder,
    service::service_fn,
};

static INDEX1: &[u8] = b"The 1st service!";
static INDEX2: &[u8] = b"The 2nd service!";

/// Accepts connections forever, answering every request with `index`.
async fn serve(listener: TcpListener, index: &'static [u8]) -> io::Result<()> {
    loop {
        let (socket, _) = listener.accept().await?;
        karmaio::runtime::spawn_local(async move {
            let service = service_fn(async |_: Request<Incoming>| {
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(index))))
            });
            if let Err(err) = Builder::new().serve_connection(socket, service).await {
                eprintln!("Error serving connection: {err:?}");
            }
        });
    }
}

#[karmaio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr1 = SocketAddr::from(([127, 0, 0, 1], 1337));
    let addr2 = SocketAddr::from(([127, 0, 0, 1], 1338));

    // Bind both listeners first so either failure is reported before serving.
    let listener1 = TcpListener::bind(addr1).await?;
    let listener2 = TcpListener::bind(addr2).await?;
    println!("Listening on http://{addr1} and http://{addr2}");

    // Both accept loops share this task; each connection runs on its own local task.
    karmaio::try_join!(serve(listener1, INDEX1), serve(listener2, INDEX2))?;
    Ok(())
}
