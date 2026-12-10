//! A simple HTTP proxy that forwards requests and tunnels `CONNECT`.
//!
//! 1. `cargo run --example http_proxy --features "http1,client,server"`
//! 2. `export http_proxy=http://127.0.0.1:8100`
//! 3. `curl -i http://example.com/`
use std::{convert::Infallible, io, net::SocketAddr};

use bytes::Bytes;
use karmaio::net::{
    split::{OwnedReadHalf, OwnedWriteHalf},
    tcp::TcpStream,
};
use vakya::{
    Method, Request, Response, StatusCode,
    body::{BodyExt, BoxBody, Empty, Full, Incoming},
    client::conn::http1::Builder as ClientBuilder,
    error::Error,
    server::{RequestContext, conn::http1::Builder as ServerBuilder, with_context},
    upgrade::Upgraded,
};

async fn proxy(
    req: Request<Incoming>,
    mut context: RequestContext,
) -> Result<Response<BoxBody<'static, Bytes, Error>>, Error> {
    println!("req: {req:?}");

    if req.method() == Method::CONNECT {
        let Some(addr) = host_addr(req.uri()) else {
            eprintln!("CONNECT host is not socket addr: {:?}", req.uri());
            let mut resp = Response::new(full("CONNECT must be to a socket address"));
            *resp.status_mut() = StatusCode::BAD_REQUEST;
            return Ok(resp);
        };

        let upgrade = context.on_upgrade();
        karmaio::runtime::spawn_local(async move {
            let upgraded = match upgrade.await {
                Ok(upgraded) => upgraded,
                Err(error) => return eprintln!("upgrade error: {error}"),
            };
            // `serve_connection` hands off the original TCP halves; recover them unboxed.
            let Ok(upgraded) = upgraded.downcast::<OwnedReadHalf<TcpStream>, OwnedWriteHalf<TcpStream>>() else {
                return eprintln!("upgrade used an unexpected transport");
            };
            if let Err(error) = tunnel(upgraded, addr).await {
                eprintln!("server io error: {error}");
            }
        });

        return Ok(Response::new(empty()));
    }

    let host = req.uri().host().ok_or_else(|| io::Error::other("uri has no host"))?;
    let port = req.uri().port_u16().unwrap_or(80);
    // Karmaio resolves the name without blocking the runtime thread.
    let stream = TcpStream::connect((host, port)).await?;
    let (sender, conn) = ClientBuilder::new()
        .preserve_header_case(true)
        .title_case_headers(true)
        .handshake::<_, Incoming>(stream);
    karmaio::runtime::spawn_local(async move {
        if let Err(err) = conn.run().await {
            eprintln!("Connection failed: {err:?}");
        }
    });

    let resp = sender
        .send_request(req)
        .await
        .map_err(|err| io::Error::other(err.to_string()))?;
    Ok(resp.map(|body| body.boxed()))
}

fn host_addr(uri: &http::Uri) -> Option<String> {
    uri.authority().map(|auth| auth.to_string())
}

fn empty() -> BoxBody<'static, Bytes, Error> {
    Empty::new().map_err(infallible).boxed()
}

fn full(chunk: impl Into<Bytes>) -> BoxBody<'static, Bytes, Error> {
    Full::new(chunk.into()).map_err(infallible).boxed()
}

fn infallible(never: Infallible) -> Error {
    match never {}
}

async fn tunnel(
    upgraded: Upgraded<OwnedReadHalf<TcpStream>, OwnedWriteHalf<TcpStream>>,
    addr: String,
) -> io::Result<()> {
    let server = TcpStream::connect(addr).await?;
    // Copies both directions, propagating each side's end of input as a
    // half-close, until both directions finish.
    let (from_client, from_server) = karmaio::io::copy_bidirectional(upgraded, server).await?;
    println!("client wrote {from_client} bytes and received {from_server} bytes");
    Ok(())
}

#[karmaio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = SocketAddr::from(([127, 0, 0, 1], 8100));
    let listener = karmaio::net::tcp::TcpListener::bind(addr).await?;
    println!("Listening on http://{addr}");

    loop {
        let (socket, _) = listener.accept().await?;
        karmaio::runtime::spawn_local(async move {
            if let Err(err) = ServerBuilder::new()
                .preserve_header_case(true)
                .title_case_headers(true)
                .serve_connection(socket, with_context(proxy))
                .run()
                .await
            {
                eprintln!("Failed to serve connection: {err:?}");
            }
        });
    }
}
