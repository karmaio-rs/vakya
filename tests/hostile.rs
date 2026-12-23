//! Requests that a proxy and a server could read differently. Each one carries a
//! second request behind it, which must be served only where the first one
//! plainly ends.
#![cfg(all(feature = "http1", feature = "server"))]
mod support;

use bytes::Bytes;
use std::{cell::RefCell, convert::Infallible};
use support::transport::{ObservedWriter, ReadStep, Reader, output};
use vakya::{
    Request, Response,
    body::{BodyExt, Empty, Incoming},
    server::conn::http1::Builder,
    service::service_fn,
};

const NEXT: &str = "GET /smuggled HTTP/1.1\r\nHost: a\r\n\r\n";

/// What the service does with a request body.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Service {
    Reads,
    Drops,
}

/// Sends `wire` in pieces of `width` bytes, and returns the paths that were
/// served with the statuses that were sent.
fn serve(wire: &str, service: Service, width: usize) -> (Vec<String>, Vec<u16>) {
    karmaio::Runtime::new().unwrap().block_on(async {
        let served = RefCell::new(Vec::new());
        let handler = service_fn(async |request: Request<Incoming>| {
            let path = request.uri().path().to_owned();
            if service == Service::Drops {
                drop(request);
                served.borrow_mut().push(path);
            } else if request.into_body().collect(1 << 20).await.is_ok() {
                served.borrow_mut().push(path);
            }
            Ok::<_, Infallible>(Response::new(Empty::new()))
        });
        let steps = wire
            .as_bytes()
            .chunks(width)
            .map(|part| ReadStep::Data(Bytes::copy_from_slice(part)));
        let (writer, bytes) = ObservedWriter::new();
        // Whether this ends in an error is not the point here.
        let _ = Builder::new()
            .half_close(true)
            .serve_connection((Reader::new(steps), writer), handler)
            .run()
            .await;
        let statuses = output(&bytes)
            .split("HTTP/1.1 ")
            .skip(1)
            .map(|response| response[..3].parse().unwrap())
            .collect();
        (served.into_inner(), statuses)
    })
}

fn each_way(wire: &str, check: impl Fn(Service, Vec<String>, Vec<u16>)) {
    for service in [Service::Reads, Service::Drops] {
        for width in [1, 7, usize::MAX] {
            let (served, statuses) = serve(wire, service, width);
            check(service, served, statuses);
        }
    }
}

fn post(fields: &str, body: &str) -> String {
    format!("POST / HTTP/1.1\r\nHost: a\r\n{fields}\r\n\r\n{body}{NEXT}")
}

#[test]
fn malformed_bodies_never_lead_to_the_next_request() {
    for body in [
        "3;a\nb\r\nabc\r\n0\r\n\r\n",
        "3;a\rb\r\nabc\r\n0\r\n\r\n",
        "3\nabc\r\n0\r\n\r\n",
        "3\r\nabc\n0\r\n\r\n",
        "3\r\nabcXX0\r\n\r\n",
        "3;a=\"\r\nabc\r\n0\r\n\r\n",
        "+3\r\nabc\r\n0\r\n\r\n",
        "0x3\r\nabc\r\n0\r\n\r\n",
        "10000000000000003\r\nabc\r\n0\r\n\r\n",
        " 3\r\nabc\r\n0\r\n\r\n",
        "-1\r\nabc\r\n0\r\n\r\n",
        "\r\nabc\r\n0\r\n\r\n",
        "0\r\nContent-Length: 5\r\n\r\n",
        "0\r\nbad name: x\r\n\r\n",
    ] {
        each_way(
            &post("Transfer-Encoding: chunked", body),
            |service, served, statuses| {
                assert!(!served.contains(&"/smuggled".to_owned()), "{body:?} {service:?}");
                assert!(statuses.len() <= 1, "{body:?} {service:?}: {statuses:?}");
            },
        );
    }
}

#[test]
fn ambiguous_or_malformed_heads_are_refused() {
    let chunked = "0\r\n\r\n";
    for wire in [
        post("Content-Length: 3\r\nTransfer-Encoding: chunked", chunked),
        post("Content-Length: 3\r\nContent-Length: 4", "abcd"),
        post("Content-Length: +3", "abc"),
        post("Content-Length: 3 3", "abc"),
        post("Transfer-Encoding: chunked, identity", chunked),
        post("Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked", chunked),
        post("Transfer-Encoding: xchunked", chunked),
        post("Transfer-Encoding: chunked", chunked).replacen("HTTP/1.1", "HTTP/1.0", 1),
        post("Transfer-Encoding : chunked", chunked),
        post("X: a\r\n Transfer-Encoding: chunked", chunked),
        post("X: a\rTransfer-Encoding: chunked", chunked),
        post("X: a\0b", ""),
        post("Host: b", ""),
        post("Expect: y 100-continue\r\nContent-Length: 3", "abc"),
    ] {
        each_way(&wire, |service, served, statuses| {
            assert!(served.is_empty(), "{wire:?} {service:?}: {served:?}");
            assert_eq!(statuses, [400], "{wire:?} {service:?}");
        });
    }
}

#[test]
fn the_next_request_starts_where_a_valid_body_ends() {
    for wire in [
        post("Transfer-Encoding: chunked", "3\r\nabc\r\n0\r\n\r\n"),
        post(
            "Transfer-Encoding: chunked",
            "3;a=b;c=\"d\"\r\nabc\r\n0;e\r\nX: y\r\n\r\n",
        ),
        // The body looks like a request, and its length says otherwise.
        post(
            &format!("Content-Length: {}", NEXT.len()),
            &NEXT.replace("smuggled", "embedded"),
        ),
        post("Content-Length: 3", "abc").replacen("POST", "GET", 1),
        post("Content-Length: 3, 3", "abc"),
        post("Expect: 100-continue\r\nContent-Length: 3", "abc"),
    ] {
        let expects = wire.contains("Expect");
        each_way(&wire, |service, served, statuses| {
            // A client that waits for permission may not send a body that nobody
            // asked for. Unless all of it is here, the connection has to end.
            if expects && service == Service::Drops && served.len() == 1 {
                return;
            }
            assert_eq!(served, ["/", "/smuggled"], "{wire:?} {service:?}");
            assert_eq!(statuses.iter().filter(|&&status| status == 200).count(), 2);
        });
    }
}
