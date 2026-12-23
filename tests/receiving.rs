//! How large the receives of a connection are, and in how many pieces a body
//! reaches the application.
#![cfg(all(feature = "http1", feature = "server"))]
mod support;

use bytes::Bytes;
use karmaio::{
    buf::{BufResult, IoBufMut},
    io::AsyncRead,
};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};
use support::{
    future::poll,
    transport::{Gate, ReadStep, Reader, Writer},
};
use vakya::{
    Request, Response,
    body::{Body, BodyExt, CollectError, Empty, Incoming},
    connection::ConnectionOutcome,
    error::Error,
    server::conn::http1::Builder,
    service::service_fn,
};

/// Records the space of every read.
struct Spaces(Reader, Rc<RefCell<Vec<usize>>>);

impl AsyncRead for Spaces {
    async fn read<B: IoBufMut>(&mut self, mut buffer: B) -> BufResult<usize, B> {
        self.1.borrow_mut().push(buffer.as_uninit().len());
        self.0.read(buffer).await
    }
}

/// A request with `length` bytes of content, in one piece.
fn upload(length: usize) -> ReadStep {
    let mut request = format!("POST / HTTP/1.1\r\nHost: test\r\nContent-Length: {length}\r\n\r\n").into_bytes();
    request.extend((0..length).map(|index| index as u8));
    ReadStep::Data(request.into())
}

fn is_content(bytes: &[u8]) -> bool {
    bytes.iter().enumerate().all(|(index, &byte)| byte == index as u8)
}

#[test]
fn a_body_arrives_with_its_head_after_others_of_its_size() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for (length, frames) in [(20_000, [2, 1, 1]), (100_000, [3, 2, 2])] {
            let spaces = Rc::new(RefCell::new(Vec::new()));
            let seen = RefCell::new(Vec::new());
            let service = service_fn(async |request: Request<Incoming>| {
                let mut body = request.into_body();
                let mut content = Vec::new();
                let mut count = 0;
                while let Some(frame) = body.next_frame().await? {
                    content.extend_from_slice(&frame.into_data().unwrap());
                    count += 1;
                }
                assert!(content.len() == length && is_content(&content));
                seen.borrow_mut().push(count);
                Ok::<_, Error>(Response::new(Empty::new()))
            });
            let reader = Spaces(
                Reader::new([upload(length), upload(length), upload(length)]),
                spaces.clone(),
            );
            let outcome = Builder::new()
                .serve_connection((reader, Writer::new([])), service)
                .run()
                .await;
            assert!(matches!(outcome.unwrap(), ConnectionOutcome::Closed));
            assert_eq!(seen.into_inner(), frames, "{length}");
            // The last one waited for another request, after the largest bodies.
            assert_eq!(spaces.borrow()[0], 4096);
            assert!(*spaces.borrow().last().unwrap() <= 32 * 1024, "{spaces:?}");
        }
    });
}

/// A request in pieces that arrive one after another, cut at these places.
fn in_pieces(request: ReadStep, cuts: &[usize]) -> Vec<ReadStep> {
    let ReadStep::Data(mut rest) = request else {
        unreachable!()
    };
    let mut start = 0;
    let mut steps = Vec::new();
    for &cut in cuts {
        steps.push(ReadStep::Data(rest.split_to(cut - start)));
        start = cut;
    }
    steps.push(ReadStep::Data(rest));
    steps
}

/// Collects one request body. Returns the outcome with the number of frames that
/// it came in, and the space of every read.
async fn collect(
    builder: &Builder,
    steps: Vec<ReadStep>,
    limit: usize,
) -> (Option<Result<Bytes, CollectError<Error>>>, usize, Vec<usize>) {
    let spaces = Rc::new(RefCell::new(Vec::new()));
    let (collected, frames) = (RefCell::new(None), Cell::new(0));
    let service = service_fn(async |request: Request<Incoming>| {
        let body = request.into_body().inspect_frame(|_| frames.set(frames.get() + 1));
        *collected.borrow_mut() = Some(body.collect(limit).await.map(|body| body.into_parts().0));
        Ok::<_, Error>(Response::new(Empty::new()))
    });
    let transport = (Spaces(Reader::new(steps), spaces.clone()), Writer::new([]));
    let _ = builder.serve_connection(transport, service).run().await;
    (collected.into_inner(), frames.get(), spaces.take())
}

#[test]
fn a_collected_body_comes_in_one_piece_however_it_arrives() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let mut small = Builder::new();
        small.read_buffer_limits(1024, 2048);
        for builder in [&Builder::new(), &small] {
            for cuts in [&[][..], &[30], &[100, 101, 90_000], &[4096, 50_000, 60_000, 70_000]] {
                let (collected, frames, spaces) = collect(builder, in_pieces(upload(100_000), cuts), 100_000).await;
                let content = collected.unwrap().unwrap();
                assert!(content.len() == 100_000 && is_content(&content), "{cuts:?}");
                assert_eq!(frames, 1, "{cuts:?} {spaces:?}");
                // It leaves no room for what follows the body.
                assert!(spaces.iter().all(|&space| space <= 100_000), "{spaces:?}");
            }
        }
    });
}

#[test]
fn a_collected_body_that_ends_early_or_is_never_sent_fails() {
    karmaio::Runtime::new().unwrap().block_on(async {
        for length in [100_001, 1 << 40, u64::MAX / 2] {
            let head = format!("POST / HTTP/1.1\r\nHost: test\r\nContent-Length: {length}\r\n\r\n");
            let steps = vec![
                ReadStep::Data(head.into()),
                ReadStep::Data(Bytes::from(vec![1; 100_000])),
            ];
            let (collected, _, spaces) = collect(&Builder::new(), steps, usize::MAX).await;
            // The service is dropped or gets an error, but never an incomplete body.
            assert!(!matches!(collected, Some(Ok(_))), "{length}");
            assert!(spaces.iter().all(|&space| space <= 256 * 1024), "{spaces:?}");
        }
    });
}

#[test]
fn chunked_bodies_are_collected_as_they_arrive() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let steps = [
            "POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n",
            "3\r\ndef\r\n0\r\n\r\n",
        ];
        let steps = steps.map(|step| ReadStep::Data(Bytes::from_static(step.as_bytes())));
        let (collected, frames, _) = collect(&Builder::new(), steps.into(), 6).await;
        assert_eq!(collected.unwrap().unwrap(), "abcdef");
        assert!(frames > 1, "each chunk is a frame of its own");
    });
}

#[test]
fn a_streamed_body_is_not_held_back() {
    karmaio::Runtime::new().unwrap().block_on(async {
        let rest = Gate::default();
        let mut steps = in_pieces(upload(1000), &[500]);
        steps.insert(1, ReadStep::Wait(rest.clone()));
        let service = service_fn(async |request: Request<Incoming>| {
            let mut body = request.into_body();
            let first = body.next_frame().await?.unwrap().into_data().unwrap();
            assert!(!rest.is_open() && is_content(&first));

            // A consumer that gives up on collecting gets the rest in any form.
            let mut waiting = Box::pin((&mut body).collect(1000));
            assert!(poll(waiting.as_mut()).is_pending());
            drop(waiting);
            rest.open();
            let second = body.next_frame().await?.unwrap().into_data().unwrap();
            assert!(is_content(&[first, second].concat()));
            assert!(body.next_frame().await?.is_none());
            Ok::<_, Error>(Response::new(Empty::new()))
        });
        let transport = (Reader::new(steps), Writer::new([]));
        let outcome = Builder::new().serve_connection(transport, service).run().await;
        assert!(matches!(outcome.unwrap(), ConnectionOutcome::Closed));
    });
}

#[cfg(feature = "client")]
#[test]
fn a_client_collects_a_response_in_one_piece() {
    use support::transport::answering;

    karmaio::Runtime::new().unwrap().block_on(async {
        let content: Vec<u8> = (0..100_000).map(|index| index as u8).collect();
        let head = "HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\n";
        let reader = Reader::new([
            ReadStep::Data(head.into()),
            ReadStep::Data(content[..60_000].to_vec().into()),
            ReadStep::Data(content[60_000..].to_vec().into()),
        ]);
        let (sender, connection) =
            vakya::client::conn::http1::Builder::new().handshake::<_, Empty>(answering(reader, Writer::new([])));
        let driver = karmaio::runtime::spawn_local(connection.run());
        let request = Request::builder().header("host", "test").body(Empty::new()).unwrap();
        let pending = sender.start_request(request).await.unwrap();
        let frames = Cell::new(0);
        let body = pending.response().await.unwrap().into_body();
        let body = body
            .inspect_frame(|_| frames.set(frames.get() + 1))
            .collect(100_000)
            .await;
        assert!(is_content(body.unwrap().as_ref()));
        assert_eq!(frames.get(), 1);
        drop(sender);
        driver.await.unwrap().unwrap();
    });
}
