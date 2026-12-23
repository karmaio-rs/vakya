//! How large the receives of a connection are, and in how many pieces a body
//! reaches the application.
#![cfg(all(feature = "http1", feature = "server"))]
mod support;

use karmaio::{
    buf::{BufResult, IoBufMut},
    io::AsyncRead,
};
use std::{cell::RefCell, rc::Rc};
use support::transport::{ReadStep, Reader, Writer};
use vakya::{
    Request, Response,
    body::{Body, Empty, Incoming},
    connection::ConnectionOutcome,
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
                Ok::<_, vakya::error::Error>(Response::new(Empty::new()))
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
