//! A driver that forgets to register for something it waits for hangs, but only
//! if nothing else happens to wake it. One that wakes itself for no reason works,
//! and keeps a processor busy. These tests poll a connection strictly when it was
//! woken, while its transport and service pause at random points.
#![cfg(all(feature = "http1", feature = "server"))]
mod support;

use bytes::Bytes;
use karmaio::{
    buf::{BufResult, IoBuf, IoBufMut, IoVectoredBuf},
    io::{AsyncRead, AsyncWrite},
};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    convert::Infallible,
    future::{Future, poll_fn},
    io,
    pin::pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};
use vakya::{
    Request, Response,
    body::{Body, BodyExt, Either, Frame, Full, Incoming},
    connection::ConnectionOutcome,
    server::{conn::http1::Builder, with_context},
};

/// Decides when anything happens. Everything that pauses waits here.
#[derive(Clone)]
struct World(Rc<Inner>);

struct Inner {
    random: Cell<u64>,
    paused: RefCell<Vec<(Rc<Cell<bool>>, Waker)>>,
}

impl World {
    fn new(seed: u64) -> Self {
        Self(Rc::new(Inner {
            random: Cell::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            paused: RefCell::default(),
        }))
    }

    fn below(&self, bound: usize) -> usize {
        let mut random = self.0.random.get();
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        self.0.random.set(random);
        (random % bound as u64) as usize
    }

    /// Completes at once or when the world gets to it.
    async fn pause(&self) {
        if self.below(3) == 0 {
            return;
        }
        let ready = Rc::new(Cell::new(false));
        poll_fn(|cx| {
            if ready.get() {
                return Poll::Ready(());
            }
            let mut paused = self.0.paused.borrow_mut();
            paused.retain(|(other, _)| !Rc::ptr_eq(other, &ready));
            paused.push((ready.clone(), cx.waker().clone()));
            Poll::Pending
        })
        .await;
    }

    /// Lets one paused operation go on. Returns whether there was one.
    fn advance(&self) -> bool {
        let count = self.0.paused.borrow().len();
        if count == 0 {
            return false;
        }
        let (ready, waker) = self.0.paused.borrow_mut().remove(self.below(count));
        ready.set(true);
        waker.wake();
        true
    }
}

struct Input {
    world: World,
    bytes: VecDeque<u8>,
}

impl AsyncRead for Input {
    async fn read<B: IoBufMut>(&mut self, mut buffer: B) -> BufResult<usize, B> {
        self.world.pause().await;
        let room = buffer
            .as_uninit()
            .len()
            .min(1 + self.world.below(80))
            .min(self.bytes.len());
        for (slot, byte) in buffer.as_uninit().iter_mut().zip(self.bytes.drain(..room)) {
            slot.write(byte);
        }
        // SAFETY: exactly this prefix has just been initialized.
        unsafe { buffer.set_len(room) };
        BufResult(Ok(room), buffer)
    }
}

struct Output {
    world: World,
    bytes: Rc<RefCell<Vec<u8>>>,
}

impl AsyncWrite for Output {
    async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
        self.world.pause().await;
        let count = buffer.as_init().len().min(1 + self.world.below(200));
        self.bytes.borrow_mut().extend_from_slice(&buffer.as_init()[..count]);
        BufResult(Ok(count), buffer)
    }

    async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
        self.world.pause().await;
        let all: Vec<u8> = buffers.iter_slice().flatten().copied().collect();
        let count = all.len().min(1 + self.world.below(4000));
        self.bytes.borrow_mut().extend_from_slice(&all[..count]);
        BufResult(Ok(count), buffers)
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.world.pause().await;
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.world.pause().await;
        Ok(())
    }
}

/// A body that pauses before each of its frames, and is lent large buffers.
struct Frames {
    world: World,
    left: usize,
    lent: Rc<Cell<isize>>,
}

impl Body for Frames {
    type Data = Vec<u8>;
    type Error = Infallible;

    async fn next_frame(&mut self) -> Result<Option<Frame<Vec<u8>>>, Infallible> {
        self.world.pause().await;
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        self.lent.set(self.lent.get() + 1);
        Ok(Some(Frame::data(vec![b'.'; [3, 3000][self.world.below(2)]])))
    }

    fn is_end_stream(&self) -> bool {
        self.left == 0
    }

    fn recycle(&mut self, data: Vec<u8>) {
        assert!(data.iter().all(|&byte| byte == b'.'));
        self.lent.set(self.lent.get() - 1);
    }
}

struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[test]
fn connections_only_need_the_wakeups_they_registered_for() {
    run(Client::Stays);
}

#[test]
fn clients_that_vanish_leave_no_connection_waiting() {
    run(Client::Vanishes);
}

#[derive(Clone, Copy, PartialEq)]
enum Client {
    Stays,
    /// Closes the connection anywhere, even inside a head.
    Vanishes,
}

fn run(client: Client) {
    const REQUESTS: usize = 6;
    karmaio::Runtime::new().unwrap().block_on(async {
        for seed in 1..=1500 {
            let world = World::new(seed);
            let lent = Rc::new(Cell::new(0));
            let wire: String = (0..REQUESTS)
                .map(|number| {
                    let body = "b".repeat(world.below(300));
                    let framed = match world.below(3) {
                        0 => "\r\n".to_owned(),
                        1 => format!("Content-Length: {}\r\n\r\n{body}", body.len()),
                        _ if body.is_empty() => "Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n".to_owned(),
                        _ => format!(
                            "Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\nX: y\r\n\r\n",
                            body.len()
                        ),
                    };
                    format!("POST /{number} HTTP/1.1\r\nHost: test\r\n{framed}")
                })
                .collect();
            let mut wire = wire.into_bytes();
            if client == Client::Vanishes {
                wire.truncate(world.below(wire.len()));
            }
            let served = Cell::new(0);
            let service = with_context(async |request: Request<Incoming>, mut context| {
                assert_eq!(request.uri().path(), format!("/{}", served.get()), "seed {seed}");
                served.set(served.get() + 1);
                let mut body = request.into_body();
                world.pause().await;
                if world.below(4) == 0 {
                    let hints = Response::builder().status(103).body(()).unwrap();
                    let sent = context.send_informational(hints).await;
                    assert!(sent.is_ok() || client == Client::Vanishes);
                }
                match world.below(4) {
                    0 => drop(body),
                    1 => {
                        let frame = body.next_frame().await;
                        assert!(frame.is_ok() || client == Client::Vanishes);
                    }
                    2 => {
                        let collected = body.collect(1000).await;
                        assert!(collected.is_ok() || client == Client::Vanishes);
                    }
                    // The response is produced while the request is still read.
                    _ => {
                        return Ok::<_, Infallible>(Response::new(Either::Left(Either::Left(body))));
                    }
                }
                world.pause().await;
                Ok(Response::new(if world.below(2) == 0 {
                    Either::Left(Either::Right(Full::new(Bytes::from_static(b"done"))))
                } else {
                    Either::Right(Frames {
                        world: world.clone(),
                        left: world.below(4),
                        lent: lent.clone(),
                    })
                }))
            });
            let output = Rc::new(RefCell::new(Vec::new()));
            let transport = (
                Input {
                    world: world.clone(),
                    bytes: wire.into(),
                },
                Output {
                    world: world.clone(),
                    bytes: output.clone(),
                },
            );
            let connection = Builder::new()
                .half_close(client == Client::Stays || world.below(2) == 0)
                .serve_connection(transport, service)
                .run();
            // All of this runs in a single poll of the runtime's task, so the
            // cooperative budget would run out and never be renewed.
            let mut connection = pin!(karmaio::runtime::coop::unconstrained(connection));
            let woken = Arc::new(Woken(AtomicBool::new(true)));
            let waker = Waker::from(woken.clone());
            let mut idle_polls = 0;
            let result = loop {
                if woken.0.swap(false, Ordering::Relaxed) {
                    // A connection that wakes itself without anything happening
                    // would keep a processor busy.
                    idle_polls += 1;
                    assert!(idle_polls < 50, "seed {seed}: the connection spins");
                    if let Poll::Ready(result) = connection.as_mut().poll(&mut Context::from_waker(&waker)) {
                        break result;
                    }
                } else {
                    idle_polls = 0;
                    assert!(world.advance(), "seed {seed}: nothing would ever wake the connection");
                }
            };
            if client == Client::Vanishes {
                // However it ended, it ended.
                continue;
            }
            assert!(matches!(result.unwrap(), ConnectionOutcome::Closed), "seed {seed}");
            assert_eq!(served.get(), REQUESTS, "seed {seed}");
            let output = String::from_utf8(output.take()).unwrap();
            assert_eq!(output.matches("HTTP/1.1 200 OK\r\n").count(), REQUESTS, "seed {seed}");
            assert_eq!(lent.get(), 0, "seed {seed}: a payload was not returned");
        }
    });
}

#[cfg(feature = "client")]
mod both_roles {
    use super::*;
    use karmaio::net::udp::UdpSocket;
    use std::time::Duration;

    /// Bytes on their way from one side to the other.
    #[derive(Default)]
    struct Wire {
        bytes: VecDeque<u8>,
        closed: bool,
        reader: Option<Waker>,
    }

    impl Wire {
        fn change(wire: &RefCell<Self>, change: impl FnOnce(&mut Self)) {
            let reader = {
                let mut wire = wire.borrow_mut();
                change(&mut wire);
                wire.reader.take()
            };
            if let Some(reader) = reader {
                reader.wake();
            }
        }
    }

    struct End {
        world: World,
        wire: Rc<RefCell<Wire>>,
        /// Nothing ever arrives here. Reading from it stands in for a wait in the
        /// kernel, so cancelling a read works as with a real transport.
        silence: UdpSocket,
    }

    /// Both ends of a connection that delivers at random times in random pieces.
    async fn connect(world: &World) -> [(End, End); 2] {
        let wires = [Rc::default(), Rc::default()];
        let end = async |wire: &Rc<RefCell<Wire>>| End {
            world: world.clone(),
            wire: wire.clone(),
            silence: UdpSocket::bind("127.0.0.1:0").await.unwrap(),
        };
        [
            (end(&wires[0]).await, end(&wires[1]).await),
            (end(&wires[1]).await, end(&wires[0]).await),
        ]
    }

    impl AsyncRead for End {
        async fn read<B: IoBufMut>(&mut self, mut buffer: B) -> BufResult<usize, B> {
            self.world.pause().await;
            let mut silent = pin!(self.silence.recv_from(vec![0; 1]));
            let cancelled = poll_fn(|cx| {
                let mut wire = self.wire.borrow_mut();
                if wire.closed || !wire.bytes.is_empty() {
                    return Poll::Ready(None);
                }
                wire.reader = Some(cx.waker().clone());
                silent.as_mut().poll(cx).map(|result| result.0.err())
            })
            .await;
            if let Some(error) = cancelled {
                return BufResult(Err(error), buffer);
            }
            let mut wire = self.wire.borrow_mut();
            let count = buffer
                .as_uninit()
                .len()
                .min(1 + self.world.below(400))
                .min(wire.bytes.len());
            for (slot, byte) in buffer.as_uninit().iter_mut().zip(wire.bytes.drain(..count)) {
                slot.write(byte);
            }
            // SAFETY: exactly this prefix has just been initialized.
            unsafe { buffer.set_len(count) };
            BufResult(Ok(count), buffer)
        }
    }

    impl AsyncWrite for End {
        async fn write<B: IoBuf>(&mut self, buffer: B) -> BufResult<usize, B> {
            self.world.pause().await;
            let count = buffer.as_init().len().min(1 + self.world.below(500));
            Wire::change(&self.wire, |wire| wire.bytes.extend(&buffer.as_init()[..count]));
            BufResult(Ok(count), buffer)
        }

        async fn write_vectored<V: IoVectoredBuf>(&mut self, buffers: V) -> BufResult<usize, V> {
            self.world.pause().await;
            let all: Vec<u8> = buffers.iter_slice().flatten().copied().collect();
            let count = all.len().min(1 + self.world.below(4000));
            Wire::change(&self.wire, |wire| wire.bytes.extend(&all[..count]));
            BufResult(Ok(count), buffers)
        }

        async fn flush(&mut self) -> io::Result<()> {
            self.world.pause().await;
            Ok(())
        }

        async fn shutdown(&mut self) -> io::Result<()> {
            self.world.pause().await;
            Wire::change(&self.wire, |wire| wire.closed = true);
            Ok(())
        }
    }

    impl Drop for End {
        fn drop(&mut self) {
            // A side that is gone neither sends nor receives.
            Wire::change(&self.wire, |wire| wire.closed = true);
        }
    }

    #[test]
    fn together_they_only_need_the_wakeups_they_registered_for() {
        use vakya::client::conn::http1::Builder as Client;

        karmaio::Runtime::new().unwrap().block_on(async {
            let echoed = Cell::new(0);
            for seed in 1..=1500 {
                let world = World::new(seed);
                let lent = Rc::new(Cell::new(0));
                let [near, far] = connect(&world).await;
                let service = with_context(async |request: Request<Incoming>, mut context| {
                    world.pause().await;
                    if world.below(4) == 0 {
                        let hints = Response::builder().status(103).body(()).unwrap();
                        let _ = context.send_informational(hints).await;
                    }
                    if world.below(3) == 0 {
                        drop(request);
                        return Ok::<_, Infallible>(Response::new(Either::Left(Full::new(Bytes::from_static(
                            b"done",
                        )))));
                    }
                    Ok(Response::new(Either::Right(request.into_body())))
                });
                let server = Builder::new().serve_connection(far, service).run();
                let (sender, client) = Client::new().handshake(near);
                let application = async {
                    // Without a sender, the client has nothing to wait for.
                    let sender = sender;
                    for _ in 0..4 {
                        let frames = world.below(4);
                        let mut request = Request::builder().method("POST").uri("/").header("host", "test");
                        if world.below(3) == 0 {
                            request = request.header("expect", "100-continue");
                        }
                        let body = Frames {
                            world: world.clone(),
                            left: frames,
                            lent: lent.clone(),
                        };
                        // The connection may have ended with the last exchange.
                        let Ok(pending) = sender.start_request(request.body(body).unwrap()).await else {
                            return;
                        };
                        let control = pending.control();
                        match world.below(8) {
                            0 => {
                                drop(pending);
                                continue;
                            }
                            // The server may wait for the rest, so nobody waits for it.
                            1 => {
                                control.abort();
                                karmaio::time::sleep(Duration::from_millis(1)).await;
                                drop(pending);
                                continue;
                            }
                            _ => {}
                        }
                        let Ok(response) = pending.response().await else {
                            return;
                        };
                        match world.below(6) {
                            0 => drop(response),
                            1 => {
                                control.abort();
                                drop(response);
                            }
                            _ => {
                                let body = response.into_body().collect(100_000).await;
                                echoed.set(echoed.get() + usize::from(body.is_ok_and(|body| !body.bytes().is_empty())));
                            }
                        }
                    }
                };
                // Whether either side fails depends on what the application did. All
                // of them have to come to an end.
                let everything = support::future::pair(support::future::pair(client.run(), server), application);
                let mut everything = pin!(karmaio::runtime::coop::unconstrained(everything));
                let woken = Arc::new(Woken(AtomicBool::new(true)));
                let waker = Waker::from(woken.clone());
                let mut waits = 0;
                let mut idle_polls = 0;
                loop {
                    if woken.0.swap(false, Ordering::Relaxed) {
                        idle_polls += 1;
                        assert!(idle_polls < 100, "seed {seed}: a connection spins");
                        if everything.as_mut().poll(&mut Context::from_waker(&waker)).is_ready() {
                            break;
                        }
                    } else if world.advance() {
                        idle_polls = 0;
                    } else {
                        // A cancelled read or a timer is up to the runtime.
                        idle_polls = 0;
                        waits += 1;
                        assert!(waits < 1500, "seed {seed}: nothing would ever wake the connections");
                        karmaio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
            assert!(echoed.get() > 800, "only {} bodies came back", echoed.get());
        });
    }
}
