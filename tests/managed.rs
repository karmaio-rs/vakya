#![cfg(all(target_os = "linux", feature = "client", feature = "server"))]
use karmaio::{
    RuntimeBuilder,
    net::tcp::{TcpListener, TcpStream},
    runtime::spawn_local,
};
use std::io::{Read, Write};
use vakya::{
    Request, Response,
    body::{Body, Empty, Full, Incoming},
    client::conn::http1::Builder,
    connection::ConnectionOutcome,
    server::conn::http1::Builder as Server,
    service::service_fn,
};

#[test]
fn retained_response_views_survive_reuse_closure_and_runtime_teardown() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let peer = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        for payload in [b"first", b"later"] {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                socket.read_exact(&mut byte).unwrap();
                head.push(byte[0]);
            }
            let response = [b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\n".as_slice(), payload].concat();
            socket.write_all(&response).unwrap();
        }
    });
    let retained = {
        let mut runtime = RuntimeBuilder::new()
            .buffer_pool_size(1)
            .buffer_pool_buffer_len(4096)
            .build()
            .unwrap();
        runtime.block_on(async {
            let stream = TcpStream::connect(address).await.unwrap();
            let (sender, connection) = Builder::new().managed_receive(true).handshake::<_, Empty>(stream);
            let control = connection.control();
            let driver = spawn_local(connection.run());
            let mut retained = Vec::new();
            for expected in [b"first", b"later"] {
                let request = Request::builder()
                    .uri("/")
                    .header("host", "test")
                    .body(Empty::new())
                    .unwrap();
                let mut response = sender.send_request(request).await.unwrap();
                let mut received = Vec::new();
                while let Some(frame) = response.body_mut().next_frame().await.unwrap() {
                    let data = frame.into_data().unwrap();
                    received.extend_from_slice(data.as_ref());
                    let clone = data.clone();
                    retained.push(clone);
                    drop(data);
                }
                assert_eq!(received, expected);
            }
            control.graceful_shutdown();
            drop(sender);
            assert!(matches!(driver.await.unwrap().unwrap(), ConnectionOutcome::Closed));
            retained
        })
    };
    peer.join().unwrap();
    let bytes: Vec<u8> = retained.iter().flat_map(|data| data.as_ref().iter().copied()).collect();
    assert_eq!(bytes, b"firstlater");
}

#[test]
fn a_server_with_managed_receives_answers_more_connections_than_the_pool_has_buffers() {
    const CONNECTIONS: usize = 32;
    let mut runtime = RuntimeBuilder::new().buffer_pool_size(1).build().unwrap();
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peers = std::thread::spawn(move || {
            let mut peers: Vec<_> = (0..CONNECTIONS)
                .map(|_| std::net::TcpStream::connect(address).unwrap())
                .collect();
            for peer in &peers {
                peer.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
            }
            // The connections wait for each round together and are reused.
            for _ in 0..3 {
                for peer in &mut peers {
                    peer.write_all(b"GET / HTTP/1.1\r\nhost: test\r\n\r\n").unwrap();
                }
                for peer in &mut peers {
                    let mut response = Vec::new();
                    while !response.ends_with(b"\r\n\r\nhello") {
                        let mut byte = [0];
                        peer.read_exact(&mut byte).unwrap();
                        response.push(byte[0]);
                    }
                    assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
                }
            }
        });
        let mut connections = Vec::new();
        for _ in 0..CONNECTIONS {
            let (stream, _) = listener.accept().await.unwrap();
            connections.push(spawn_local(async move {
                let service = service_fn(async |_: Request<Incoming>| {
                    Ok::<_, std::convert::Infallible>(Response::new(Full::new(bytes::Bytes::from_static(b"hello"))))
                });
                Server::new()
                    .managed_receive(true)
                    .serve_connection(stream, service)
                    .run()
                    .await
            }));
        }
        for connection in connections {
            connection.await.unwrap().unwrap();
        }
        peers.join().unwrap();
    });
}
