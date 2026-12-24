//! The server's side of a connection: a request, the service call, the response,
//! and again. See [`driver`](super::driver) for what runs it.
mod connection;

use self::connection::Connection;
use super::{
    driver::{Driver, Role, Stopped},
    transfer::{Filled, Outbound, Target, read, write},
};
use crate::{
    body::{Body, Incoming},
    connection::{ConnectionControl, ConnectionOutcome},
    error::Error,
    server::{HttpService, conn::http1::config::Config},
};
use http::Request;
use karmaio::{
    buf::IoBuf,
    io::{AsyncRead, AsyncWrite, IntoOwnedSplit},
    runtime::CancellationToken,
};
use std::{convert::Infallible, io, pin::pin};

pub(crate) async fn run<I, S, B>(
    io: I,
    service: S,
    config: Config,
    control: ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let _driving = control.start();
    let result = control.instrument(serve(io, &service, &config, &control)).await;
    control.settled(&result);
    result
}

async fn serve<I, S, B>(
    io: I,
    service: &S,
    config: &Config,
    control: &ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    S: HttpService<ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + 'static>>,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let (reader, writer) = io.into_split();
    let mut driver = Driver {
        connection: Connection::new(reader, writer, config, control),
        reading: pin!(None),
        writing: pin!(None),
        read,
        write,
        turns: 0,
    };
    // Outlives its exchange if a payload is still being written.
    let mut responding = None;
    let Err(stop) = driver.exchanges(service, &mut responding).await;
    let result = driver.end(stop).await;
    let mut connection = driver.connection;
    if let Some(body) = &mut responding {
        connection.link().reclaim(body);
    }
    Ok(connection.into_outcome(result?))
}

impl<R, W, D, FR, FW, SR, SW> Driver<'_, Connection<'_, R, W, D>, FR, FW, SR, SW>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    D: IoBuf,
    FR: Future<Output = (R, Filled)>,
    FW: Future<Output = (W, io::Result<usize>, Outbound<D>)>,
    SR: Fn(R, Target, CancellationToken) -> FR,
    SW: Fn(W, Outbound<D>, CancellationToken) -> FW,
{
    /// Serves one request after the other until the connection stops.
    async fn exchanges<S, B>(&mut self, service: &S, responding: &mut Option<B>) -> Result<Infallible, Stopped>
    where
        S: HttpService<ResBody = B>,
        S::Error: Into<Box<dyn std::error::Error + 'static>>,
        B: Body<Data = D>,
        B::Error: std::error::Error + 'static,
    {
        loop {
            let mut request = Request::new(Incoming::empty());
            let context = self.until(|connection, _| connection.accept(&mut request)).await?;
            self.turns += 1;

            // Application futures are pinned where they are made. They can be large,
            // and are dropped as soon as they are done.
            let response = {
                let call = HttpService::call(service, request, context);
                let mut call = pin!(self.connection.span().instrument(call));
                self.until(|_, cx| call.as_mut().poll(cx).map(Ok)).await?
            };
            if let Some(body) = self.connection.answer(response)? {
                self.send_body(responding.insert(body)).await?;
                *responding = None;
            }
            self.until(|connection, _| connection.conclude()).await?;
        }
    }
}
