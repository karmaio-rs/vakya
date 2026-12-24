//! The client's side of a connection: take a request, send it, wait until both
//! messages are complete, and again. See [`driver`](super::driver) for what runs
//! it.
//!
//! The response arrives whenever the peer sends it, so it is not a step. It is
//! looked after while a step has to wait, like what the application wants to
//! become of its request.
mod connection;

use self::connection::{Connection, Receipt};
use super::{
    driver::{Driver, Role, Stopped},
    transfer::{Filled, Outbound, Target, read, write},
};
use crate::{
    body::Body,
    client::{admission::Receiver, conn::http1::config::Config},
    connection::{ConnectionControl, ConnectionOutcome},
    error::Error,
};
use karmaio::{
    io::{AsyncRead, AsyncWrite, IntoOwnedSplit},
    runtime::CancellationToken,
};
use std::{convert::Infallible, io, pin::pin};

pub(crate) async fn run<I, B>(
    io: I,
    requests: Receiver<B>,
    config: Config,
    control: ConnectionControl,
) -> Result<ConnectionOutcome<I::ReadHalf, I::WriteHalf>, Error>
where
    I: IntoOwnedSplit,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let _driving = control.start();
    let (result, last) = control.instrument(serve(io, requests, &config, &control)).await;
    control.settled(&result);
    let Some((completion, outcome)) = last else {
        return result;
    };
    // The receipt of the last exchange waits for the end of its connection.
    match result {
        Ok(result) => {
            completion.finish(Ok(outcome));
            Ok(result)
        }
        Err(error) => {
            let (own, theirs) = error.split();
            completion.finish(Err(theirs));
            Err(own)
        }
    }
}

type Ended<R, W> = Result<ConnectionOutcome<R, W>, Error>;

async fn serve<I, B>(
    io: I,
    requests: Receiver<B>,
    config: &Config,
    control: &ConnectionControl,
) -> (Ended<I::ReadHalf, I::WriteHalf>, Option<Receipt>)
where
    I: IntoOwnedSplit,
    B: Body,
    B::Error: std::error::Error + 'static,
{
    let (reader, writer) = io.into_split();
    let mut driver = Driver {
        connection: Connection::new(reader, writer, requests, config, control),
        reading: pin!(None),
        writing: pin!(None),
        read,
        write,
        turns: 0,
    };
    // Outlives its exchange if a payload is still being written.
    let mut uploading = None;
    let Err(stop) = driver.exchanges(&mut uploading).await;
    let result = driver.end(stop).await;
    let mut connection = driver.connection;
    if let Some(body) = &mut uploading {
        connection.link().reclaim(body);
    }
    // The body goes before the extensions of its request.
    drop(uploading);
    connection.into_outcome(result)
}

impl<R, W, B, FR, FW, SR, SW> Driver<'_, Connection<'_, R, W, B>, FR, FW, SR, SW>
where
    R: AsyncRead + 'static,
    W: AsyncWrite + 'static,
    B: Body,
    B::Error: std::error::Error + 'static,
    FR: Future<Output = (R, Filled)>,
    FW: Future<Output = (W, io::Result<usize>, Outbound<B::Data>)>,
    SR: Fn(R, Target, CancellationToken) -> FR,
    SW: Fn(W, Outbound<B::Data>, CancellationToken) -> FW,
{
    /// Sends one request after the other until the connection stops.
    async fn exchanges(&mut self, uploading: &mut Option<B>) -> Result<Infallible, Stopped> {
        loop {
            self.until(Connection::admit).await?;
            self.turns += 1;
            if self.until(|connection, _| connection.starts_upload()).await? {
                let body = uploading.insert(self.connection.take_body());
                self.send_body(body).await?;
                self.connection.keep_body(uploading.take());
            }
            self.until(|connection, _| connection.conclude()).await?;
        }
    }
}
