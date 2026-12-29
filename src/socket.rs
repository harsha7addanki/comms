//! Typed, length-delimited message framing over async streams.
//!
//! [`crate::socket::TypedSocket`] wraps a bidirectional async stream and
//! sends/receives MessagePack-serialized messages, each prefixed with a length
//! so that back-to-back messages are parsed cleanly. A socket can be split
//! into a [`crate::socket::TypedSender`] and
//! [`crate::socket::TypedReceiver`] for independent ownership.

use std::marker::PhantomData;

use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf};
use tokio_util::codec::{Framed, FramedRead, FramedWrite, LengthDelimitedCodec};
use futures::{SinkExt, StreamExt};

use crate::CommError;

/// A typed, length-delimited socket for sending and receiving messages over an
/// async stream.
///
/// Messages of type `Tx` are serialized with MessagePack and framed with a
/// length prefix before being written; incoming frames are deserialized into
/// messages of type `Rx`. `S` is the underlying async read/write stream.
///
/// Use [`split`](Self::split) to divide ownership into a sender and receiver.
pub struct TypedSocket<Tx, Rx, S> {
    framed: Framed<S, LengthDelimitedCodec>,
    _phantom: PhantomData<fn(Tx) -> Rx>,
}

impl<Tx, Rx, S> TypedSocket<Tx, Rx, S>
where
    S: AsyncRead + AsyncWrite + Unpin,
    Tx: Serialize,
    Rx: DeserializeOwned,
{
    /// Wraps `stream` in a new [`TypedSocket`] using length-delimited framing.
    pub fn new(stream: S) -> Self {
        Self {
            framed: Framed::new(stream, LengthDelimitedCodec::new()),
            _phantom: PhantomData,
        }
    }

    /// Serializes `msg` with MessagePack and sends it over the socket.
    pub async fn send(&mut self, msg: &Tx) -> Result<(), CommError> {
        let raw = rmp_serde::encode::to_vec(msg)?;
        self.framed.send(Bytes::from(raw)).await?;
        Ok(())
    }

    /// Receives the next message, deserializing it into `Rx`.
    ///
    /// Returns `Ok(None)` when the stream is closed cleanly with no more data.
    pub async fn recv(&mut self) -> Result<Option<Rx>, CommError> {
        match self.framed.next().await {
            Some(Ok(bytes)) => {
                let msg = rmp_serde::decode::from_slice(&bytes)?;
                Ok(Some(msg))
            }
            Some(Err(e)) => Err(CommError::Io(e)),
            None => Ok(None),
        }
    }

    /// Splits the socket into an independent [`TypedSender`] and
    /// [`TypedReceiver`], each owning one half of the underlying stream.
    pub fn split(self) -> (TypedSender<Tx, WriteHalf<S>>, TypedReceiver<Rx, ReadHalf<S>>) {
        let codec = self.framed.codec().clone();
        let io = self.framed.into_inner();
        let (read_half, write_half) = tokio::io::split(io);

        (
            TypedSender {
                writer: FramedWrite::new(write_half, codec.clone()),
                _phantom: PhantomData,
            },
            TypedReceiver {
                reader: FramedRead::new(read_half, codec),
                _phantom: PhantomData,
            },
        )
    }
}

/// The sending half of a [`TypedSocket`].
pub struct TypedSender<Tx, W> {
    writer: FramedWrite<W, LengthDelimitedCodec>,
    _phantom: PhantomData<fn(Tx)>,
}

impl<Tx, W> TypedSender<Tx, W>
where
    W: AsyncWrite + Unpin,
    Tx: Serialize,
{
    /// Serializes `msg` with MessagePack and sends it over the socket.
    pub async fn send(&mut self, msg: &Tx) -> Result<(), CommError> {
        let raw = rmp_serde::encode::to_vec(msg)?;
        self.writer.send(Bytes::from(raw)).await?;
        Ok(())
    }
}

/// The receiving half of a [`TypedSocket`].
pub struct TypedReceiver<Rx, R> {
    reader: FramedRead<R, LengthDelimitedCodec>,
    _phantom: PhantomData<fn() -> Rx>,
}

impl<Rx, R> TypedReceiver<Rx, R>
where
    R: AsyncRead + Unpin,
    Rx: DeserializeOwned,
{
    /// Receives the next message, deserializing it into `Rx`.
    ///
    /// Returns `Ok(None)` when the stream is closed cleanly with no more data.
    pub async fn recv(&mut self) -> Result<Option<Rx>, CommError> {
        match self.reader.next().await {
            Some(Ok(bytes)) => Ok(Some(rmp_serde::decode::from_slice(&bytes)?)),
            Some(Err(e)) => Err(CommError::Io(e)),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc_message;

    
    #[ipc_message]
    enum Command {
        Ping,
        Echo(String),
    }

    #[ipc_message]
    enum Reply {
        Pong,
        Echoed(String),
    }
    

    #[tokio::test]
    async fn roundtrip_framed_messages() {
        let (client_io, server_io) = tokio::io::duplex(1024);

        let mut client = TypedSocket::<Command, Reply, _>::new(client_io);
        let mut server = TypedSocket::<Reply, Command, _>::new(server_io);

        // Fire two messages back-to-back to ensure length framing separates them cleanly
        client.send(&Command::Ping).await.unwrap();
        client.send(&Command::Echo("hello ipc".into())).await.unwrap();

        assert_eq!(server.recv().await.unwrap(), Some(Command::Ping));
        assert_eq!(
            server.recv().await.unwrap(),
            Some(Command::Echo("hello ipc".into()))
        );

        server.send(&Reply::Pong).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), Some(Reply::Pong));
    }
}
