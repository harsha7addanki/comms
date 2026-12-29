//! Named-pipe server and client endpoints for request/response-style IPC.
//!
//! [`crate::ipc::CommServer`] listens on a named socket and accepts incoming
//! connections, while [`crate::ipc::CommClient`] connects to a server
//! endpoint. Both operate on [`TypedSocket`](crate::socket::TypedSocket)
//! connections, so messages are typed and length-delimited.

use std::{io, marker::PhantomData, path::PathBuf};

use interprocess::local_socket::{
    GenericFilePath, GenericNamespaced, ListenerOptions, Name,
    tokio::{Listener, Stream, prelude::*},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{CommError, socket::TypedSocket};

fn resolve_name(name: &str) -> Result<(Name<'_>, Option<PathBuf>), CommError> {
    if GenericNamespaced::is_supported() {
        let socket_name = format!("{name}.sock")
            .to_ns_name::<GenericNamespaced>()
            .map_err(CommError::Io)?;
        Ok((socket_name, None))
    } else {
        let path = std::env::temp_dir().join(format!("{name}.sock"));
        let socket_name = path
            .clone()
            .to_fs_name::<GenericFilePath>()
            .map_err(CommError::Io)?;
        Ok((socket_name, Some(path)))
    }
}

/// A named-socket server that accepts incoming typed connections.
///
/// `Tx` is the type of messages the server sends and `Rx` is the type of
/// messages it receives on each accepted connection. On platforms that support
/// namespaced sockets the endpoint lives in the socket namespace; otherwise a
/// file is created in the OS temp directory and removed when the server is
/// dropped.
pub struct CommServer<Tx, Rx> {
    listener: Listener,
    cleanup_path: Option<PathBuf>,
    _phantom: PhantomData<fn(Tx) -> Rx>,
}

impl<Tx, Rx> CommServer<Tx, Rx>
where
    Tx: Serialize,
    Rx: DeserializeOwned,
{
    /// Binds to the named endpoint `name` and returns a listening server.
    ///
    /// If a socket with the same name already exists but nothing is listening
    /// on it (a stale file-backed socket), it is removed and the bind is
    /// retried once.
    pub async fn bind(name: &str) -> Result<Self, CommError> {
        let (socket_name, cleanup_path) = resolve_name(name)?;

        let listener = match ListenerOptions::new().name(socket_name).create_tokio() {
            Ok(l) => l,
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                if let Some(ref path) = cleanup_path {
                    let probe_name = path
                        .clone()
                        .to_fs_name::<GenericFilePath>()
                        .map_err(CommError::Io)?;

                    if Stream::connect(probe_name).await.is_err() {
                        let _ = std::fs::remove_file(path);
                        let retry_name = path
                            .clone()
                            .to_fs_name::<GenericFilePath>()
                            .map_err(CommError::Io)?;
                        ListenerOptions::new().name(retry_name).create_tokio()?
                    } else {
                        return Err(CommError::Io(e));
                    }
                } else {
                    return Err(CommError::Io(e));
                }
            }
            Err(e) => return Err(CommError::Io(e)),
        };

        Ok(Self {
            listener,
            cleanup_path,
            _phantom: PhantomData,
        })
    }

    /// Accepts the next incoming connection, returning a typed socket for it.
    pub async fn accept(&self) -> Result<TypedSocket<Tx, Rx, Stream>, CommError> {
        let stream = self.listener.accept().await?;
        Ok(TypedSocket::new(stream))
    }
}

impl<Tx, Rx> Drop for CommServer<Tx, Rx> {
    fn drop(&mut self) {
        if let Some(ref path) = self.cleanup_path {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// A client for connecting to a [`CommServer`] endpoint.
pub struct CommClient;

impl CommClient {
    /// Connects to the named endpoint `name` and returns a typed socket.
    ///
    /// `Tx` is the type of messages the client sends and `Rx` is the type of
    /// messages it receives.
    pub async fn connect<Tx, Rx>(name: &str) -> Result<TypedSocket<Tx, Rx, Stream>, CommError>
    where
        Tx: Serialize,
        Rx: DeserializeOwned,
    {
        let (socket_name, _) = resolve_name(name)?;
        let stream = Stream::connect(socket_name).await?;
        Ok(TypedSocket::new(stream))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc_messages;

    ipc_messages! {
        enum Req {
            Add(i32, i32),
            Quit,
        }

        enum Res {
            Sum(i32),
            Bye,
        }
    }

    #[tokio::test]
    async fn real_ipc_server_and_client() {
        let endpoint = format!("comms-test-{}", std::process::id());
        let server = CommServer::<Res, Req>::bind(&endpoint).await.unwrap();

        let server_task = tokio::spawn(async move {
            let mut conn = server.accept().await.unwrap();
            while let Some(req) = conn.recv().await.unwrap() {
                match req {
                    Req::Add(a, b) => conn.send(&Res::Sum(a + b)).await.unwrap(),
                    Req::Quit => {
                        conn.send(&Res::Bye).await.unwrap();
                        break;
                    }
                }
            }
        });

        let mut client = CommClient::connect::<Req, Res>(&endpoint).await.unwrap();
        client.send(&Req::Add(20, 22)).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), Some(Res::Sum(42)));

        client.send(&Req::Quit).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), Some(Res::Bye));

        server_task.await.unwrap();
    }
}
