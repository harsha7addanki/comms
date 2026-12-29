# IPC Guide

The [`ipc`](crate::ipc) module provides named-pipe server and client endpoints built on top of [`TypedSocket`](crate::socket::TypedSocket). It is ideal for request/response-style communication between two processes.

## Server (`CommServer`)

`CommServer<Tx, Rx>` listens on a named endpoint. `Tx` is the type of messages it sends and `Rx` is the type it receives on each accepted connection.

```rust
use comms::ipc::CommServer;
use comms::ipc_messages;

ipc_messages! {
    enum Request { Add(i32, i32), Quit }
    enum Response { Sum(i32), Bye }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = CommServer::<Response, Request>::bind("my-endpoint").await?;
    let mut conn = server.accept().await?;

    while let Some(req) = conn.recv().await? {
        match req {
            Request::Add(a, b) => conn.send(&Response::Sum(a + b)).await?,
            Request::Quit => {
                conn.send(&Response::Bye).await?;
                break;
            }
        }
    }

    Ok(())
}
```

- `bind(name)` creates the listening socket. On platforms that support namespaced sockets the endpoint lives in the socket namespace; otherwise a file is created in the OS temp directory and removed when the server is dropped.
- `accept()` awaits the next incoming connection and returns a [`TypedSocket`](crate::socket::TypedSocket).
- Dropping the server cleans up any temp socket file it created.

## Client (`CommClient`)

`CommClient` connects to a server endpoint:

```rust
use comms::ipc::CommClient;
use comms::ipc_messages;

ipc_messages! {
    enum Request { Add(i32, i32), Quit }
    enum Response { Sum(i32), Bye }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut conn = CommClient::connect::<Request, Response>("my-endpoint").await?;

    conn.send(&Request::Add(20, 22)).await?;
    assert_eq!(conn.recv().await?, Some(Response::Sum(42)));

    conn.send(&Request::Quit).await?;
    assert_eq!(conn.recv().await?, Some(Response::Bye));

    Ok(())
}
```

- `connect::<Tx, Rx>(name)` dials the endpoint and returns a typed socket.
- `send(&msg)` serializes `msg` and sends it.
- `recv()` returns `Ok(None)` when the connection is closed cleanly.

## Message types

Both sides must agree on the `Tx`/`Rx` types. The [`ipc_messages!`](crate::ipc_messages) macro derives the traits needed for serialization (`serde::Serialize`/`DeserializeOwned`) plus `Debug`, `Clone`, and `PartialEq` for convenience.
