# TypedSocket Guide

The [`socket`](crate::socket) module provides [`TypedSocket`], a typed, length-delimited framing layer over any async read/write stream. Messages are serialized with MessagePack and prefixed with a length, so back-to-back messages are parsed cleanly.

## Create a socket

Wrap any `AsyncRead + AsyncWrite + Unpin` stream (e.g. a tokio duplex stream, TCP stream, or local socket):

```rust
use comms::socket::TypedSocket;
use comms::ipc_messages;

ipc_messages! {
    enum Command { Ping, Echo(String) }
    enum Reply { Pong, Echoed(String) }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (client_io, server_io) = tokio::io::duplex(1024);

    let mut client = TypedSocket::<Command, Reply, _>::new(client_io);
    let mut server = TypedSocket::<Reply, Command, _>::new(server_io);

    client.send(&Command::Ping).await?;
    assert_eq!(server.recv().await?, Some(Command::Ping));

    server.send(&Reply::Pong).await?;
    assert_eq!(client.recv().await?, Some(Reply::Pong));

    Ok(())
}
```

- `new(stream)` wraps the stream in length-delimited framing.
- `send(&msg)` serializes `msg` with MessagePack and sends it.
- `recv()` returns `Ok(None)` when the stream closes cleanly.

## Split into sender and receiver

For independent ownership, split the socket into a [`TypedSender`](crate::socket::TypedSender) and [`TypedReceiver`](crate::socket::TypedReceiver):

```rust
let (mut sender, mut receiver) = socket.split();

sender.send(&Command::Ping).await?;
assert_eq!(receiver.recv().await?, Some(Command::Ping));
```

Each half owns one direction of the underlying stream, so they can be moved into separate tasks.

## Underlying transport

`TypedSocket` is transport-agnostic: it works over any async read/write stream. The [`ipc`](crate::ipc) and [`pubsub`](crate::pubsub) modules build on top of it for named-pipe communication.
