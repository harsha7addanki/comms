# Getting Started

`comms` is a Rust library for inter-process communication (IPC) over named pipes/sockets. It provides:

- **Typed message framing** over any async stream (`TypedSocket`)
- **Named-pipe server/client** endpoints (`CommServer`, `CommClient`)
- **Publish/subscribe** with presence events (`PubSubBroker`, `Publisher`, `Subscriber`)

Messages are serialized and length-delimited, so multiple messages can be sent back-to-back over a single stream and parsed cleanly on the other end.

## Add to your project

```toml
[dependencies]
comms = { path = "../comms" }  # or a crates.io version once published
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
```

## Define your messages

Use the [`ipc_messages!`](crate::ipc_messages) macro to declare message enums that derive `Debug`, `Clone`, `PartialEq`, `Serialize`, and `Deserialize`:

```rust
use comms::ipc_messages;

ipc_messages! {
    enum Request {
        Add(i32, i32),
        Quit,
    }

    enum Response {
        Sum(i32),
        Bye,
    }
}
```

Or use the `#[ipc_message]` proc-macro attribute on individual items:

```rust
use comms::ipc_message;

#[ipc_message]
enum Request {
    Add(i32, i32),
    Quit,
}
```
