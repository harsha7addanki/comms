# Pub/Sub Guide

The [`pubsub`](crate::pubsub) module provides a publish/subscribe broker with presence events, built on the IPC transport. One broker process accepts many clients; publishers send messages to topics and subscribers receive them.

## Message type

Define your message type with the [`ipc_messages!`](crate::ipc_messages) macro.

```rust
use comms::ipc_messages;

ipc_messages! {
    enum ChatEvent {
        Message { user: String, text: String },
        Ping(u32),
    }
}

// ChatEvent implements PubSubMessage automatically.
```

Alternatively, use the `#[ipc_message]` proc-macro attribute on individual items. Either way, you don't need to implement `PubSubMessage` by hand.

## Running the broker

Start a broker in the background so publishers and subscribers can connect to it:

```rust
use comms::ipc_messages;
use comms::pubsub::PubSubBroker;

ipc_messages! {
    enum ChatEvent {
        Message { user: String, text: String },
        Ping(u32),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = PubSubBroker::<ChatEvent>::bind("chat-example", 32).await?;
    tokio::spawn(async move {
        broker.run().await;
    });

    // The broker is now accepting connections. Publishers and subscribers can
    // connect to "chat-example" from this process or another one.
    Ok(())
}
```

`bind(endpoint, capacity)` creates the broker, and `run()` accepts connections forever — each client is handled in its own spawned task. Cancel the enclosing task to shut the broker down.

## Broker (`PubSubBroker`)

The broker accepts client connections on a named endpoint and runs until cancelled:

```rust
use comms::pubsub::PubSubBroker;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = PubSubBroker::<ChatEvent>::bind("chat-endpoint", 32).await?;
    broker.run().await; // runs forever; cancel the task to shut down
    Ok(())
}
```

- `bind(endpoint, capacity)` creates the broker with the given channel capacity per topic and for presence.
- `run()` accepts connections forever, handling each client in a spawned task.

## Publisher

A publisher connects to the broker and sends messages to topics:

```rust
use comms::pubsub::Publisher;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut pub_ = Publisher::<ChatEvent>::connect("chat-endpoint").await?;
    pub_.publish(
        "general",
        ChatEvent::Message { user: "alice".into(), text: "hello".into() },
    ).await?;
    Ok(())
}
```

- `connect(endpoint)` connects as an anonymous client (no presence events emitted).
- `connect_as(endpoint, client_id)` identifies the client, emitting a `Connected` presence event.
- `publish(topic, message)` delivers the message to all subscribers of `topic`.

## Subscriber

A subscriber connects and receives events either pull-style or as a stream:

```rust
use comms::pubsub::Subscriber;
use futures::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut sub = Subscriber::<ChatEvent>::subscribe("chat-endpoint", "general").await?;

    // Pull-style
    if let Some(event) = sub.next_event().await? {
        println!("{event:?}");
    }

    // Stream-style
    let mut stream = sub.into_stream();
    while let Some(event) = stream.next().await {
        let event = event?;
        println!("{event:?}");
    }

    Ok(())
}
```

- `subscribe(endpoint, topic)` subscribes to a topic.
- `subscribe_presence(endpoint)` subscribes to presence events (`Connected`/`Disconnected`).
- `next_event()` returns the next event, or `Ok(None)` when the connection closes.
- `into_stream()` converts the subscriber into a [`futures::Stream`].

## Presence

Identified clients emit presence events that presence subscribers receive:

```rust
use comms::pubsub::{Subscriber, PresenceEvent};

let mut presence = Subscriber::<ChatEvent>::subscribe_presence("chat-endpoint").await?;
if let Some(event) = presence.next_event().await? {
    match event {
        comms::pubsub::PubSubEvent::Presence(PresenceEvent::Connected { client_id }) => {
            println!("{client_id} connected");
        }
        comms::pubsub::PubSubEvent::Presence(PresenceEvent::Disconnected { client_id }) => {
            println!("{client_id} disconnected");
        }
        _ => {}
    }
}
```

Anonymous publishers never emit presence events, and presence-only subscribers never receive regular topic messages.
