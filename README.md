# comms

A Rust library for IPC using named pipes/sockets with pub/sub, presence events, and typed message framing.

## Quick Examples

### Broker (Server)
```rust
use comms::pubsub::PubSubBroker;

#[tokio::main]
async fn main() {
    let broker = PubSubBroker::<serde_json::Value>::bind("my-endpoint", 32)
        .await.unwrap();
    broker.run().await;
}
```

### Publisher
```rust
use comms::pubsub::Publisher;
use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ChatMsg { user: String, text: String };

#[tokio::main]
async fn main() {
    let mut pub_ = Publisher::<ChatMsg>::connect("my-endpoint").await.unwrap();
    pub_.publish("general", ChatMsg { user: "alice".into(), text: "hello".into() }).await.unwrap();
}
```

### Subscriber (pull)
```rust
use comms::pubsub::Subscriber;

#[tokio::main]
async fn main() {
    let sub = Subscriber::<serde_json::Value>::subscribe("my-endpoint", "general").await.unwrap();
    if let Some(ev) = sub.next_event().await.unwrap() {
        // process event
    }
}
```

### Subscriber (stream)
```rust
use comms::pubsub::Subscriber;
use futures::StreamExt;

#[tokio::main]
async fn main() {
    let sub = Subscriber::<serde_json::Value>::subscribe("my-endpoint", "general").await.unwrap();
    let stream = sub.into_stream();
    let ev = stream.next().await.unwrap().unwrap();
}
```

### Presence
```rust
use comms::pubsub::Subscriber;

#[tokio::main]
async fn main() {
    let sub = Subscriber::<TestEvent>::subscribe_presence("my-endpoint").await.unwrap();
    let ev = sub.next_event().await.unwrap();
    // ev: PubSubEvent::Presence(PresenceEvent::Connected { client_id })
}
```