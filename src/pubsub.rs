//! Publish/subscribe broker with presence events, built on the IPC transport.
//!
//! A [`crate::pubsub::PubSubBroker`] accepts client connections on a named
//! endpoint. Clients connect through
//! [`crate::pubsub::Publisher`] and [`crate::pubsub::Subscriber`]:
//!
//! - Publishers identify themselves (optionally with a client id) and publish
//!   messages to topics.
//! - Subscribers subscribe to topics (or to presence events) and receive
//!   [`crate::pubsub::PubSubEvent`]s either pull-style with
//!   [`crate::pubsub::Subscriber::next_event`] or as a
//!   [`futures::Stream`] with [`crate::pubsub::Subscriber::into_stream`].
//!
//! The broker tracks presence: identified clients emit `Connected` and
//! `Disconnected` presence events. Presence-only subscribers never receive
//! regular topic messages, and anonymous publishers never emit presence events.
//!
//! Message type `T` must implement [`crate::pubsub::PubSubMessage`] (a blanket
//! impl covers any `T: Debug + Clone + PartialEq + Serialize +
//! DeserializeOwned + Send + Sync + 'static`).

use interprocess::local_socket::tokio::Stream;
use serde::{Serialize, de::DeserializeOwned};
use dashmap::DashMap;
use std::{sync::Arc, fmt::Debug};
use tokio::sync::broadcast;
use thiserror::Error;

use crate::{CommError, ipc::{CommClient, CommServer}, ipc_messages, socket::TypedSocket};

/// Error type for pub/sub operations.
#[derive(Debug, Error)]
pub enum PubSubError {
    /// The underlying IPC transport failed.
    #[error("IPC transport error: {0}")]
    Transport(#[from] CommError),

    /// The broker rejected or failed to confirm a subscription to `topic`.
    #[error("Broker failed to confirm subscription to '{0}'")]
    SubscriptionFailed(String),
}

ipc_messages! {
    /// A presence event emitted by the broker when an identified client
    /// connects or disconnects.
    pub enum PresenceEvent {
        /// An identified client connected with `client_id`.
        Connected { client_id: String },
        /// An identified client disconnected with `client_id`.
        Disconnected { client_id: String },
    }

    /// An event delivered to subscribers.
    pub enum PubSubEvent<T> {
        /// A message published to `topic`.
        Message { topic: String, message: T },
        /// A presence event (`Connected` or `Disconnected`).
        Presence(PresenceEvent),
    }

    /// A request sent by a client to the broker.
    pub enum PubSubReq<T> {
        /// Identify this connection with `client_id`, enabling presence events.
        Identify(String),
        /// Subscribe to `topic` to receive messages published to it.
        Subscribe(String),
        /// Subscribe to presence events (`Connected`/`Disconnected`).
        SubscribePresence,
        /// Publish `message` to `topic`.
        Publish { topic: String, message: T },
    }

    /// A response sent by the broker to a client.
    pub enum PubSubRes<T> {
        /// The broker confirmed the client's identification.
        Identified,
        /// The broker confirmed subscription to `topic`.
        Subscribed(String),
        /// The broker confirmed subscription to presence events.
        PresenceSubscribed,
        /// An incoming event (a published message or a presence event).
        Event(PubSubEvent<T>),
    }
}

/// Marker trait for message types that can be published through the broker.
///
/// Any type that is `Debug + Clone + PartialEq + Serialize + DeserializeOwned
/// + Send + Sync + 'static` automatically implements this trait via a blanket
/// impl, so most message types need no manual implementation.
pub trait PubSubMessage:
    Debug + Clone + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static
{}

impl<T> PubSubMessage for T where
    T: Debug + Clone + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static
{}

/// A publish/subscribe broker accepting client connections on a named endpoint.
///
/// `T` is the message type published to topics. The broker runs until the
/// returned future is dropped or aborted; each client connection is handled in
/// its own spawned task.
pub struct PubSubBroker<T: PubSubMessage> {
    server: CommServer<PubSubRes<T>, PubSubReq<T>>,
    topics: Arc<DashMap<String, broadcast::Sender<T>>>,
    presence_tx: broadcast::Sender<PresenceEvent>,
    capacity: usize,
}

impl<T: PubSubMessage> PubSubBroker<T> {
    /// Binds to `endpoint` and returns a broker with the given channel
    /// `capacity` for each topic and presence broadcast channel.
    pub async fn bind(endpoint: &str, capacity: usize) -> Result<Self, Box<CommError>> {
        let server = CommServer::<PubSubRes<T>, PubSubReq<T>>::bind(endpoint).await?;
        let (presence_tx, _) = broadcast::channel(capacity);

        Ok(Self {
            server,
            topics: Arc::new(DashMap::new()),
            presence_tx,
            capacity,
        })
    }

    /// Accepts and serves client connections forever.
    ///
    /// Each connection is handled in a spawned task that processes
    /// [`PubSubReq`]s: identification, topic subscription, publishing, and
    /// presence subscription. This method does not return on its own; cancel
    /// the enclosing task to shut the broker down.
    pub async fn run(self) {
        while let Ok(mut conn) = self.server.accept().await {
            let topics = self.topics.clone();
            let presence_tx = self.presence_tx.clone();

            tokio::spawn(async move {
                let mut client_id: Option<String> = None;

                while let Ok(Some(req)) = conn.recv().await {
                    match req {
                        
                        PubSubReq::Identify(id) => {
                            client_id = Some(id.clone());
                            let _ = conn.send(&PubSubRes::Identified).await;
                            let _ = presence_tx.send(PresenceEvent::Connected { client_id: id });
                        }

                        PubSubReq::Publish { topic, message } => {
                            if let Some(tx) = topics.get(&topic) {
                                let _ = tx.send(message);
                            }
                        }

                        PubSubReq::Subscribe(topic) => {
                            let mut rx = topics
                                .entry(topic.clone())
                                .or_insert_with(|| broadcast::channel(self.capacity).0)
                                .subscribe();

                            let _ = conn.send(&PubSubRes::Subscribed(topic.clone())).await;

                            loop {
                                tokio::select! {
                                    res = rx.recv() => {
                                        match res {
                                            Ok(message) => {
                                                let frame = PubSubRes::Event(PubSubEvent::Message {
                                                    topic: topic.clone(),
                                                    message,
                                                });
                                                if conn.send(&frame).await.is_err() {
                                                    break;
                                                }
                                            }
                                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                            Err(_) => break,
                                        }
                                    }

                                    incoming = conn.recv() => {
                                        if matches!(incoming, Ok(None) | Err(_)) {
                                            break;
                                        }
                                    }
                                }
                            }

                            topics.remove_if(&topic, |_, tx| tx.receiver_count() == 0);
                            break;
                        }

                        PubSubReq::SubscribePresence => {
                            let mut rx = presence_tx.subscribe();
                            let _ = conn.send(&PubSubRes::PresenceSubscribed).await;

                            while let Ok(event) = rx.recv().await {
                                let frame = PubSubRes::Event(PubSubEvent::Presence(event));
                                if conn.send(&frame).await.is_err() {
                                    break;
                                }
                            }

                            break;
                        }
                    }
                }

                if let Some(id) = client_id {
                    let _ = presence_tx.send(PresenceEvent::Disconnected { client_id: id });
                }
            });
        }
    }
}

/// A client that publishes messages to topics on a broker endpoint.
pub struct Publisher<T: PubSubMessage> {
    socket: TypedSocket<PubSubReq<T>, PubSubRes<T>, Stream>,
}

impl<T: PubSubMessage> Publisher<T> {
    /// Connects to the broker at `endpoint` as an anonymous client.
    ///
    /// Anonymous publishers do not emit presence events. Use [`connect_as`](Self::connect_as)
    /// to identify the client and emit a `Connected` presence event.
    pub async fn connect(endpoint: &str) -> Result<Self, PubSubError> {
        let socket = CommClient::connect::<PubSubReq<T>, PubSubRes<T>>(endpoint).await?;
        Ok(Self { socket })
    }

    /// Connects to the broker at `endpoint` and identifies this client with
    /// `client_id`, emitting a `Connected` presence event.
    ///
    /// Returns [`PubSubError::SubscriptionFailed`] if the broker does not
    /// confirm identification.
    pub async fn connect_as(endpoint: &str, client_id: &str) -> Result<Self, PubSubError> {
        let mut pub_client = Self::connect(endpoint).await?;
        pub_client.socket.send(&PubSubReq::Identify(client_id.to_string())).await?;
        match pub_client.socket.recv().await? {
            Some(PubSubRes::Identified) => Ok(pub_client),
            _ => Err(PubSubError::SubscriptionFailed(client_id.to_string())),
        }
    }

    /// Publishes `message` to `topic`. All subscribers of `topic` receive it.
    pub async fn publish(&mut self, topic: &str, message: T) -> Result<(), PubSubError> {
        self.socket
            .send(&PubSubReq::Publish {
                topic: topic.to_string(),
                message,
            })
            .await?;
        Ok(())
    }
}

/// A client that subscribes to topics or presence events on a broker endpoint.
pub struct Subscriber<T: PubSubMessage> {
    socket: TypedSocket<PubSubReq<T>, PubSubRes<T>, Stream>,
}

impl<T: PubSubMessage> Subscriber<T> {
    /// Connects to the broker at `endpoint` and subscribes to `topic`.
    ///
    /// Returns [`PubSubError::SubscriptionFailed`] if the broker does not
    /// confirm the subscription.
    pub async fn subscribe(endpoint: &str, topic: &str) -> Result<Self, PubSubError> {
        let mut socket = CommClient::connect::<PubSubReq<T>, PubSubRes<T>>(endpoint).await?;
        socket.send(&PubSubReq::Subscribe(topic.to_string())).await?;

        match socket.recv().await? {
            Some(PubSubRes::Subscribed(_)) => Ok(Self { socket }),
            _ => Err(PubSubError::SubscriptionFailed(topic.to_string())),
        }
    }

    /// Connects to the broker at `endpoint` and subscribes to presence events
    /// (`Connected`/`Disconnected`).
    ///
    /// Returns [`PubSubError::SubscriptionFailed`] if the broker does not
    /// confirm the subscription.
    pub async fn subscribe_presence(endpoint: &str) -> Result<Self, PubSubError> {
        let mut socket = CommClient::connect::<PubSubReq<T>, PubSubRes<T>>(endpoint).await?;
        socket.send(&PubSubReq::SubscribePresence).await?;

        match socket.recv().await? {
            Some(PubSubRes::PresenceSubscribed) => Ok(Self { socket }),
            _ => Err(PubSubError::SubscriptionFailed("$presence".into())),
        }
    }

    /// Receives the next event, either a published message or a presence event.
    ///
    /// Returns `Ok(None)` when the connection to the broker is closed.
    pub async fn next_event(&mut self) -> Result<Option<PubSubEvent<T>>, PubSubError> {
        match self.socket.recv().await? {
            Some(PubSubRes::Event(ev)) => Ok(Some(ev)),
            _ => Ok(None),
        }
    }

    /// Converts this subscriber into a [`futures::Stream`] of
    /// `Result<PubSubEvent<T>, PubSubError>`.
    ///
    /// The stream ends when the connection to the broker is closed.
    pub fn into_stream(self) -> impl futures::Stream<Item = Result<PubSubEvent<T>, PubSubError>> {
        futures::stream::unfold(self, |mut sub| async move {
            match sub.next_event().await {
                Ok(Some(ev)) => Some((Ok(ev), sub)),
                Ok(None) => None,
                Err(err) => Some((Err(err), sub)),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use serde::{Deserialize, Serialize};
    use std::time::Duration;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum TestEvent {
        Ping(u32),
        Chat { user: String, text: String },
    }

    #[tokio::test]
    async fn pubsub_broker_and_stream_delivery() {
        let endpoint = format!("pubsub-test-{}", std::process::id());
        let broker = PubSubBroker::<TestEvent>::bind(&endpoint, 32).await.unwrap();

        let broker_task = tokio::spawn(async move {
            broker.run().await;
        });

        // 1. Connect two subscribers on "general" and one on "alerts"
        let mut sub_pull = Subscriber::<TestEvent>::subscribe(&endpoint, "general")
            .await
            .unwrap();
        let sub_stream = Subscriber::<TestEvent>::subscribe(&endpoint, "general")
            .await
            .unwrap();
        let mut sub_other = Subscriber::<TestEvent>::subscribe(&endpoint, "alerts")
            .await
            .unwrap();

        let mut publisher = Publisher::<TestEvent>::connect(&endpoint).await.unwrap();

        // 2. Publish messages to both topics
        let msg1 = TestEvent::Ping(1);
        let msg2 = TestEvent::Chat {
            user: "alice".into(),
            text: "hello world".into(),
        };
        let alert_msg = TestEvent::Ping(999);

        publisher.publish("general", msg1.clone()).await.unwrap();
        publisher.publish("general", msg2.clone()).await.unwrap();
        publisher.publish("alerts", alert_msg.clone()).await.unwrap();

        // 3. Verify pull-based subscriber receives only "general" messages in order
        assert_eq!(
            sub_pull.next_event().await.unwrap(),
            Some(PubSubEvent::Message {
                topic: "general".into(),
                message: msg1.clone(),
            })
        );
        assert_eq!(
            sub_pull.next_event().await.unwrap(),
            Some(PubSubEvent::Message {
                topic: "general".into(),
                message: msg2.clone(),
            })
        );

        // 4. Verify stream-based subscriber receives the same "general" messages
        let stream = sub_stream.into_stream();
        tokio::pin!(stream);

        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            PubSubEvent::Message {
                topic: "general".into(),
                message: msg1,
            }
        );
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            PubSubEvent::Message {
                topic: "general".into(),
                message: msg2,
            }
        );

        // 5. Verify topic isolation ("alerts" subscriber only got alert_msg)
        assert_eq!(
            sub_other.next_event().await.unwrap(),
            Some(PubSubEvent::Message {
                topic: "alerts".into(),
                message: alert_msg,
            })
        );

        // Ensure no extra messages leaked across topics
        let extra = tokio::time::timeout(Duration::from_millis(50), sub_other.next_event()).await;
        assert!(extra.is_err(), "Subscriber received unexpected message");

        broker_task.abort();
    }

    #[tokio::test]
    async fn presence_and_identification() {
        // Use a distinct endpoint name so parallel tests never collide
        let endpoint = format!("pubsub-presence-test-{}", std::process::id());
        let broker = PubSubBroker::<TestEvent>::bind(&endpoint, 32).await.unwrap();

        let broker_task = tokio::spawn(async move {
            broker.run().await;
        });

        // 1. Start listening to presence events before clients connect
        let mut presence_sub = Subscriber::<TestEvent>::subscribe_presence(&endpoint)
            .await
            .unwrap();

        // 2. Connect an anonymous publisher (should NOT emit presence events)
        let mut anon_pub = Publisher::<TestEvent>::connect(&endpoint).await.unwrap();
        anon_pub.publish("ignored", TestEvent::Ping(0)).await.unwrap();
        drop(anon_pub);

        // 3. Connect an identified publisher and verify Connected event
        let mut worker_pub = Publisher::<TestEvent>::connect_as(&endpoint, "worker-1")
            .await
            .unwrap();

        let ev1 = tokio::time::timeout(Duration::from_secs(2), presence_sub.next_event())
            .await
            .expect("Timed out waiting for Connected event")
            .unwrap();

        assert_eq!(
            ev1,
            Some(PubSubEvent::Presence(PresenceEvent::Connected {
                client_id: "worker-1".into(),
            }))
        );

        // Ensure regular topic publishes don't leak into presence_sub
        worker_pub.publish("jobs", TestEvent::Ping(42)).await.unwrap();

        // 4. Drop worker_pub to simulate process exit/crash and verify Disconnected event
        drop(worker_pub);

        let ev2 = tokio::time::timeout(Duration::from_secs(2), presence_sub.next_event())
            .await
            .expect("Timed out waiting for Disconnected event")
            .unwrap();

        assert_eq!(
            ev2,
            Some(PubSubEvent::Presence(PresenceEvent::Disconnected {
                client_id: "worker-1".into(),
            }))
        );

        broker_task.abort();
    }
}
