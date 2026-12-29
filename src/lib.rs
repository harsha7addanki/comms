//! # comms
//!
//! A Rust library for IPC using named pipes/sockets with pub/sub, presence events,
//! and typed message framing.
//!
//! The crate is split into three public modules:
//!
//! - [`socket`] — low-level typed, length-delimited message framing over any
//!   async read/write stream.
//! - [`ipc`] — named-pipe/server and client endpoints built on top of
//!   [`socket::TypedSocket`].
//! - [`pubsub`] — a publish/subscribe broker with presence events, built on the
//!   IPC transport.
//!
//! Messages are serialized with [rmp_serde] (MessagePack) and framed with a
//! length prefix, so multiple messages can be sent back-to-back over a single
//! stream and parsed cleanly on the other end.
//!
//! ## Defining messages
//!
//! Use the [`ipc_messages!`] macro (or the [`ipc_message`] proc-macro attribute
//! from the `comms-macros` crate) to declare message enums that derive
//! `Serialize`, `Deserialize`, `Debug`, `Clone`, and `PartialEq`:
//!
//! ```rust
//! use comms::ipc_messages;
//!
//! ipc_messages! {
//!     enum Request {
//!         Add(i32, i32),
//!         Quit,
//!     }
//!
//!     enum Response {
//!         Sum(i32),
//!         Bye,
//!     }
//! }
//! ```
//!
//! [`socket`]: crate::socket
//! [`ipc`]: crate::ipc
//! [`pubsub`]: crate::pubsub
//! [`ipc_messages!`]: crate::ipc_messages
//! [`ipc_message`]: comms_macros::ipc_message

/// Typed, length-delimited message framing over async streams.
pub mod socket;

/// Named-pipe server and client endpoints for request/response-style IPC.
pub mod ipc;

/// Publish/subscribe broker with presence events, built on the IPC transport.
pub mod pubsub;

#[doc(hidden)]
pub use serde as __serde;

pub use comms_macros::ipc_message;
use thiserror::Error;

extern crate self as comms;

/// Declare one or more message enums that derive `Debug`, `Clone`, `PartialEq`,
/// `serde::Serialize`, and `serde::Deserialize`.
///
/// Each item passed to the macro is forwarded unchanged after the derives are
/// attached, so it can be an `enum`, `struct`, or any other item. The `serde`
/// crate is referenced through `comms::__serde` so the macro works regardless
/// of how the consumer imports `serde`.
///
/// # Example
///
/// ```rust
/// use comms::ipc_messages;
///
/// ipc_messages! {
///     enum Request {
///         Add(i32, i32),
///         Quit,
///     }
///
///     enum Response {
///         Sum(i32),
///         Bye,
///     }
/// }
/// ```
#[macro_export]
macro_rules! ipc_messages {
    ($($item:item)*) => {
        $(
            #[derive(
                Debug,
                Clone,
                PartialEq,
                $crate::__serde::Serialize,
                $crate::__serde::Deserialize
            )]
            #[serde(crate = "comms::__serde")]
            $item
        )*
    };
}

/// Error type for all comms operations.
///
/// Returned by every fallible API in the crate: I/O failures, serialization
/// errors, and deserialization errors are all wrapped here.
#[derive(Debug, Error)]
pub enum CommError {
    /// I/O error, wrapped from std::io::Error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Serialization error, wrapped from rmp_serde::encode::Error.
    #[error("Serialization error: {0}")]
    Serialize(#[from] rmp_serde::encode::Error),

    /// Deserialization error, wrapped from rmp_serde::decode::Error.
    #[error("Deserialization error: {0}")]
    Deserialize(#[from] rmp_serde::decode::Error),
}

#[cfg(doc)]
pub mod guides {
    //! # User Guides
    //!
    //! Start here to learn the core concepts before diving into the API.
    //! - [Getting Started](getting_started)
    //! - [IPC](ipc)
    //! - [Pub/Sub](pubsub)
    //! - [Socket](socket)

    #[doc = include_str!("../docs/getting-started.md")]
    pub mod getting_started {}

    #[doc = include_str!("../docs/ipc.md")]
    pub mod ipc {}

    #[doc = include_str!("../docs/pubsub.md")]
    pub mod pubsub {}

    #[doc = include_str!("../docs/socket.md")]
    pub mod socket {}
}