pub mod socket;
pub mod ipc;
pub mod pubsub;

#[doc(hidden)]
pub use serde as __serde;

pub use comms_macros::ipc_message;
use thiserror::Error;

extern crate self as comms;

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

#[derive(Debug, Error)]
pub enum CommError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialize(#[from] rmp_serde::encode::Error),

    #[error("Deserialization error: {0}")]
    Deserialize(#[from] rmp_serde::decode::Error),
}