//! Typed request/response/event shapes for the Greengrass IPC operations.
//!
//! Field names and JSON encoding match the AWS model exactly (see the Python SDK
//! `greengrasscoreipc/model.py`). Renames use camelCase; blobs are base64-encoded strings.

mod config;
mod iotcore;
mod lifecycle;
mod pubsub;

pub use config::*;
pub use iotcore::*;
pub use lifecycle::*;
pub use pubsub::*;

/// Shared standard-base64 serde helpers for Smithy `Blob` fields.
pub(crate) mod base64_bytes {
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(crate) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        serializer.serialize_str(&encoded)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        let s = Option::<String>::deserialize(deserializer)?;
        match s {
            Some(b64) => base64::engine::general_purpose::STANDARD
                .decode(b64.as_bytes())
                .map_err(serde::de::Error::custom),
            None => Ok(Vec::new()),
        }
    }
}
