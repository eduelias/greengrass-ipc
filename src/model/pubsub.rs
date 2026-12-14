//! Local publish/subscribe (component-to-component) shapes.

use super::base64_bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Whether a local pub/sub subscription receives messages published by the subscribing component
/// itself (`aws.greengrass#ReceiveMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReceiveMode {
    /// Receive messages from all components, including this component.
    #[serde(rename = "RECEIVE_ALL_MESSAGES")]
    ReceiveAllMessages,
    /// Receive only messages published by other components.
    #[serde(rename = "RECEIVE_MESSAGES_FROM_OTHERS")]
    ReceiveMessagesFromOthers,
}

/// Contextual information about a received message (`aws.greengrass#MessageContext`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct MessageContext {
    /// The topic the message was published to.
    #[serde(rename = "topic")]
    pub topic: String,
}

/// A JSON local pub/sub message (`aws.greengrass#JsonMessage`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct JsonMessage {
    /// The JSON message object.
    #[serde(rename = "message", default)]
    pub message: Option<Value>,
    /// The context of the message (topic).
    #[serde(rename = "context", default)]
    pub context: Option<MessageContext>,
}

/// A message to publish to a local topic (`aws.greengrass#PublishMessage`, a tagged union). Set
/// exactly one variant (or use [`PublishMessage::json`] / [`PublishMessage::binary`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PublishMessage {
    /// A JSON message.
    #[serde(rename = "jsonMessage", skip_serializing_if = "Option::is_none")]
    pub json_message: Option<JsonMessageOut>,
    /// A binary message (base64-encoded on the wire).
    #[serde(rename = "binaryMessage", skip_serializing_if = "Option::is_none")]
    pub binary_message: Option<BinaryMessageOut>,
}

impl PublishMessage {
    /// Builds a JSON local pub/sub message.
    pub fn json(message: Value) -> Self {
        Self {
            json_message: Some(JsonMessageOut { message }),
            binary_message: None,
        }
    }

    /// Builds a binary local pub/sub message (base64-encoded on the wire).
    pub fn binary(message: impl Into<Vec<u8>>) -> Self {
        Self {
            json_message: None,
            binary_message: Some(BinaryMessageOut {
                message: message.into(),
            }),
        }
    }
}

/// Outbound JSON message content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JsonMessageOut {
    /// The JSON message object.
    #[serde(rename = "message")]
    pub message: Value,
}

/// Outbound binary message content (serialized as base64).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BinaryMessageOut {
    /// The raw message bytes.
    #[serde(rename = "message", with = "base64_bytes")]
    pub message: Vec<u8>,
}

/// Request for `PublishToTopic`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PublishToTopicRequest {
    /// The topic to publish to.
    #[serde(rename = "topic")]
    pub topic: String,
    /// The message to publish.
    #[serde(rename = "publishMessage")]
    pub publish_message: PublishMessage,
}

/// Response for `PublishToTopic` (empty).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct PublishToTopicResponse {}

/// Request for `SubscribeToTopic`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SubscribeToTopicRequest {
    /// The topic (filter) to subscribe to.
    #[serde(rename = "topic")]
    pub topic: String,
    /// Whether to receive messages published by this component too.
    #[serde(rename = "receiveMode", skip_serializing_if = "Option::is_none")]
    pub receive_mode: Option<ReceiveMode>,
}

/// Response for `SubscribeToTopic`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct SubscribeToTopicResponse {
    /// The topic the subscription was established for.
    #[serde(rename = "topicName", default)]
    pub topic_name: Option<String>,
}

/// A streamed local pub/sub message (`aws.greengrass#SubscriptionResponseMessage`, a tagged union).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SubscriptionResponseMessage {
    /// A JSON message.
    #[serde(rename = "jsonMessage", default)]
    pub json_message: Option<JsonMessage>,
    /// A binary message (base64-decoded from the wire).
    #[serde(rename = "binaryMessage", default)]
    pub binary_message: Option<BinaryMessageIn>,
}

/// Inbound binary message content (base64-decoded from the wire).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BinaryMessageIn {
    /// The raw message bytes.
    #[serde(rename = "message", default, with = "base64_bytes")]
    pub message: Vec<u8>,
    /// The context of the message (topic).
    #[serde(rename = "context", default)]
    pub context: Option<MessageContext>,
}
