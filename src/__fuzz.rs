//! Internal fuzzing entrypoints (`--features fuzzing`). Not part of the public API.

use crate::client::{decode_event, decode_payload};
use crate::connection::service_error_from;
use crate::eventstream::RpcMessage;
use crate::model::{
    ComponentUpdatePolicyEvents, ConfigurationUpdateEvents, GetConfigurationResponse,
    IoTCoreMessage, RestartComponentResponse, SubscriptionResponseMessage,
};
use aws_smithy_eventstream::frame::{DecodedFrame, MessageFrameDecoder};
use bytes::BytesMut;

/// Feeds arbitrary bytes through the EventStream frame decoder (both whole and split across
/// chunks), `RpcMessage::parse`, `service_error_from`, and all inbound JSON/base64 decoders.
/// Must never panic on any input.
pub fn fuzz_wire_bytes(data: &[u8]) {
    decode_all(data, data.len().max(1));
    if data.len() > 1 {
        // Also exercise partial-frame buffering with small chunks.
        decode_all(data, 7);
    }
    // Also exercise payload/error JSON + base64 decoders directly on raw bytes, so libFuzzer
    // reaches serde/base64 without having to guess valid EventStream CRC32 checksums.
    let synthetic = RpcMessage {
        message_type: crate::eventstream::MessageType::ApplicationMessage,
        flags: 0,
        stream_id: 1,
        service_model_type: Some("aws.greengrass#ServiceError".to_owned()),
        payload: bytes::Bytes::copy_from_slice(data),
    };
    exercise_rpc(&synthetic);
}

fn decode_all(data: &[u8], chunk_size: usize) {
    let mut decoder = MessageFrameDecoder::new();
    let mut buf = BytesMut::new();
    for chunk in data.chunks(chunk_size) {
        buf.extend_from_slice(chunk);
        loop {
            match decoder.decode_frame(&mut buf) {
                Ok(DecodedFrame::Complete(msg)) => {
                    if let Ok(rpc) = RpcMessage::parse(&msg) {
                        exercise_rpc(&rpc);
                    }
                }
                Ok(DecodedFrame::Incomplete) => break,
                Err(_) => return,
            }
        }
    }
}

fn exercise_rpc(rpc: &RpcMessage) {
    let _ = rpc.terminates_stream();
    let _ = rpc.connection_accepted();
    let _ = service_error_from(rpc);
    let _ = decode_payload::<GetConfigurationResponse>(rpc);
    let _ = decode_payload::<RestartComponentResponse>(rpc);
    let _ = decode_event::<ComponentUpdatePolicyEvents>(rpc);
    let _ = decode_event::<ConfigurationUpdateEvents>(rpc);
    let _ = decode_event::<SubscriptionResponseMessage>(rpc);
    let _ = decode_event::<IoTCoreMessage>(rpc);
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_smithy_eventstream::frame::write_message_to;
    use bytes::Bytes;

    #[test]
    fn fuzz_wire_bytes_handles_garbage_and_valid_frames() {
        fuzz_wire_bytes(&[]);
        fuzz_wire_bytes(&[0xff; 64]);
        fuzz_wire_bytes(br#"{"binaryMessage":{"message":"not-valid-base64!!!"}}"#);
        fuzz_wire_bytes(br#"{"message":{"topicName":"a/b","payload":"aGk="}}"#);

        let mut frame = BytesMut::new();
        let msg = RpcMessage::activate(
            1,
            "aws.greengrass#UpdateState",
            "aws.greengrass#UpdateStateRequest",
            Bytes::from_static(br#"{"state":"RUNNING"}"#),
        );
        write_message_to(&msg, &mut frame).unwrap();
        fuzz_wire_bytes(&frame);
    }
}
