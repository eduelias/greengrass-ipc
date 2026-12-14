mod support;

use futures_util::StreamExt;
use greengrass_ipc::{
    Client, ClientConfig, Error, IpcEnv, LifecycleState, PublishMessage, QoS, ReceiveMode,
};
use std::collections::HashMap;
use support::{
    Behavior, Control, MockNucleus, MT_INTERNAL_ERROR, MT_PING_RESPONSE, MT_PROTOCOL_ERROR,
};

fn env_for(mock: &MockNucleus) -> IpcEnv {
    IpcEnv {
        socket_path: mock.socket_path.clone(),
        auth_token: mock.auth_token.clone(),
    }
}

#[tokio::test]
async fn handshake_and_update_state() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#UpdateState".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();

    let client = Client::connect(&env_for(&mock)).await.unwrap();
    client.update_state(LifecycleState::Running).await.unwrap();

    let (op, payload) = mock.seen.recv().await.unwrap();
    assert_eq!(op, "aws.greengrass#UpdateState");
    assert_eq!(payload, serde_json::json!({ "state": "RUNNING" }));
}

#[tokio::test]
async fn rejected_handshake_is_an_error() {
    let mock = MockNucleus::start(HashMap::new()).await.unwrap();
    let mut env = env_for(&mock);
    env.auth_token = "wrong-token".to_string();

    let err = Client::connect(&env).await.unwrap_err();
    assert!(matches!(err, Error::Handshake(_)), "got {err:?}");
}

#[tokio::test]
async fn defer_component_update_sends_correct_payload() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#DeferComponentUpdate".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    client
        .defer_component_update("deploy-123", Some(30_000), None)
        .await
        .unwrap();

    let (op, payload) = mock.seen.recv().await.unwrap();
    assert_eq!(op, "aws.greengrass#DeferComponentUpdate");
    assert_eq!(
        payload,
        serde_json::json!({ "deploymentId": "deploy-123", "recheckAfterMs": 30_000 })
    );
}

#[tokio::test]
async fn service_error_is_surfaced() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#RestartComponent".to_string(),
        Behavior::Error {
            model: "aws.greengrass#ResourceNotFoundError".to_string(),
            message: "no such component".to_string(),
        },
    );
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let err = client.restart_component("nope").await.unwrap_err();
    match err {
        Error::Service { model, message } => {
            assert_eq!(model, "aws.greengrass#ResourceNotFoundError");
            assert_eq!(message, "no such component");
        }
        other => panic!("expected service error, got {other:?}"),
    }
}

#[tokio::test]
async fn rejected_subscribe_is_a_service_error() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Error {
            model: "aws.greengrass#UnauthorizedError".to_string(),
            message: "not authorized".to_string(),
        },
    );
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    match client.subscribe_to_component_updates().await {
        Err(Error::Service { model, .. }) => assert_eq!(model, "aws.greengrass#UnauthorizedError"),
        Err(other) => panic!("expected service error, got {other:?}"),
        Ok(_) => panic!("a rejected subscribe must not yield a stream"),
    }
}

#[tokio::test]
async fn subscribe_to_component_updates_streams_events() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![(
                "aws.greengrass#ComponentUpdatePolicyEvents".to_string(),
                serde_json::json!({
                    "preUpdateEvent": { "deploymentId": "d-1", "isGgcRestarting": true }
                }),
            )],
        },
    );
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let mut updates = client.subscribe_to_component_updates().await.unwrap();
    let event = updates.next().await.unwrap().unwrap();
    let pre = event.pre_update_event.expect("preUpdateEvent");
    assert_eq!(pre.deployment_id, "d-1");
    assert!(pre.is_ggc_restarting);
}

// ---------------------------------------------------------------------------------------------
// Connection-level protocol messages (stream-id 0).
//
// These used to be discarded wholesale, which meant an unanswered Ping and -- worse -- a nucleus
// reporting a fatal protocol error that the client never noticed, leaving operations waiting on a
// socket that would never deliver another frame.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn ping_is_answered_with_a_ping_response() {
    let mut mock = MockNucleus::start(HashMap::new()).await.unwrap();
    let _client = Client::connect(&env_for(&mock)).await.unwrap();

    mock.control
        .send(Control::SendPing(b"beat".to_vec()))
        .unwrap();

    let response = mock
        .next_frame_matching(TIMEOUT, |f| f.message_type == MT_PING_RESPONSE)
        .await
        .expect("client should answer a Ping with a PingResponse");

    assert_eq!(response.stream_id, 0, "protocol messages ride stream-0");
    assert_eq!(
        response.payload, b"beat",
        "the spec requires the ping payload to be echoed back"
    );
}

#[tokio::test]
async fn protocol_error_fails_in_flight_operations() {
    let mut behavior = HashMap::new();
    // The nucleus accepts the request but answers with a connection-level error instead.
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(std::time::Duration::from_secs(30)),
    )
    .await
    .unwrap();

    let control = mock.control.clone();
    let pending = tokio::spawn(async move { client.update_state(LifecycleState::Running).await });

    // Give the request time to reach the mock, then report a fatal protocol error.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    control
        .send(Control::SendProtocolError {
            message_type: MT_PROTOCOL_ERROR,
            body: r#"{"error":"boom"}"#.to_string(),
        })
        .unwrap();

    let result = tokio::time::timeout(TIMEOUT, pending)
        .await
        .expect("must not hang: the whole point is that we notice the error")
        .unwrap();

    assert!(
        matches!(result, Err(Error::ConnectionClosed)),
        "expected ConnectionClosed, got {result:?}"
    );
}

#[tokio::test]
async fn internal_error_also_closes_the_connection() {
    let mock = MockNucleus::start(HashMap::new()).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    mock.control
        .send(Control::SendProtocolError {
            message_type: MT_INTERNAL_ERROR,
            body: r#"{"error":"internal"}"#.to_string(),
        })
        .unwrap();

    tokio::time::timeout(TIMEOUT, client.closed())
        .await
        .expect("InternalError must tear the connection down");
}

// ---------------------------------------------------------------------------------------------
// Connection loss detection.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn closed_resolves_when_the_socket_drops() {
    let mock = MockNucleus::start(HashMap::new()).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    mock.control.send(Control::Close).unwrap();

    tokio::time::timeout(TIMEOUT, client.closed())
        .await
        .expect("closed() must resolve when the nucleus goes away");
}

#[tokio::test]
async fn closed_resolves_immediately_if_already_dead() {
    // A late caller must not wait for a state change that already happened.
    let mock = MockNucleus::start(HashMap::new()).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    mock.control.send(Control::Close).unwrap();
    tokio::time::timeout(TIMEOUT, client.closed())
        .await
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_millis(100), client.closed())
        .await
        .expect("a second call must return immediately");
}

#[tokio::test]
async fn eof_mid_request_returns_connection_closed() {
    let mut behavior = HashMap::new();
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let control = mock.control.clone();
    let pending = tokio::spawn(async move { client.update_state(LifecycleState::Running).await });

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    control.send(Control::Close).unwrap();

    let result = tokio::time::timeout(TIMEOUT, pending)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(Error::ConnectionClosed)),
        "expected ConnectionClosed, got {result:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Request timeout.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn request_times_out_when_the_nucleus_never_replies() {
    let mut behavior = HashMap::new();
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    let mock = MockNucleus::start(behavior).await.unwrap();

    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(std::time::Duration::from_millis(150)),
    )
    .await
    .unwrap();

    let result = client.update_state(LifecycleState::Running).await;

    match result {
        Err(Error::Timeout { operation, timeout }) => {
            assert_eq!(operation, "aws.greengrass#UpdateState");
            assert_eq!(timeout, std::time::Duration::from_millis(150));
        }
        other => panic!("expected Timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn a_timed_out_request_does_not_resolve_a_later_caller() {
    // The stream must be de-registered on timeout, or a late reply could resolve an unrelated
    // operation that reused the id.
    let mut behavior = HashMap::new();
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(std::time::Duration::from_millis(100)),
    )
    .await
    .unwrap();

    assert!(matches!(
        client.update_state(LifecycleState::Running).await,
        Err(Error::Timeout { .. })
    ));
    // The connection is still usable; a second request gets its own fresh stream.
    assert!(matches!(
        client.update_state(LifecycleState::Running).await,
        Err(Error::Timeout { .. })
    ));
}

#[tokio::test]
async fn subscribe_times_out_when_the_nucleus_never_acks() {
    // `ClientConfig::request_timeout` documents that it bounds the subscribe handshake too.
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Silent,
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(std::time::Duration::from_millis(100)),
    )
    .await
    .unwrap();

    let result = tokio::time::timeout(TIMEOUT, client.subscribe_to_component_updates())
        .await
        .expect("subscribe hung past the request timeout");
    assert!(matches!(result, Err(Error::Timeout { .. })));

    // A slow nucleus may still open the subscription; it must be told we gave up.
    mock.next_frame_matching(TIMEOUT, |f| f.flags & support::FLAG_TERMINATE_STREAM != 0)
        .await
        .expect("a timed-out subscribe must be terminated on the nucleus");
}

// ---------------------------------------------------------------------------------------------
// Subscription cleanup.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn dropping_an_event_stream_terminates_it_on_the_nucleus() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![],
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let stream = client.subscribe_to_component_updates().await.unwrap();
    drop(stream);

    let terminate = mock
        .next_frame_matching(TIMEOUT, |f| f.flags & support::FLAG_TERMINATE_STREAM != 0)
        .await
        .expect("dropping an EventStream must unsubscribe on the nucleus");

    assert_ne!(
        terminate.stream_id, 0,
        "termination targets the operation stream"
    );
}

#[tokio::test]
async fn event_stream_close_terminates_it_on_the_nucleus() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![],
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let stream = client.subscribe_to_component_updates().await.unwrap();
    stream.close().await;

    let terminate = mock
        .next_frame_matching(TIMEOUT, |f| f.flags & support::FLAG_TERMINATE_STREAM != 0)
        .await
        .expect("EventStream::close must unsubscribe on the nucleus");
    assert_ne!(terminate.stream_id, 0);
}

#[tokio::test]
async fn dropping_an_event_stream_outside_a_tokio_runtime_does_not_panic() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![],
        },
    );
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();
    let stream = client.subscribe_to_component_updates().await.unwrap();

    std::thread::spawn(move || {
        drop(stream);
    })
    .join()
    .expect("dropping EventStream outside a Tokio runtime must not panic");
}

#[tokio::test]
async fn server_terminate_stream_ends_event_stream_cleanly() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::SubscribeAndTerminate {
            ack: serde_json::json!({}),
            events: vec![(
                "aws.greengrass#ComponentUpdatePolicyEvents".to_string(),
                serde_json::json!({
                    "postUpdateEvent": { "deploymentId": "d-9" }
                }),
            )],
        },
    );
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let mut updates = client.subscribe_to_component_updates().await.unwrap();
    let event = updates.next().await.unwrap().unwrap();
    assert_eq!(event.post_update_event.unwrap().deployment_id, "d-9");
    assert!(
        updates.next().await.is_none(),
        "stream must end cleanly after server TERMINATE_STREAM"
    );
}

// ---------------------------------------------------------------------------------------------
// Connect timeout, post-close fail-fast, cancellation safety, and framing error propagation.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn connect_times_out_when_handshake_stalls() {
    let tempdir = tempfile::tempdir().unwrap();
    let socket_path = tempdir.path().join("stalled.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let _server = tokio::spawn(async move {
        let _accepted = listener.accept().await;
        // Hold the socket open without sending ConnectAck.
        std::future::pending::<()>().await;
    });

    let env = IpcEnv {
        socket_path,
        auth_token: "tok".into(),
    };
    let result = Client::connect_with_config(
        &env,
        ClientConfig::default().with_request_timeout(std::time::Duration::from_millis(100)),
    )
    .await;

    assert!(
        matches!(result, Err(Error::Timeout { ref operation, .. }) if operation == "Connect"),
        "expected Connect Timeout, got {result:?}"
    );
}

#[tokio::test]
async fn request_after_connection_closed_fails_immediately() {
    let mock = MockNucleus::start(HashMap::new()).await.unwrap();
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(std::time::Duration::from_secs(30)),
    )
    .await
    .unwrap();

    mock.control
        .send(Control::SendProtocolError {
            message_type: MT_PROTOCOL_ERROR,
            body: r#"{"error":"gone"}"#.to_string(),
        })
        .unwrap();
    tokio::time::timeout(TIMEOUT, client.closed())
        .await
        .unwrap();

    let result = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        client.update_state(LifecycleState::Running),
    )
    .await
    .expect("request on a closed connection must not wait for request_timeout");

    assert!(
        matches!(result, Err(Error::ConnectionClosed)),
        "expected ConnectionClosed, got {result:?}"
    );
}

#[tokio::test]
async fn cancelling_in_flight_subscribe_terminates_stream_on_nucleus() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Silent,
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(std::time::Duration::from_secs(30)),
    )
    .await
    .unwrap();

    tokio::select! {
        _ = client.subscribe_to_component_updates() => panic!("mock is silent"),
        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
    }

    mock.next_frame_matching(TIMEOUT, |f| f.flags & support::FLAG_TERMINATE_STREAM != 0)
        .await
        .expect("cancelling an in-flight subscribe must send TERMINATE_STREAM");
}

#[tokio::test]
async fn truncated_frame_at_eof_propagates_frame_error() {
    let mut behavior = HashMap::new();
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let control = mock.control.clone();
    let pending = tokio::spawn(async move { client.update_state(LifecycleState::Running).await });

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    // Four bytes is shorter than the 12-byte EventStream prelude: truncated frame at EOF.
    control
        .send(Control::SendRawAndClose(vec![0, 0, 0, 64]))
        .unwrap();

    let result = tokio::time::timeout(TIMEOUT, pending)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(Error::Frame(_))),
        "expected Error::Frame on truncated EOF, got {result:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Operation coverage: lifecycle, configuration, local pub/sub, IoT Core, and concurrent IPC.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn lifecycle_pause_resume_restart_roundtrip() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#PauseComponent".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    behavior.insert(
        "aws.greengrass#ResumeComponent".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    behavior.insert(
        "aws.greengrass#RestartComponent".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({ "restartStatus": "SUCCEEDED", "message": "ok" }),
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    client.pause_component("com.example.Worker").await.unwrap();
    client.resume_component("com.example.Worker").await.unwrap();
    let resp = client
        .restart_component("com.example.Worker")
        .await
        .unwrap();
    assert_eq!(resp.restart_status.as_deref(), Some("SUCCEEDED"));
    assert_eq!(resp.message.as_deref(), Some("ok"));

    let (op1, p1) = mock.seen.recv().await.unwrap();
    assert_eq!(op1, "aws.greengrass#PauseComponent");
    assert_eq!(
        p1,
        serde_json::json!({ "componentName": "com.example.Worker" })
    );
    let (op2, _) = mock.seen.recv().await.unwrap();
    assert_eq!(op2, "aws.greengrass#ResumeComponent");
    let (op3, _) = mock.seen.recv().await.unwrap();
    assert_eq!(op3, "aws.greengrass#RestartComponent");
}

#[tokio::test]
async fn configuration_get_update_and_subscribe() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#GetConfiguration".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({
                "componentName": "com.example.App",
                "value": { "port": 443 }
            }),
        },
    );
    behavior.insert(
        "aws.greengrass#UpdateConfiguration".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    behavior.insert(
        "aws.greengrass#SubscribeToConfigurationUpdate".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![(
                "aws.greengrass#ConfigurationUpdateEvents".to_string(),
                serde_json::json!({
                    "configurationUpdateEvent": {
                        "componentName": "com.example.App",
                        "keyPath": ["mqtt"]
                    }
                }),
            )],
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let cfg = client
        .get_configuration(None, vec!["mqtt".into()])
        .await
        .unwrap();
    assert_eq!(cfg.component_name.as_deref(), Some("com.example.App"));
    assert_eq!(cfg.value, Some(serde_json::json!({ "port": 443 })));

    client
        .update_configuration(
            Some(vec!["mqtt".into()]),
            1_700_000_000_000.0,
            serde_json::json!({ "port": 8883 }),
        )
        .await
        .unwrap();

    let mut sub = client
        .subscribe_to_configuration_update(None, vec!["mqtt".into()])
        .await
        .unwrap();
    let ev = sub
        .next()
        .await
        .unwrap()
        .unwrap()
        .configuration_update_event
        .unwrap();
    assert_eq!(ev.component_name, "com.example.App");
    assert_eq!(ev.key_path, vec!["mqtt"]);

    let _ = mock.seen.recv().await.unwrap();
    let (op, payload) = mock.seen.recv().await.unwrap();
    assert_eq!(op, "aws.greengrass#UpdateConfiguration");
    assert_eq!(payload["valueToMerge"], serde_json::json!({ "port": 8883 }));
}

#[tokio::test]
async fn local_pubsub_json_binary_and_receive_mode() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#PublishToTopic".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    behavior.insert(
        "aws.greengrass#SubscribeToTopic".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({ "topicName": "local/t" }),
            events: vec![
                (
                    "aws.greengrass#SubscriptionResponseMessage".to_string(),
                    serde_json::json!({
                        "jsonMessage": {
                            "message": { "k": 1 },
                            "context": { "topic": "local/t" }
                        }
                    }),
                ),
                (
                    "aws.greengrass#SubscriptionResponseMessage".to_string(),
                    serde_json::json!({
                        "binaryMessage": {
                            "message": "aGk=",
                            "context": { "topic": "local/t" }
                        }
                    }),
                ),
            ],
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    client
        .publish_to_topic(
            "local/t",
            PublishMessage::json(serde_json::json!({ "k": 1 })),
        )
        .await
        .unwrap();
    client
        .publish_to_topic("local/t", PublishMessage::binary(b"hi".to_vec()))
        .await
        .unwrap();

    let mut sub = client
        .subscribe_to_topic_with_receive_mode("local/t", ReceiveMode::ReceiveMessagesFromOthers)
        .await
        .unwrap();
    let first = sub.next().await.unwrap().unwrap().json_message.unwrap();
    assert_eq!(first.message, Some(serde_json::json!({ "k": 1 })));
    assert_eq!(first.context.unwrap().topic, "local/t");

    let second = sub.next().await.unwrap().unwrap().binary_message.unwrap();
    assert_eq!(second.message, b"hi");
    assert_eq!(second.context.unwrap().topic, "local/t");

    let (_, json_pub) = mock.seen.recv().await.unwrap();
    assert_eq!(
        json_pub["publishMessage"]["jsonMessage"]["message"],
        serde_json::json!({ "k": 1 })
    );
    let (_, bin_pub) = mock.seen.recv().await.unwrap();
    assert_eq!(
        bin_pub["publishMessage"]["binaryMessage"]["message"],
        "aGk="
    );
    let (_, sub_req) = mock.seen.recv().await.unwrap();
    assert_eq!(sub_req["receiveMode"], "RECEIVE_MESSAGES_FROM_OTHERS");
}

#[tokio::test]
async fn iot_core_publish_and_subscribe() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#PublishToIoTCore".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    behavior.insert(
        "aws.greengrass#SubscribeToIoTCore".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![(
                "aws.greengrass#IoTCoreMessage".to_string(),
                serde_json::json!({
                    "message": { "topicName": "devices/1/cmd", "payload": "b2s=" }
                }),
            )],
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    client
        .publish_to_iot_core("devices/1/status", QoS::AtLeastOnce, b"up".to_vec())
        .await
        .unwrap();

    let mut sub = client
        .subscribe_to_iot_core("devices/1/cmd", QoS::AtMostOnce)
        .await
        .unwrap();
    let msg = sub.next().await.unwrap().unwrap().message.unwrap();
    assert_eq!(msg.topic_name, "devices/1/cmd");
    assert_eq!(msg.payload.unwrap().0, b"ok");

    let (op, pub_payload) = mock.seen.recv().await.unwrap();
    assert_eq!(op, "aws.greengrass#PublishToIoTCore");
    assert_eq!(pub_payload["qos"], "1");
    assert_eq!(pub_payload["payload"], "dXA=");
}

#[tokio::test]
async fn ipc_call_from_inside_subscription_loop_succeeds() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![(
                "aws.greengrass#ComponentUpdatePolicyEvents".to_string(),
                serde_json::json!({
                    "preUpdateEvent": { "deploymentId": "dep-42", "isGgcRestarting": false }
                }),
            )],
        },
    );
    behavior.insert(
        "aws.greengrass#DeferComponentUpdate".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect(&env_for(&mock)).await.unwrap();

    let mut updates = client.subscribe_to_component_updates().await.unwrap();
    if let Some(event) = updates.next().await {
        let pre = event.unwrap().pre_update_event.unwrap();
        client
            .defer_component_update(pre.deployment_id, Some(5_000), Some("busy".into()))
            .await
            .unwrap();
    }

    let _ = mock.seen.recv().await.unwrap();
    let (op, payload) = mock.seen.recv().await.unwrap();
    assert_eq!(op, "aws.greengrass#DeferComponentUpdate");
    assert_eq!(
        payload,
        serde_json::json!({
            "deploymentId": "dep-42",
            "message": "busy",
            "recheckAfterMs": 5000
        })
    );
}

const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
