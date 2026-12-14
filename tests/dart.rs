//! Deterministic Async Race Tests (DART).
//!
//! Uses `tokio::time::pause()` / `tokio::time::advance()` for zero-wait timeout boundary checks
//! and synchronizes on mock channels (`mock.seen` / `mock.frames`) instead of wall-clock sleeps.

mod support;

use futures_util::StreamExt;
use greengrass_ipc::{Client, ClientConfig, Error, IpcEnv, LifecycleState};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use support::{Behavior, Control, MockNucleus, FLAG_TERMINATE_STREAM, MT_PROTOCOL_ERROR};

fn env_for(mock: &MockNucleus) -> IpcEnv {
    IpcEnv {
        socket_path: mock.socket_path.clone(),
        auth_token: mock.auth_token.clone(),
    }
}

#[tokio::test]
async fn request_timeout_fires_at_exact_virtual_boundary() {
    let mut behavior = HashMap::new();
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    let mut mock = MockNucleus::start(behavior).await.unwrap();

    let timeout = Duration::from_secs(30);
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(timeout),
    )
    .await
    .unwrap();

    let mut req = tokio::spawn(async move { client.update_state(LifecycleState::Running).await });

    // Wait deterministically until the request has reached the mock (timer now armed with ~30s).
    let (op, _) = mock.seen.recv().await.unwrap();
    assert_eq!(op, "aws.greengrass#UpdateState");

    // Pause virtual time once UDS I/O is settled so the OS reactor cannot trigger auto-advance.
    tokio::time::pause();
    tokio::time::advance(timeout - Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(!req.is_finished(), "request must not time out early");

    tokio::time::advance(Duration::from_secs(2)).await;
    let res = (&mut req).await.unwrap();
    assert!(
        matches!(res, Err(Error::Timeout { ref operation, timeout: t }) if operation == "aws.greengrass#UpdateState" && t == timeout),
        "expected Timeout at boundary, got {res:?}"
    );
}

#[tokio::test]
async fn connect_timeout_fires_at_exact_virtual_boundary() {
    let tempdir = tempfile::tempdir().unwrap();
    let socket_path = tempdir.path().join("stalled.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
    let _server = tokio::spawn(async move {
        let _conn = listener.accept().await.unwrap();
        let _ = accepted_tx.send(());
        std::future::pending::<()>().await;
    });

    let timeout = Duration::from_secs(10);
    let env = IpcEnv {
        socket_path,
        auth_token: "tok".into(),
    };
    let mut connect = tokio::spawn(async move {
        Client::connect_with_config(&env, ClientConfig::default().with_request_timeout(timeout))
            .await
    });

    accepted_rx.await.unwrap();

    tokio::time::pause();
    tokio::time::advance(timeout - Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(!connect.is_finished(), "connect must not time out early");

    tokio::time::advance(Duration::from_secs(2)).await;
    let res = (&mut connect).await.unwrap();
    assert!(
        matches!(res, Err(Error::Timeout { ref operation, timeout: t }) if operation == "Connect" && t == timeout),
        "expected Connect Timeout, got {res:?}"
    );
}

#[tokio::test]
async fn subscribe_timeout_boundary_flushes_terminate() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Silent,
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();

    let timeout = Duration::from_secs(15);
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(timeout),
    )
    .await
    .unwrap();

    let mut sub = tokio::spawn(async move { client.subscribe_to_component_updates().await });

    let (op, _) = mock.seen.recv().await.unwrap();
    assert_eq!(op, "aws.greengrass#SubscribeToComponentUpdates");

    tokio::time::pause();
    tokio::time::advance(timeout - Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(!sub.is_finished(), "subscribe must not time out early");

    tokio::time::advance(Duration::from_secs(2)).await;
    let res = (&mut sub).await.unwrap();
    assert!(matches!(res, Err(Error::Timeout { .. })));

    tokio::time::resume();
    let term = mock
        .next_frame_matching(Duration::from_secs(5), |f| {
            f.flags & FLAG_TERMINATE_STREAM != 0
        })
        .await;
    assert!(term.is_some(), "timed-out subscribe must terminate stream");
}

#[tokio::test]
async fn many_concurrent_requests_fail_fast_on_abrupt_eof() {
    let mut behavior = HashMap::new();
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    let mut mock = MockNucleus::start(behavior).await.unwrap();

    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(Duration::from_secs(300)),
    )
    .await
    .unwrap();

    let mut handles = Vec::new();
    for _ in 0..16 {
        let c = client.clone();
        handles.push(tokio::spawn(async move {
            c.update_state(LifecycleState::Running).await
        }));
    }

    // Ensure all 16 requests are in flight on the server before closing.
    for _ in 0..16 {
        let _ = mock.seen.recv().await.unwrap();
    }

    let before = Instant::now();
    mock.control.send(Control::Close).unwrap();

    for handle in handles {
        let res = handle.await.unwrap();
        assert!(
            matches!(res, Err(Error::ConnectionClosed)),
            "expected ConnectionClosed, got {res:?}"
        );
    }
    assert!(
        before.elapsed() < Duration::from_secs(2),
        "must fail fast instead of waiting for the 300s request timeout"
    );
}

#[tokio::test]
async fn protocol_error_fails_requests_and_subscriptions_and_subsequent_calls() {
    let mut behavior = HashMap::new();
    behavior.insert("aws.greengrass#UpdateState".to_string(), Behavior::Silent);
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Subscribe {
            ack: serde_json::json!({}),
            events: vec![],
        },
    );
    let mut mock = MockNucleus::start(behavior).await.unwrap();

    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(Duration::from_secs(300)),
    )
    .await
    .unwrap();

    let mut sub = client.subscribe_to_component_updates().await.unwrap();
    let _ = mock.seen.recv().await.unwrap();

    let c = client.clone();
    let req = tokio::spawn(async move { c.update_state(LifecycleState::Running).await });
    let _ = mock.seen.recv().await.unwrap();

    let before = Instant::now();
    mock.control
        .send(Control::SendProtocolError {
            message_type: MT_PROTOCOL_ERROR,
            body: r#"{"error":"fatal"}"#.into(),
        })
        .unwrap();

    assert!(matches!(req.await.unwrap(), Err(Error::ConnectionClosed)));
    assert!(matches!(
        sub.next().await,
        Some(Err(Error::ConnectionClosed))
    ));
    assert!(sub.next().await.is_none());
    client.closed().await;

    // Post-close call must fail immediately without waiting for the 300s timeout.
    let late = client.update_state(LifecycleState::Running).await;
    assert!(matches!(late, Err(Error::ConnectionClosed)));
    assert!(
        before.elapsed() < Duration::from_secs(2),
        "must fail fast instead of waiting for the 300s request timeout"
    );
}

#[tokio::test]
async fn select_cancellation_across_yield_points_leaves_connection_healthy() {
    let mut behavior = HashMap::new();
    behavior.insert(
        "aws.greengrass#SubscribeToComponentUpdates".to_string(),
        Behavior::Silent,
    );
    behavior.insert(
        "aws.greengrass#UpdateState".to_string(),
        Behavior::Respond {
            payload: serde_json::json!({}),
        },
    );
    let mock = MockNucleus::start(behavior).await.unwrap();
    let client = Client::connect_with_config(
        &env_for(&mock),
        ClientConfig::default().with_request_timeout(Duration::from_secs(60)),
    )
    .await
    .unwrap();

    // Cancel subscribe after 0, 1, 2, 3 scheduler yields to hit every poll point.
    for yields in 0..4 {
        let cancel = async {
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            biased;
            _ = client.subscribe_to_component_updates() => panic!("mock is silent"),
            _ = cancel => {}
        }
    }

    // Connection must remain healthy and serve a normal request immediately.
    client.update_state(LifecycleState::Running).await.unwrap();
}
