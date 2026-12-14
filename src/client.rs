//! The public [`Client`] and the [`EventStream`] subscription type.

use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::eventstream::RpcMessage;
use crate::model::*;
use crate::IpcEnv;
use futures_core::Stream;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;

/// The default time a request waits for its response before failing with [`Error::Timeout`].
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Tuning knobs for a [`Client`].
///
/// ```
/// use greengrass_ipc::ClientConfig;
/// use std::time::Duration;
///
/// let config = ClientConfig::default().with_request_timeout(Duration::from_secs(5));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClientConfig {
    /// How long the connect handshake and each request/response operation wait before failing with
    /// [`Error::Timeout`].
    ///
    /// Subscriptions are unaffected once open: only the initial subscribe handshake is bounded by
    /// this, and events afterwards arrive whenever the nucleus sends them.
    pub request_timeout: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }
}

impl ClientConfig {
    /// Sets the request timeout.
    #[must_use]
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }
}

/// An async client for the Greengrass v2 component IPC service.
///
/// Create one with [`Client::connect_from_env`]. Cloning is cheap (the underlying connection is
/// shared); all clones share the single socket and read loop.
///
/// # Connection lifetime
///
/// A `Client` maps to exactly one socket and one set of credentials, and it does not reconnect.
/// See [`Client::closed`] and [`Error::ConnectionClosed`] for why, and for the pattern to use
/// instead.
#[derive(Clone)]
pub struct Client {
    conn: Arc<Connection>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl Client {
    /// Connects to the nucleus IPC socket using the `SVCUID` and socket-path environment variables
    /// the nucleus injects, and performs the authentication handshake.
    ///
    /// Returns [`Error::NotUnderGreengrass`] if those variables are absent, so a caller that may run
    /// outside Greengrass can fall back gracefully.
    ///
    /// # Call this once per process
    ///
    /// The nucleus issues a fresh `SVCUID` every time it starts a component, and a running process
    /// only ever sees the token it was `exec`'d with -- the environment of a live process does not
    /// change. Calling this again after the connection dropped will re-read the *same*, now-stale
    /// token and fail authentication.
    ///
    /// If the connection is lost, **exit the process**; the nucleus restarts the component with a
    /// valid token. See [`Error::ConnectionClosed`] and [`Client::closed`].
    pub async fn connect_from_env() -> Result<Self> {
        Self::connect_from_env_with_config(ClientConfig::default()).await
    }

    /// Connects using the environment variables injected by the nucleus and a custom
    /// [`ClientConfig`].
    ///
    /// See [`Client::connect_from_env`] for connection-lifetime semantics.
    pub async fn connect_from_env_with_config(config: ClientConfig) -> Result<Self> {
        let env = IpcEnv::from_env()?;
        Self::connect_with_config(&env, config).await
    }

    /// Connects using explicit [`IpcEnv`] parameters (useful for tests), with default settings.
    pub async fn connect(env: &IpcEnv) -> Result<Self> {
        Self::connect_with_config(env, ClientConfig::default()).await
    }

    /// Connects using explicit [`IpcEnv`] parameters and a custom [`ClientConfig`].
    pub async fn connect_with_config(env: &IpcEnv, config: ClientConfig) -> Result<Self> {
        let conn = Connection::connect(env, config.request_timeout).await?;
        Ok(Self {
            conn: Arc::new(conn),
        })
    }

    /// Resolves when the IPC connection is lost -- EOF, a socket error, or a connection-level
    /// error reported by the nucleus.
    ///
    /// This is the only way to notice the nucleus going away while you have no operation in
    /// flight. A component that only publishes occasionally would otherwise not find out until its
    /// next call, which could be hours later.
    ///
    /// Resolves immediately if the connection is already closed.
    ///
    /// The correct response is to exit -- see [`Error::ConnectionClosed`]:
    ///
    /// ```no_run
    /// # async fn example(client: greengrass_ipc::Client) {
    /// tokio::select! {
    ///     _ = client.closed() => {
    ///         eprintln!("nucleus IPC lost; exiting so the nucleus can restart us");
    ///         std::process::exit(1);
    ///     }
    ///     _ = std::future::pending::<()>() => {} // your work here
    /// }
    /// # }
    /// ```
    pub async fn closed(&self) {
        self.conn.closed().await;
    }

    /// Sends a request/response operation and decodes the typed response.
    async fn request<Req, Resp>(&self, op: &str, model: &str, req: &Req) -> Result<Resp>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let response = self.conn.request(op, model, req).await?;
        decode_payload(&response)
    }

    /// Opens a subscription and returns a typed [`EventStream`].
    async fn subscribe<Req, Ev>(&self, op: &str, model: &str, req: &Req) -> Result<EventStream<Ev>>
    where
        Req: Serialize,
        Ev: DeserializeOwned,
    {
        let (stream_id, rx) = self.conn.subscribe(op, model, req).await?;
        Ok(EventStream {
            conn: self.conn.clone(),
            stream_id,
            rx,
            closed: false,
            _marker: PhantomData,
        })
    }

    // ---- Lifecycle / update management ----

    /// Reports this component's lifecycle state to the nucleus (`UpdateState`).
    pub async fn update_state(&self, state: LifecycleState) -> Result<()> {
        let _: UpdateStateResponse = self
            .request(
                "aws.greengrass#UpdateState",
                "aws.greengrass#UpdateStateRequest",
                &UpdateStateRequest { state },
            )
            .await?;
        Ok(())
    }

    /// Subscribes to component-update notifications (`SubscribeToComponentUpdates`).
    pub async fn subscribe_to_component_updates(
        &self,
    ) -> Result<EventStream<ComponentUpdatePolicyEvents>> {
        self.subscribe(
            "aws.greengrass#SubscribeToComponentUpdates",
            "aws.greengrass#SubscribeToComponentUpdatesRequest",
            &SubscribeToComponentUpdatesRequest {},
        )
        .await
    }

    /// Defers (or acknowledges) a component update (`DeferComponentUpdate`).
    ///
    /// Pass `recheck_after_ms = Some(0)` or `None` to acknowledge/allow the update; a positive value
    /// defers it for that many milliseconds.
    pub async fn defer_component_update(
        &self,
        deployment_id: impl Into<String>,
        recheck_after_ms: Option<i64>,
        message: Option<String>,
    ) -> Result<()> {
        let _: DeferComponentUpdateResponse = self
            .request(
                "aws.greengrass#DeferComponentUpdate",
                "aws.greengrass#DeferComponentUpdateRequest",
                &DeferComponentUpdateRequest {
                    deployment_id: deployment_id.into(),
                    message,
                    recheck_after_ms,
                },
            )
            .await?;
        Ok(())
    }

    /// Pauses another (generic) component (`PauseComponent`).
    pub async fn pause_component(&self, component_name: impl Into<String>) -> Result<()> {
        let _: PauseComponentResponse = self
            .request(
                "aws.greengrass#PauseComponent",
                "aws.greengrass#PauseComponentRequest",
                &PauseComponentRequest {
                    component_name: component_name.into(),
                },
            )
            .await?;
        Ok(())
    }

    /// Resumes a paused component (`ResumeComponent`).
    pub async fn resume_component(&self, component_name: impl Into<String>) -> Result<()> {
        let _: ResumeComponentResponse = self
            .request(
                "aws.greengrass#ResumeComponent",
                "aws.greengrass#ResumeComponentRequest",
                &ResumeComponentRequest {
                    component_name: component_name.into(),
                },
            )
            .await?;
        Ok(())
    }

    /// Restarts a component (`RestartComponent`).
    pub async fn restart_component(
        &self,
        component_name: impl Into<String>,
    ) -> Result<RestartComponentResponse> {
        self.request::<_, RestartComponentResponse>(
            "aws.greengrass#RestartComponent",
            "aws.greengrass#RestartComponentRequest",
            &RestartComponentRequest {
                component_name: component_name.into(),
            },
        )
        .await
    }

    // ---- Configuration ----

    /// Reads component configuration (`GetConfiguration`).
    pub async fn get_configuration(
        &self,
        component_name: Option<String>,
        key_path: Vec<String>,
    ) -> Result<GetConfigurationResponse> {
        self.request::<_, GetConfigurationResponse>(
            "aws.greengrass#GetConfiguration",
            "aws.greengrass#GetConfigurationRequest",
            &GetConfigurationRequest {
                component_name,
                key_path,
            },
        )
        .await
    }

    /// Merges an update into this component's configuration (`UpdateConfiguration`).
    pub async fn update_configuration(
        &self,
        key_path: Option<Vec<String>>,
        timestamp_ms: f64,
        value_to_merge: serde_json::Value,
    ) -> Result<()> {
        let _: UpdateConfigurationResponse = self
            .request(
                "aws.greengrass#UpdateConfiguration",
                "aws.greengrass#UpdateConfigurationRequest",
                &UpdateConfigurationRequest {
                    key_path,
                    timestamp: timestamp_ms,
                    value_to_merge,
                },
            )
            .await?;
        Ok(())
    }

    /// Subscribes to configuration-change notifications (`SubscribeToConfigurationUpdate`).
    pub async fn subscribe_to_configuration_update(
        &self,
        component_name: Option<String>,
        key_path: Vec<String>,
    ) -> Result<EventStream<ConfigurationUpdateEvents>> {
        self.subscribe(
            "aws.greengrass#SubscribeToConfigurationUpdate",
            "aws.greengrass#SubscribeToConfigurationUpdateRequest",
            &SubscribeToConfigurationUpdateRequest {
                component_name,
                key_path,
            },
        )
        .await
    }

    // ---- Local pub/sub ----

    /// Publishes a message to a local topic (`PublishToTopic`).
    pub async fn publish_to_topic(
        &self,
        topic: impl Into<String>,
        message: PublishMessage,
    ) -> Result<()> {
        let _: PublishToTopicResponse = self
            .request(
                "aws.greengrass#PublishToTopic",
                "aws.greengrass#PublishToTopicRequest",
                &PublishToTopicRequest {
                    topic: topic.into(),
                    publish_message: message,
                },
            )
            .await?;
        Ok(())
    }

    /// Subscribes to a local topic (`SubscribeToTopic`).
    pub async fn subscribe_to_topic(
        &self,
        topic: impl Into<String>,
    ) -> Result<EventStream<SubscriptionResponseMessage>> {
        self.subscribe(
            "aws.greengrass#SubscribeToTopic",
            "aws.greengrass#SubscribeToTopicRequest",
            &SubscribeToTopicRequest {
                topic: topic.into(),
                receive_mode: None,
            },
        )
        .await
    }

    /// Subscribes to a local topic (`SubscribeToTopic`) with an explicit [`ReceiveMode`].
    pub async fn subscribe_to_topic_with_receive_mode(
        &self,
        topic: impl Into<String>,
        receive_mode: ReceiveMode,
    ) -> Result<EventStream<SubscriptionResponseMessage>> {
        self.subscribe(
            "aws.greengrass#SubscribeToTopic",
            "aws.greengrass#SubscribeToTopicRequest",
            &SubscribeToTopicRequest {
                topic: topic.into(),
                receive_mode: Some(receive_mode),
            },
        )
        .await
    }

    /// Publishes an MQTT message to AWS IoT Core (`PublishToIoTCore`).
    ///
    /// Reuses the nucleus's MQTT connection; the component must be authorized for
    /// the topic via an `aws.greengrass.ipc.mqttproxy` policy.
    pub async fn publish_to_iot_core(
        &self,
        topic_name: impl Into<String>,
        qos: QoS,
        payload: impl Into<Vec<u8>>,
    ) -> Result<()> {
        let _: PublishToIoTCoreResponse = self
            .request(
                "aws.greengrass#PublishToIoTCore",
                "aws.greengrass#PublishToIoTCoreRequest",
                &PublishToIoTCoreRequest {
                    topic_name: topic_name.into(),
                    qos,
                    payload: Some(Blob(payload.into())),
                },
            )
            .await?;
        Ok(())
    }

    /// Subscribes to AWS IoT Core MQTT messages on a topic or filter
    /// (`SubscribeToIoTCore`). Yields [`IoTCoreMessage`] events.
    ///
    /// Reuses the nucleus's MQTT connection; the component must be authorized for
    /// the topic via an `aws.greengrass.ipc.mqttproxy` policy.
    pub async fn subscribe_to_iot_core(
        &self,
        topic_name: impl Into<String>,
        qos: QoS,
    ) -> Result<EventStream<IoTCoreMessage>> {
        self.subscribe(
            "aws.greengrass#SubscribeToIoTCore",
            "aws.greengrass#SubscribeToIoTCoreRequest",
            &SubscribeToIoTCoreRequest {
                topic_name: topic_name.into(),
                qos,
            },
        )
        .await
    }
}

/// A stream of typed events from a subscription operation.
///
/// Yields `Result<Ev>` items. The subscription is closed when [`EventStream::close`] is called or
/// when this value is dropped.
///
/// # Buffering
///
/// Incoming events are buffered in an unbounded channel so the shared IPC read loop never stalls
/// waiting on one slow consumer (which would otherwise block pings and IPC calls made from inside
/// a subscription loop). Callers subscribed to high-rate topics should poll the stream promptly or
/// offload heavy work to another task.
pub struct EventStream<Ev> {
    conn: Arc<Connection>,
    stream_id: i32,
    rx: mpsc::UnboundedReceiver<Result<RpcMessage>>,
    closed: bool,
    _marker: PhantomData<fn() -> Ev>,
}

impl<Ev> EventStream<Ev> {
    /// Explicitly unsubscribes on the nucleus and waits for the terminate frame to be flushed.
    ///
    /// Dropping the stream also unsubscribes on a best-effort basis, but `close` guarantees the
    /// terminate frame has been written before returning.
    pub async fn close(mut self) {
        if !self.closed {
            self.closed = true;
            self.conn.close_stream(self.stream_id).await;
        }
    }
}

impl<Ev: DeserializeOwned> Stream for EventStream<Ev> {
    type Item = Result<Ev>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(Ok(rpc))) => Poll::Ready(Some(decode_event(&rpc))),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<Ev> Drop for EventStream<Ev> {
    fn drop(&mut self) {
        if !self.closed {
            self.closed = true;
            self.conn.remove_stream(self.stream_id);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let conn = self.conn.clone();
                let stream_id = self.stream_id;
                // Best-effort: tell the nucleus to close the stream.
                handle.spawn(async move {
                    conn.send_terminate(stream_id).await;
                });
            }
        }
    }
}

/// Decodes a JSON response payload. An empty payload is treated as an empty JSON object, so
/// response types whose fields are all optional deserialize correctly.
pub(crate) fn decode_payload<T: DeserializeOwned>(rpc: &RpcMessage) -> Result<T> {
    let bytes: &[u8] = if rpc.payload.is_empty() {
        b"{}"
    } else {
        &rpc.payload
    };
    serde_json::from_slice(bytes).map_err(Error::from)
}

/// Decodes a JSON event payload (no `Default` requirement).
pub(crate) fn decode_event<T: DeserializeOwned>(rpc: &RpcMessage) -> Result<T> {
    serde_json::from_slice(&rpc.payload).map_err(Error::from)
}
