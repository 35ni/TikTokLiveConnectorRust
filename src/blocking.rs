//! A synchronous client with a privately managed async runtime.
use crate::{
    CancellationToken, ConnectionOptions, ConnectionState, ConnectionStats, Error, Event, Result,
    RetryPolicy, TikTokLiveConnection,
};
use std::{
    future::Future,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    runtime::{Builder, Handle, Runtime},
    sync::broadcast,
};

struct ManagedRuntime {
    runtime: Option<Runtime>,
}
impl ManagedRuntime {
    fn run<F: Future>(&self, future: F) -> Result<F::Output> {
        ensure_blocking_context()?;
        Ok(self
            .runtime
            .as_ref()
            .expect("runtime exists until drop")
            .block_on(future))
    }
}
impl Drop for ManagedRuntime {
    fn drop(&mut self) {
        // Runtime owners and event receivers may be moved between threads.
        // Nonblocking shutdown also makes dropping from async contexts safe.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
fn ensure_blocking_context() -> Result<()> {
    if Handle::try_current().is_ok() {
        return Err(Error::Configuration("TikTokLiveClient is for synchronous code; use TikTokLiveConnection in an existing async runtime".into()));
    }
    Ok(())
}

fn managed_runtime() -> Result<Arc<ManagedRuntime>> {
    // Share a small worker pool across clients rather than creating threads
    // for every subscribed stream. A weak cache releases it when unused.
    static SHARED: Mutex<Weak<ManagedRuntime>> = Mutex::new(Weak::new());
    let mut shared = SHARED.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(runtime) = shared.upgrade() {
        return Ok(runtime);
    }
    let runtime = Arc::new(ManagedRuntime {
        runtime: Some(
            Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .thread_name("tiktok-live-connector-rust")
                .build()?,
        ),
    });
    *shared = Arc::downgrade(&runtime);
    Ok(runtime)
}

/// A client that owns its runtime. Use from an ordinary `fn main()` without
/// declaring Tokio as an application dependency. Async apps can instead use
/// [`TikTokLiveConnection`] directly.
///
/// ```no_run
/// use tiktok_live_connector_rust::{Event,TikTokLiveClient};
/// # fn example()->Result<(),tiktok_live_connector_rust::Error> {
/// let mut client=TikTokLiveClient::new("username")?;
/// let mut events=client.subscribe();
/// client.connect()?;
/// while let Some(event)=events.recv()? {
///     if matches!(event,Event::Disconnected {..}) {break;}
/// }
/// client.disconnect()?;
/// # Ok(()) }
/// ```
pub struct TikTokLiveClient {
    // Drop the connection (aborting its socket task) before the runtime owner.
    connection: TikTokLiveConnection,
    runtime: Arc<ManagedRuntime>,
}
impl TikTokLiveClient {
    pub fn new(username: impl AsRef<str>) -> Result<Self> {
        Self::with_options(username, ConnectionOptions::default())
    }
    pub fn with_options(username: impl AsRef<str>, options: ConnectionOptions) -> Result<Self> {
        ensure_blocking_context()?;
        let username = crate::protocol::validate_and_normalize_unique_id(username.as_ref())?;
        let runtime = managed_runtime()?;
        let connection = runtime.run(async { TikTokLiveConnection::new(username, options) })??;
        Ok(Self {
            connection,
            runtime,
        })
    }
    /// Subscribe before connecting to retain the initial message batch.
    pub fn subscribe(&self) -> EventReceiver {
        EventReceiver {
            receiver: self.connection.subscribe(),
            runtime: self.runtime.clone(),
            closed: false,
        }
    }
    pub fn connect(&mut self) -> Result<ConnectionState> {
        self.runtime.run(self.connection.connect(None))?
    }
    pub fn connect_to_room(&mut self, room_id: &str) -> Result<ConnectionState> {
        self.runtime.run(self.connection.connect(Some(room_id)))?
    }
    pub fn connect_with_cancellation(
        &mut self,
        room_id: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<ConnectionState> {
        self.runtime
            .run(self.connection.connect_with_cancellation(room_id, cancel))?
    }
    pub fn connect_with_retry(
        &mut self,
        room_id: Option<&str>,
        policy: &RetryPolicy,
        cancel: &CancellationToken,
    ) -> Result<ConnectionState> {
        self.runtime
            .run(self.connection.connect_with_retry(room_id, policy, cancel))?
    }
    /// Blocks while supervising; consume events on another ordinary thread.
    pub fn run_with_reconnect(
        &mut self,
        policy: &RetryPolicy,
        cancel: &CancellationToken,
    ) -> Result<()> {
        self.runtime
            .run(self.connection.run_with_reconnect(policy, cancel))?
    }
    pub fn disconnect(&mut self) -> Result<()> {
        self.runtime.run(self.connection.disconnect())?
    }
    pub fn unique_id(&self) -> &str {
        &self.connection.unique_id
    }
    pub fn is_connected(&self) -> bool {
        self.connection.is_connected()
    }
    pub fn is_connecting(&self) -> bool {
        self.connection.is_connecting()
    }
    pub fn room_id(&self) -> String {
        self.connection.room_id()
    }
    pub fn state(&self) -> ConnectionState {
        self.connection.state()
    }
    pub fn stats(&self) -> ConnectionStats {
        self.connection.stats()
    }
    pub fn options(&self) -> &ConnectionOptions {
        &self.connection.options
    }
    pub fn clear_replay_cache(&self) {
        self.connection.clear_replay_cache();
    }
    pub fn fetch_room_id(&mut self) -> Result<String> {
        self.runtime.run(self.connection.fetch_room_id())?
    }
    pub fn fetch_is_live(&self) -> Result<bool> {
        self.runtime.run(self.connection.fetch_is_live())?
    }
    pub fn fetch_room_info(&self) -> Result<serde_json::Value> {
        self.runtime.run(self.connection.fetch_room_info())?
    }
    pub fn fetch_available_gifts(&self) -> Result<serde_json::Value> {
        self.runtime.run(self.connection.fetch_available_gifts())?
    }
    pub fn fetch_gift_gallery(&self) -> Result<serde_json::Value> {
        self.runtime.run(self.connection.fetch_gift_gallery())?
    }
    pub fn send_message(&self, content: &str) -> Result<serde_json::Value> {
        self.runtime.run(self.connection.send_message(content))?
    }
    pub fn send_message_to_room(&self, content: &str, room_id: &str) -> Result<serde_json::Value> {
        self.runtime
            .run(self.connection.send_message_to_room(content, room_id))?
    }
    pub fn wait_until_live(&self, interval: Duration, cancel: &CancellationToken) -> Result<()> {
        self.runtime
            .run(self.connection.wait_until_live(interval, cancel))?
    }
    pub fn switch_rooms(&mut self, room_id: &str) -> Result<()> {
        self.runtime.run(self.connection.switch_rooms(room_id))?
    }
    pub fn send_bytes(&self, binary: Vec<u8>) -> Result<()> {
        self.runtime.run(self.connection.send_bytes(binary))?
    }
}

/// Blocking event receiver. Closed channels return `Ok(None)`. Lag is reported
/// as [`Error::EventLagged`], so callers can decide whether to continue.
pub struct EventReceiver {
    receiver: broadcast::Receiver<Event>,
    runtime: Arc<ManagedRuntime>,
    closed: bool,
}
impl EventReceiver {
    pub fn recv(&mut self) -> Result<Option<Event>> {
        if self.closed {
            return Ok(None);
        }
        let result = self.runtime.run(self.receiver.recv())?;
        self.translate(result)
    }
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Event>> {
        if self.closed {
            return Ok(None);
        }
        let result = self
            .runtime
            .run(async { tokio::time::timeout(timeout, self.receiver.recv()).await })?
            .map_err(|_| Error::EventReceiveTimeout)?;
        self.translate(result)
    }
    fn translate(
        &mut self,
        result: std::result::Result<Event, broadcast::error::RecvError>,
    ) -> Result<Option<Event>> {
        match result {
            Ok(event) => Ok(Some(event)),
            Err(broadcast::error::RecvError::Closed) => {
                self.closed = true;
                Ok(None)
            }
            Err(broadcast::error::RecvError::Lagged(missed)) => Err(Error::EventLagged { missed }),
        }
    }
}
impl Iterator for EventReceiver {
    type Item = Result<Event>;
    fn next(&mut self) -> Option<Self::Item> {
        self.recv().transpose()
    }
}
impl std::iter::FusedIterator for EventReceiver {}
