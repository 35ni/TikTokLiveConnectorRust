use crate::{
    Error, Result,
    config::{ClientPresets, WebConfig, WsConfig},
    cookie::CookieSession,
    events::{Event, WebcastEvent},
    protocol::{self, DeserializeConfig, ProtoMessageFetchResult},
    provider::{EulerProvider, SignRequest, SigningProvider},
    web::WebcastHttpClient,
    ws::WebcastWebSocketClient,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use tokio::{
    sync::{broadcast, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum ConnectState {
    #[default]
    Disconnected,
    Connecting,
    Connected,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ConnectionState {
    pub connect_state: ConnectState,
    pub room_id: String,
    pub room_info: Option<Value>,
    pub available_gifts: Option<Value>,
    pub stream_ended: bool,
}
impl ConnectionState {
    pub fn is_connected(&self) -> bool {
        self.connect_state == ConnectState::Connected
    }
    pub fn is_connecting(&self) -> bool {
        self.connect_state == ConnectState::Connecting
    }
}

#[derive(Clone)]
pub struct ConnectionOptions {
    /// Overall deadline covering discovery, signing, and the socket handshake.
    pub connect_timeout: Duration,
    /// Deadline covering command queueing, socket writes, and acknowledgement.
    pub command_timeout: Duration,
    pub deduplication: crate::DeduplicationConfig,
    pub event_options: crate::EventOptions,
    pub process_initial_data: bool,
    pub fetch_room_info_on_connect: bool,
    pub enable_extended_gift_info: bool,
    pub authenticate_ws: bool,
    pub use_mobile: bool,
    pub session: Option<CookieSession>,
    pub oauth_token: Option<String>,
    pub sign_api_key: Option<String>,
    pub provider: Option<Arc<dyn SigningProvider>>,
    pub ws_provider: Option<Arc<dyn crate::ws::WebSocketProvider>>,
    pub client_presets: ClientPresets,
    pub web_config: Option<WebConfig>,
    pub ws_config: Option<WsConfig>,
    pub deserialize_config: DeserializeConfig,
    pub country: Option<String>,
    pub event_capacity: usize,
    pub legacy: bool,
}
impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(60),
            command_timeout: Duration::from_secs(10),
            deduplication: Default::default(),
            event_options: Default::default(),
            process_initial_data: true,
            fetch_room_info_on_connect: true,
            enable_extended_gift_info: false,
            authenticate_ws: false,
            use_mobile: false,
            session: None,
            oauth_token: None,
            sign_api_key: None,
            provider: None,
            ws_provider: None,
            client_presets: Default::default(),
            web_config: None,
            ws_config: None,
            deserialize_config: Default::default(),
            country: None,
            event_capacity: 1024,
            legacy: false,
        }
    }
}
enum Command {
    Disconnect(oneshot::Sender<()>),
    Switch(String, oneshot::Sender<Result<()>>),
    Send(Vec<u8>, oneshot::Sender<Result<()>>),
}

/// Owns a background WebSocket task. Subscribe before connecting to retain initial events.
/// Slow subscribers receive broadcast::RecvError::Lagged, never silent message loss.
pub struct TikTokLiveConnection {
    pub unique_id: String,
    pub options: ConnectionOptions,
    pub web_client: WebcastHttpClient,
    state: Arc<RwLock<ConnectionState>>,
    events: broadcast::Sender<Event>,
    commands: Option<mpsc::Sender<Command>>,
    task: Option<JoinHandle<()>>,
    cancellation: CancellationToken,
    processor: Arc<Mutex<crate::MessageProcessor>>,
}
impl TikTokLiveConnection {
    pub fn new(unique_id: impl AsRef<str>, options: ConnectionOptions) -> Result<Self> {
        let unique_id = protocol::validate_and_normalize_unique_id(unique_id.as_ref())?;
        if options.event_capacity == 0 || options.event_capacity > 1_048_576 {
            return Err(Error::Configuration(
                "event_capacity must be between 1 and 1048576".into(),
            ));
        }
        let provider = options.provider.clone().unwrap_or_else(|| {
            let mut euler = EulerProvider::default();
            if options.sign_api_key.is_some() {
                euler.api_key = options.sign_api_key.clone();
            }
            Arc::new(euler)
        });
        let mut web_client = WebcastHttpClient::new(
            options
                .web_config
                .clone()
                .unwrap_or_else(|| WebConfig::from_presets(&options.client_presets)),
            provider,
        )?;
        if let Some(session) = &options.session {
            web_client
                .cookie_jar
                .write()
                .unwrap()
                .set_session_bundle(session);
        }
        web_client.oauth_token = options.oauth_token.clone();
        if options.connect_timeout.is_zero() || options.command_timeout.is_zero() {
            return Err(Error::Configuration(
                "Connection and command timeouts must be positive".into(),
            ));
        }
        let (events, _) = broadcast::channel(options.event_capacity);
        let state = Arc::new(RwLock::new(ConnectionState::default()));
        web_client.attach_state(state.clone());
        Ok(Self {
            unique_id,
            options,
            web_client,
            state,
            events,
            commands: None,
            task: None,
            cancellation: CancellationToken::new(),
            processor: Arc::new(Mutex::new(crate::MessageProcessor::default())),
        })
    }
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }
    pub fn state(&self) -> ConnectionState {
        self.state.read().unwrap().clone()
    }
    pub fn is_connected(&self) -> bool {
        self.state.read().unwrap().is_connected()
    }
    pub fn is_connecting(&self) -> bool {
        self.state.read().unwrap().is_connecting()
    }
    pub fn room_id(&self) -> String {
        self.state.read().unwrap().room_id.clone()
    }
    pub fn stats(&self) -> crate::ConnectionStats {
        self.processor.lock().unwrap().stats()
    }
    /// Clear replay history deliberately, for example when replaying a capture.
    pub fn clear_replay_cache(&self) {
        self.processor.lock().unwrap().clear_cache();
    }
    pub fn api_client(&self) -> &Arc<dyn SigningProvider> {
        &self.web_client.provider
    }
    pub async fn fetch_room_id(&mut self) -> Result<String> {
        let room_id = self.web_client.fetch_room_id(&self.unique_id).await?;
        self.web_client.set_room_id(&room_id);
        self.state.write().unwrap().room_id = room_id.clone();
        Ok(room_id)
    }
    pub async fn fetch_is_live(&self) -> Result<bool> {
        self.web_client.fetch_is_live(&self.unique_id).await
    }
    pub async fn fetch_room_info(&self) -> Result<Value> {
        self.web_client.fetch_room_info(Some(&self.room_id())).await
    }
    pub async fn fetch_available_gifts(&self) -> Result<Value> {
        self.web_client
            .fetch_room_gifts(Some(&self.room_id()))
            .await
    }
    pub async fn fetch_room_info_from_provider(&self) -> Result<Value> {
        self.api_client().fetch_room_info(&self.unique_id).await
    }
    pub async fn fetch_room_gifts_from_provider(&self) -> Result<Value> {
        self.api_client().fetch_room_gifts(&self.room_id()).await
    }
    pub async fn fetch_gift_gallery(&self) -> Result<Value> {
        self.api_client()
            .fetch_gift_gallery(&self.unique_id, self.web_client.auth_context())
            .await
    }
    pub async fn send_message(&self, content: &str) -> Result<Value> {
        self.api_client()
            .send_room_chat(&self.room_id(), content, self.web_client.auth_context())
            .await
    }
    pub async fn send_room_chat(&self, content: &str) -> Result<Value> {
        self.send_message(content).await
    }
    /// Send to an explicit room, including before opening a WebSocket.
    pub async fn send_message_to_room(&self, content: &str, room_id: &str) -> Result<Value> {
        self.api_client()
            .send_room_chat(room_id, content, self.web_client.auth_context())
            .await
    }
    pub async fn wait_until_live(
        &self,
        interval: Duration,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        loop {
            tokio::select! {
                biased;
                _=cancellation.cancelled()=>return Err(Error::Cancelled),
                result=self.fetch_is_live()=>if result? {return Ok(());}
            }
            tokio::select! { _=cancellation.cancelled()=>return Err(Error::Cancelled), _=tokio::time::sleep(interval.max(Duration::from_secs(30)))=>{} }
        }
    }
    pub async fn connect(&mut self, room_id: Option<&str>) -> Result<ConnectionState> {
        self.connect_with_cancellation(room_id, &CancellationToken::new())
            .await
    }
    /// Connect with a total deadline and cancellation of discovery/signing too.
    pub async fn connect_with_cancellation(
        &mut self,
        room_id: Option<&str>,
        cancellation: &CancellationToken,
    ) -> Result<ConnectionState> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.options.connect_timeout.is_zero() || self.options.command_timeout.is_zero() {
            return Err(Error::Configuration(
                "Connection and command timeouts must be positive".into(),
            ));
        }
        let connect_state = self.state.read().unwrap().connect_state;
        match connect_state {
            ConnectState::Connected => return Err(Error::AlreadyConnected),
            ConnectState::Connecting => return Err(Error::AlreadyConnecting),
            ConnectState::Disconnected => {}
        }
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        // Retain bounded history across reconnects to the same room. The room
        // is part of each cache key; initial and socket batches share the cache.
        for key in ["cursor", "internal_ext"] {
            self.web_client
                .client_params
                .insert(key.into(), String::new());
        }
        self.state.write().unwrap().connect_state = ConnectState::Connecting;
        self.processor.lock().unwrap().stats.connection_attempts += 1;
        self.state.write().unwrap().stream_ended = false;
        let mut guard = ConnectGuard {
            state: self.state.clone(),
            armed: true,
        };
        let result = tokio::select! {
            biased;
            _=cancellation.cancelled()=>Err(Error::Cancelled),
            result=tokio::time::timeout(self.options.connect_timeout,self.connect_inner(room_id))=>result.unwrap_or(Err(Error::ConnectTimeout)),
        };
        if let Err(error) = result {
            self.reset();
            let _ = self.events.send(Event::Error {
                info: "Error while connecting".into(),
                error: Arc::new(Error::response("connect", error.to_string())),
            });
            return Err(error);
        }
        guard.armed = false;
        Ok(self.state())
    }
    async fn connect_inner(&mut self, room_id: Option<&str>) -> Result<()> {
        if self.options.use_mobile && !self.options.authenticate_ws {
            return Err(Error::AuthenticatedWebSocket(
                "Mobile WebSocket requires authenticate_ws=true".into(),
            ));
        }
        if self.options.authenticate_ws
            && self
                .web_client
                .cookie_jar
                .read()
                .unwrap()
                .get_session_bundle()
                .is_none()
        {
            return Err(Error::AuthenticatedWebSocket(
                "A cookie session with sessionId and ttTargetIdc is required".into(),
            ));
        }
        let room_id = match room_id.filter(|id| !id.is_empty()) {
            Some(id) => id.to_string(),
            None => {
                if self.room_id().is_empty() {
                    self.fetch_room_id().await?
                } else {
                    self.room_id()
                }
            }
        };
        crate::ws::parse_room_id(&room_id)?;
        self.web_client.set_room_id(&room_id);
        self.state.write().unwrap().room_id = room_id.clone();
        if self.options.fetch_room_info_on_connect {
            let info = self.fetch_room_info().await?;
            if info.pointer("/data/status").and_then(Value::as_i64) == Some(4) {
                return Err(Error::UserOffline);
            }
            self.state.write().unwrap().room_info = Some(info);
        }
        if self.options.enable_extended_gift_info {
            let gifts = self.fetch_available_gifts().await?;
            self.state.write().unwrap().available_gifts = Some(gifts);
        }
        let response = self
            .api_client()
            .fetch_signed_websocket(SignRequest {
                room_id: room_id.clone(),
                cursor: self
                    .web_client
                    .client_params
                    .get("cursor")
                    .cloned()
                    .unwrap_or_default(),
                user_agent: self
                    .web_client
                    .client_headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("user-agent"))
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default(),
                authenticate_ws: self.options.authenticate_ws,
                use_mobile: self.options.use_mobile,
                country: self.options.country.clone(),
                auth: self.web_client.auth_context(),
            })
            .await?;
        self.web_client
            .cookie_jar
            .write()
            .unwrap()
            .process_set_cookie_header(&response.cookie_header);
        let room_id = response
            .room_id
            .filter(|id| !id.is_empty())
            .unwrap_or(room_id);
        crate::ws::parse_room_id(&room_id)?;
        self.web_client.set_room_id(&room_id);
        self.state.write().unwrap().room_id = room_id.clone();
        let fetch = response.fetch_result;
        if self.options.process_initial_data
            && self.processor.lock().unwrap().process(
                &fetch,
                &self.events,
                &self.state,
                &self.options,
            )
        {
            return Err(Error::UserOffline);
        }
        if fetch.cursor.is_empty() {
            return Err(Error::response(
                "fetchSignedWebSocket",
                "Missing cursor in initial fetch response",
            ));
        }
        self.web_client
            .client_params
            .insert("cursor".into(), fetch.cursor.clone());
        self.web_client
            .client_params
            .insert("internal_ext".into(), fetch.internal_ext.clone());
        let mut params = crate::config::StringMap::from([
            ("compress".into(), "gzip".into()),
            ("room_id".into(), room_id.clone()),
            ("internal_ext".into(), fetch.internal_ext),
            ("cursor".into(), fetch.cursor),
        ]);
        params.extend(
            fetch
                .route_params
                .into_iter()
                .filter(|(_, v)| !v.is_empty()),
        );
        let cookie = if self.options.authenticate_ws {
            self.web_client.cookie_jar.read().unwrap().cookie_string()
        } else {
            self.web_client
                .cookie_jar
                .read()
                .unwrap()
                .anonymous_cookie_string()
        };
        let config = self
            .options
            .ws_config
            .clone()
            .unwrap_or_else(|| WsConfig::from_presets(&self.options.client_presets));
        if config.ping_interval.is_zero() {
            return Err(Error::Configuration(
                "ping_interval must be positive".into(),
            ));
        }
        if config.connect_timeout.is_zero()
            || config.disconnect_timeout.is_zero()
            || config.max_message_size == 0
        {
            return Err(Error::Configuration(
                "WebSocket timeouts and message size must be positive".into(),
            ));
        }
        let ws_provider = self
            .options
            .ws_provider
            .clone()
            .unwrap_or_else(|| Arc::new(crate::ws::DefaultWebSocketProvider));
        let mut ws = ws_provider
            .connect(crate::ws::WebSocketConnectParams {
                base_url: fetch.push_server,
                room_id: room_id.clone(),
                config,
                params,
                headers: [("Cookie".into(), cookie)].into(),
            })
            .await?;
        ws.switch_rooms(&room_id).await?;
        let _ = self.events.send(Event::WebsocketConnected);
        self.state.write().unwrap().connect_state = ConnectState::Connected;
        let _ = self.events.send(Event::Connected(self.state()));
        let (tx, rx) = mpsc::channel(16);
        self.commands = Some(tx);
        self.cancellation = CancellationToken::new();
        let guard = SocketStateGuard {
            state: self.state.clone(),
            events: self.events.clone(),
            completed: false,
        };
        self.task = Some(tokio::spawn(run_socket(
            ws,
            rx,
            SocketContext {
                events: self.events.clone(),
                state: self.state.clone(),
                options: self.options.clone(),
                cancel: self.cancellation.clone(),
                processor: self.processor.clone(),
            },
            guard,
        )));
        Ok(())
    }
    fn reset(&mut self) {
        *self.state.write().unwrap() = ConnectionState::default();
        for key in ["cursor", "room_id", "internal_ext"] {
            self.web_client
                .client_params
                .insert(key.into(), String::new());
        }
        self.commands = None;
    }
    pub async fn disconnect(&mut self) -> Result<()> {
        let timeout = self
            .options
            .ws_config
            .as_ref()
            .map(|v| v.disconnect_timeout)
            .unwrap_or_else(|| crate::config::env_duration("WS_DISCONNECT_TIMEOUT_MS", 2000));
        if let Some(commands) = self.commands.take() {
            let (tx, rx) = oneshot::channel();
            let _ = tokio::time::timeout(timeout, async {
                if commands.send(Command::Disconnect(tx)).await.is_ok() {
                    let _ = rx.await;
                }
            })
            .await;
        }
        self.cancellation.cancel();
        if let Some(task) = self.task.take() {
            if !task.is_finished() {
                task.abort();
            }
            let _ = task.await;
        }
        let still_connected = self.is_connected();
        self.reset();
        if still_connected {
            let _ = self.events.send(Event::Disconnected {
                code: 1000,
                reason: "Disconnect timeout; socket task stopped".into(),
            });
        }
        Ok(())
    }
    pub async fn switch_rooms(&mut self, room_id: &str) -> Result<()> {
        if !self.is_connected() {
            return Err(Error::NotConnected);
        }
        crate::ws::parse_room_id(room_id)?;
        let (tx, rx) = oneshot::channel();
        let result = tokio::time::timeout(self.options.command_timeout, async {
            self.commands
                .as_ref()
                .ok_or(Error::NotConnected)?
                .send(Command::Switch(room_id.into(), tx))
                .await
                .map_err(|_| Error::NotConnected)?;
            rx.await.map_err(|_| Error::NotConnected)?
        })
        .await;
        match result {
            Ok(result) => result?,
            Err(_) => {
                self.abort_socket_task();
                return Err(Error::CommandTimeout);
            }
        }
        self.web_client.set_room_id(room_id);
        self.state.write().unwrap().room_id = room_id.into();
        Ok(())
    }
    pub async fn send_bytes(&self, binary: Vec<u8>) -> Result<()> {
        if !self.is_connected() {
            return Err(Error::NotConnected);
        }
        let (tx, rx) = oneshot::channel();
        let result = tokio::time::timeout(self.options.command_timeout, async {
            self.commands
                .as_ref()
                .ok_or(Error::NotConnected)?
                .send(Command::Send(binary, tx))
                .await
                .map_err(|_| Error::NotConnected)?;
            rx.await.map_err(|_| Error::NotConnected)?
        })
        .await;
        match result {
            Ok(result) => result,
            Err(_) => {
                self.abort_socket_task();
                Err(Error::CommandTimeout)
            }
        }
    }
    fn abort_socket_task(&self) {
        self.cancellation.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
        *self.state.write().unwrap() = ConnectionState::default();
    }
}
impl Drop for TikTokLiveConnection {
    fn drop(&mut self) {
        self.cancellation.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
struct ConnectGuard {
    state: Arc<RwLock<ConnectionState>>,
    armed: bool,
}
impl Drop for ConnectGuard {
    fn drop(&mut self) {
        if self.armed {
            *self.state.write().unwrap() = ConnectionState::default();
        }
    }
}

struct SocketContext {
    events: broadcast::Sender<Event>,
    state: Arc<RwLock<ConnectionState>>,
    options: ConnectionOptions,
    cancel: CancellationToken,
    processor: Arc<Mutex<crate::MessageProcessor>>,
}
async fn run_socket(
    mut ws: WebcastWebSocketClient,
    mut commands: mpsc::Receiver<Command>,
    context: SocketContext,
    mut guard: SocketStateGuard,
) {
    let SocketContext {
        events,
        state,
        options,
        cancel,
        processor,
    } = context;
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + ws.config.ping_interval,
        ws.config.ping_interval,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut code = 1000;
    let mut reason = String::new();
    let mut disconnect_reply = None;
    loop {
        let result: Result<bool> = tokio::select! {
            biased;
            _=cancel.cancelled()=>Ok(true),
            command=commands.recv()=>match command {
                Some(Command::Disconnect(reply))=> {disconnect_reply=Some(reply); Ok(true)},
                Some(Command::Switch(room,reply))=> {
                    let result=ws.switch_rooms(&room).await;
                    if result.is_ok() {let mut s=state.write().unwrap();s.room_id=room;s.room_info=None;s.available_gifts=None;processor.lock().unwrap().clear_cache();}
                    let _=reply.send(result); heartbeat.reset(); Ok(false)
                },
                Some(Command::Send(bytes,reply))=>{
                    let result=ws.send_bytes(bytes).await;
                    let failure=result.as_ref().err().map(ToString::to_string);
                    let _=reply.send(result);
                    if let Some(message)=failure {Err(Error::response("socketWrite",message))} else {Ok(false)}
                },
                None=>Ok(true),
            },
            _=heartbeat.tick()=>ws.heartbeat().await.map(|_|false),
            message=ws.next_message()=>match message {
                None=>{code=1006;reason="WebSocket ended without close frame".into();Ok(true)},
                Some(Err(e))=>Err(e),
                Some(Ok(Message::Close(close)))=>{if let Some(close)=close {code=close.code.into();reason=close.reason.to_string();}Ok(true)},
                Some(Ok(Message::Binary(binary)))=>handle_binary(&mut ws,&binary,&events,&state,&options,&processor).await,
                Some(Ok(Message::Ping(_)))=>{use futures_util::SinkExt;tokio::time::timeout(options.command_timeout,ws.socket.flush()).await.map_err(|_|Error::CommandTimeout).and_then(|result|result.map(|_|false).map_err(Into::into))},
                _=>Ok(false),
            }
        };
        match result {
            Ok(true) => break,
            Ok(false) => {}
            Err(error) => {
                code = 1006;
                reason = error.to_string();
                let _ = events.send(Event::Error {
                    info: "WebSocket error".into(),
                    error: Arc::new(error),
                });
                break;
            }
        }
    }
    let _ = tokio::time::timeout(ws.config.disconnect_timeout, ws.close()).await;
    {
        let mut state = state.write().unwrap();
        let stream_ended = state.stream_ended;
        *state = ConnectionState {
            stream_ended,
            ..Default::default()
        };
    }
    let _ = events.send(Event::Disconnected { code, reason });
    guard.completed = true;
    if let Some(reply) = disconnect_reply {
        let _ = reply.send(());
    }
}
struct SocketStateGuard {
    state: Arc<RwLock<ConnectionState>>,
    events: broadcast::Sender<Event>,
    completed: bool,
}
impl Drop for SocketStateGuard {
    fn drop(&mut self) {
        if !self.completed {
            *self.state.write().unwrap_or_else(|e| e.into_inner()) = ConnectionState::default();
            let _ = self.events.send(Event::Disconnected {
                code: 1006,
                reason: "Socket task stopped before completing shutdown".into(),
            });
        }
    }
}
async fn handle_binary(
    ws: &mut WebcastWebSocketClient,
    binary: &[u8],
    events: &broadcast::Sender<Event>,
    state: &Arc<RwLock<ConnectionState>>,
    options: &ConnectionOptions,
    processor: &Arc<Mutex<crate::MessageProcessor>>,
) -> Result<bool> {
    {
        let mut processor = processor.lock().unwrap();
        processor.stats.frames_received += 1;
        processor.stats.bytes_received += binary.len() as u64;
    }
    if options.event_options.websocket_data {
        let _ = events.send(Event::WebsocketData(binary.to_vec()));
    }
    match ws.decode(binary, &options.deserialize_config) {
        Ok(frame) => {
            ws.acknowledge(&frame).await?;
            if frame.frame.payload_type == "im_enter_room_resp" {
                let data = protocol::deserialize_message("WebcastPushFrame", binary)?;
                let _ = events.send(Event::EnterRoom(data));
            }
            Ok(frame.fetch_result.as_ref().is_some_and(|fetch| {
                processor
                    .lock()
                    .unwrap()
                    .process(fetch, events, state, options)
            }))
        }
        Err(error) => {
            processor.lock().unwrap().stats.decode_errors += 1;
            let _ = events.send(Event::Error {
                info: "WebSocket message decoding failed".into(),
                error: Arc::new(error),
            });
            Ok(false)
        }
    }
}

/// Returns true when a stream-end control message requests disconnection.
pub fn process_fetch_result(
    fetch: &ProtoMessageFetchResult,
    events: &broadcast::Sender<Event>,
    state: &Arc<RwLock<ConnectionState>>,
    options: &ConnectionOptions,
) -> bool {
    crate::MessageProcessor::default().process(fetch, events, state, options)
}
pub(crate) fn process_fetch_result_with_processor(
    fetch: &ProtoMessageFetchResult,
    events: &broadcast::Sender<Event>,
    state: &Arc<RwLock<ConnectionState>>,
    options: &ConnectionOptions,
    processor: &mut crate::MessageProcessor,
) -> bool {
    let mut ended = false;
    for message in &fetch.messages {
        processor.stats.messages_received += 1;
        if options.event_options.raw_data {
            let _ = events.send(Event::RawData {
                method: message.method.clone(),
                binary: message.payload.clone(),
            });
        }
        // Transport shutdown must still work when the consumer filters events.
        if !options.deserialize_config.includes(&message.method)
            && message.method != "WebcastControlMessage"
        {
            processor.stats.filtered_messages += 1;
            continue;
        }
        let mut data = match protocol::deserialize_message_with_config(
            &message.method,
            &message.payload,
            &options.deserialize_config,
        ) {
            Ok(data) => data,
            Err(Error::InvalidSchemaName(_)) => {
                processor.stats.unknown_messages += 1;
                continue;
            }
            Err(error) => {
                processor.stats.decode_errors += 1;
                let _ = events.send(Event::Error {
                    info: format!("Failed to decode {}", message.method),
                    error: Arc::new(error),
                });
                continue;
            }
        };
        let active_room = state.read().unwrap().room_id.clone();
        let message_room = data
            .pointer("/common/roomId")
            .map(scalar_id)
            .unwrap_or_default();
        if !active_room.is_empty()
            && !message_room.is_empty()
            && message_room != "0"
            && active_room != message_room
        {
            processor.stats.wrong_room_messages += 1;
            continue;
        }
        let id = if message.msg_id != 0 {
            message.msg_id.to_string()
        } else {
            data.pointer("/common/msgId")
                .map(scalar_id)
                .unwrap_or_default()
        };
        if processor.is_duplicate(
            &options.deduplication,
            &active_room,
            &message.method,
            &id,
            &message.payload,
        ) {
            processor.stats.duplicates_suppressed += 1;
            continue;
        }
        if message.method == "WebcastGiftMessage"
            && let Some(gifts) = state
                .read()
                .unwrap()
                .available_gifts
                .as_ref()
                .and_then(Value::as_array)
            && let Some(gift) = gifts
                .iter()
                .find(|v| scalar_id(&v["id"]) == scalar_id(&data["giftId"]))
        {
            data["extendedGiftInfo"] = gift.clone();
        }
        let mapped = classify_message(&message.method, &data);
        if !options.deserialize_config.includes(&message.method) {
            processor.stats.filtered_messages += 1;
            if mapped.contains(&WebcastEvent::StreamEnd) {
                ended = true;
                state.write().unwrap().stream_ended = true;
                let _ = events.send(Event::Webcast {
                    event: WebcastEvent::StreamEnd,
                    data: json!({"action":data["action"]}),
                });
            }
            continue;
        }
        processor.stats.messages_emitted += 1;
        if options.legacy {
            data = crate::legacy::simplify_object(&message.method, data);
        }
        if options.event_options.decoded_data {
            let _ = events.send(Event::DecodedData {
                method: message.method.clone(),
                data: data.clone(),
                binary: message.payload.clone(),
            });
        }
        let event_count = mapped.len();
        for (index, event) in mapped.into_iter().enumerate() {
            if event == WebcastEvent::StreamEnd {
                ended = true;
                state.write().unwrap().stream_ended = true;
                let _ = events.send(Event::Webcast {
                    event,
                    data: json!({"action":data["action"]}),
                });
            } else {
                let _ = events.send(Event::Webcast {
                    event,
                    data: if index + 1 == event_count {
                        std::mem::take(&mut data)
                    } else {
                        data.clone()
                    },
                });
            }
        }
    }
    ended
}
fn scalar_id(v: &Value) -> String {
    v.as_str()
        .map(str::to_string)
        .unwrap_or_else(|| v.to_string())
}
pub fn classify_message(method: &str, data: &Value) -> Vec<WebcastEvent> {
    use WebcastEvent::*;
    let mut result = vec![];
    match method {
        "WebcastSocialMessage" => {
            let key = data
                .pointer("/common/displayText/key")
                .and_then(Value::as_str)
                .unwrap_or("");
            result.push(if key.contains("follow") {
                Follow
            } else if key.contains("share") {
                Share
            } else {
                Social
            });
        }
        "WebcastControlMessage" => {
            result.push(ControlMessage);
            if matches!(data["action"].as_i64(), Some(3 | 4)) {
                result.push(StreamEnd);
            }
        }
        "WebcastBarrageMessage" => {
            let keys = ["/content/key", "/commonBarrageContent/key"].map(|p| {
                data.pointer(p)
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_lowercase()
            });
            if keys
                .iter()
                .any(|k| k.contains("ttlive_superfan_commentnotif_superfanjoined"))
            {
                result.push(SuperFanJoin);
            } else if keys.iter().any(|k| k.contains("ttlive_superfan")) {
                result.push(SuperFan);
            }
            result.push(Barrage);
        }
        "WebcastEnvelopeMessage" => {
            if data
                .pointer("/common/displayText/key")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_lowercase()
                .contains("ttlive_superfanbox")
                || data
                    .pointer("/envelopeInfo/businessType")
                    .and_then(Value::as_i64)
                    == Some(19)
            {
                result.push(SuperFanBox);
            }
            result.push(Envelope);
        }
        _ => {
            if let Some(event) = WebcastEvent::from_method(method) {
                result.push(event);
            }
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn queued_commands_have_deadlines_and_invalidate_the_connection_on_timeout() {
        for switch in [false, true] {
            let mut client = TikTokLiveConnection::new(
                "user",
                ConnectionOptions {
                    command_timeout: Duration::from_millis(10),
                    ..Default::default()
                },
            )
            .unwrap();
            let (sender, _receiver) = mpsc::channel(1);
            client.commands = Some(sender);
            client.state.write().unwrap().connect_state = ConnectState::Connected;
            let result = if switch {
                client.switch_rooms("123").await
            } else {
                client.send_bytes(vec![1]).await
            };
            assert!(matches!(result, Err(Error::CommandTimeout)));
            assert!(!client.is_connected());
            assert!(matches!(
                client.send_bytes(vec![2]).await,
                Err(Error::NotConnected)
            ));
        }
    }
}
