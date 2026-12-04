use crate::{
    Error, Result,
    config::{StringMap, WsConfig},
    protocol::{
        self, DecodedFrame, DeserializeConfig, HeartBeatMessage, WebcastImEnterRoomMessage,
        WebcastPushFrame,
    },
};
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Message as WsMessage, client::IntoClientRequest},
};

pub struct WebcastWebSocketClient {
    pub socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub config: WsConfig,
    pub room_id: String,
    pub sequence_id: i64,
    pub enter_unique_id: Option<i64>,
}

/// Transport factory for applications with custom proxy/TLS connection logic.
#[async_trait::async_trait]
pub trait WebSocketProvider: Send + Sync {
    async fn connect(&self, parameters: WebSocketConnectParams) -> Result<WebcastWebSocketClient>;
}

#[derive(Clone)]
pub struct WebSocketConnectParams {
    pub base_url: String,
    pub room_id: String,
    pub config: WsConfig,
    pub params: StringMap,
    pub headers: StringMap,
}
impl std::fmt::Debug for WebSocketConnectParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSocketConnectParams")
            .field("room_id", &self.room_id)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Default)]
pub struct DefaultWebSocketProvider;
#[async_trait::async_trait]
impl WebSocketProvider for DefaultWebSocketProvider {
    async fn connect(&self, p: WebSocketConnectParams) -> Result<WebcastWebSocketClient> {
        WebcastWebSocketClient::connect(&p.base_url, &p.room_id, p.config, p.params, p.headers)
            .await
    }
}
pub fn build_websocket_url(base: &str, config: &WsConfig, params: StringMap) -> Result<url::Url> {
    let mut url = url::Url::parse(base)?;
    if !matches!(url.scheme(), "ws" | "wss") {
        return Err(Error::Configuration(
            "WebSocket URL must use ws or wss".into(),
        ));
    }
    let mut merged = config.params.clone();
    merged.extend(params);
    url.query_pairs_mut().extend_pairs(merged);
    if !config.append_parameter.is_empty() {
        let query = format!(
            "{}&{}",
            url.query().unwrap_or(""),
            config.append_parameter.trim_start_matches('&')
        );
        url.set_query(Some(&query));
    }
    Ok(url)
}
impl WebcastWebSocketClient {
    pub async fn connect(
        base: &str,
        room_id: &str,
        config: WsConfig,
        params: StringMap,
        headers: StringMap,
    ) -> Result<Self> {
        let url = build_websocket_url(base, &config, params)?;
        let mut request = url.as_str().into_client_request()?;
        let mut merged = config.headers.clone();
        for (k, v) in headers {
            merged.retain(|key, _| !key.eq_ignore_ascii_case(&k));
            merged.insert(k, v);
        }
        for (k, v) in merged {
            let name =
                tokio_tungstenite::tungstenite::http::header::HeaderName::from_bytes(k.as_bytes())
                    .map_err(|e| Error::Configuration(e.to_string()))?;
            let mut value: tokio_tungstenite::tungstenite::http::HeaderValue = v.parse().map_err(
                |e: tokio_tungstenite::tungstenite::http::header::InvalidHeaderValue| {
                    Error::Configuration(e.to_string())
                },
            )?;
            if matches!(
                name.as_str(),
                "cookie" | "authorization" | "proxy-authorization" | "x-api-key"
            ) {
                value.set_sensitive(true);
            }
            request.headers_mut().insert(name, value);
        }
        let ws_config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
            .max_message_size(Some(config.max_message_size))
            .max_frame_size(Some(config.max_message_size));
        let (socket, _) = tokio::time::timeout(
            config.connect_timeout,
            tokio_tungstenite::connect_async_with_config(request, Some(ws_config), false),
        )
        .await
        .map_err(|_| Error::ConnectTimeout)??;
        Ok(Self {
            socket,
            config,
            room_id: room_id.into(),
            sequence_id: 1,
            enter_unique_id: None,
        })
    }
    pub async fn send_bytes(&mut self, bytes: Vec<u8>) -> Result<()> {
        tokio::time::timeout(
            self.config.connect_timeout,
            self.socket.send(WsMessage::Binary(bytes.into())),
        )
        .await
        .map_err(|_| Error::ConnectTimeout)??;
        Ok(())
    }
    pub async fn send_frame(&mut self, frame: WebcastPushFrame) -> Result<()> {
        self.send_bytes(frame.encode_to_vec()).await
    }
    pub async fn heartbeat(&mut self) -> Result<()> {
        let hb = HeartBeatMessage {
            room_id: parse_room_id(&self.room_id)?,
            send_packet_seq_id: self.sequence_id,
        };
        self.send_frame(protocol::create_base_webcast_push_frame(
            "hb",
            hb.encode_to_vec(),
        ))
        .await?;
        self.sequence_id = self.sequence_id.checked_add(1).unwrap_or(1);
        Ok(())
    }
    pub async fn switch_rooms(&mut self, room_id: &str) -> Result<()> {
        let id = parse_room_id(room_id)?;
        let unique = protocol::generate_unique_id();
        let enter = WebcastImEnterRoomMessage {
            room_id: id,
            live_id: 12,
            identity: "audience".into(),
            enter_unique_id: unique,
            filter_welcome_msg: "0".into(),
            ..Default::default()
        };
        self.send_frame(protocol::create_base_webcast_push_frame(
            "im_enter_room",
            enter.encode_to_vec(),
        ))
        .await?;
        self.sequence_id = 1;
        self.enter_unique_id = Some(unique);
        self.room_id = room_id.into();
        Ok(())
    }
    pub async fn acknowledge(&mut self, data: &DecodedFrame) -> Result<()> {
        if let Some(fetch) = &data.fetch_result
            && fetch.need_ack
            && data.frame.log_id != 0
            && !fetch.internal_ext.is_empty()
        {
            let mut frame = protocol::create_base_webcast_push_frame(
                "ack",
                fetch.internal_ext.as_bytes().to_vec(),
            );
            frame.log_id = data.frame.log_id;
            self.send_frame(frame).await?;
        }
        Ok(())
    }
    pub async fn next_message(&mut self) -> Option<Result<WsMessage>> {
        self.socket.next().await.map(|r| r.map_err(Into::into))
    }
    pub fn decode(&self, binary: &[u8], config: &DeserializeConfig) -> Result<DecodedFrame> {
        protocol::deserialize_websocket_message(binary, config)
    }
    pub async fn close(&mut self) -> Result<()> {
        self.socket.close(None).await?;
        Ok(())
    }
}
pub fn parse_room_id(value: &str) -> Result<i64> {
    value
        .parse::<i64>()
        .ok()
        .filter(|v| *v > 0)
        .ok_or_else(|| Error::request("roomId", "Expected a positive 64-bit room ID"))
}
