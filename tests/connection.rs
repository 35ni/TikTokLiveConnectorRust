use futures_util::{SinkExt, StreamExt};
use prost::Message;
use serde_json::json;
use std::{
    io::Write,
    sync::{Arc, Mutex},
    time::Duration,
};
use tiktok_live_connector_rust::{
    ConnectionOptions, Error, EulerProvider, Event, TikTokLiveConnection, WebcastEvent,
    config::{WebConfig, WsConfig},
    protocol::*,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

async fn next_event(rx: &mut tokio::sync::broadcast::Receiver<Event>, name: &str) -> Event {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = rx.recv().await.unwrap();
            if event.name() == name {
                return event;
            }
        }
    })
    .await
    .unwrap()
}
fn options(server: &MockServer) -> ConnectionOptions {
    ConnectionOptions {
        fetch_room_info_on_connect: false,
        provider: Some(Arc::new(EulerProvider {
            base_url: server.uri(),
            ..Default::default()
        })),
        ..Default::default()
    }
}
async fn signer(server: &MockServer, fetch: ProtoMessageFetchResult) {
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-set-tt-cookie", "sessionid=provider-secret; Path=/")
                .set_body_bytes(fetch.encode_to_vec()),
        )
        .mount(server)
        .await;
}
#[tokio::test]
async fn websocket_enter_gzip_ack_heartbeat_switch_and_disconnect() {
    let server = MockServer::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handshake = Arc::new(Mutex::new(None));
    let seen = handshake.clone();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let ws_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut socket=tokio_tungstenite::accept_hdr_async(tcp,move |request:&tokio_tungstenite::tungstenite::handshake::server::Request,response:tokio_tungstenite::tungstenite::handshake::server::Response| {
            *seen.lock().unwrap()=Some((request.uri().to_string(),request.headers().get("Cookie").and_then(|v|v.to_str().ok()).unwrap_or("").to_string()));Ok(response)
        }).await.unwrap();
        let first = socket.next().await.unwrap().unwrap().into_data();
        let frame = WebcastPushFrame::decode(first).unwrap();
        assert_eq!(frame.payload_type, "im_enter_room");
        let enter = WebcastImEnterRoomMessage::decode(frame.payload.as_slice()).unwrap();
        assert_eq!(enter.room_id, 123);
        assert!(enter.enter_unique_id > 0);
        let fetch = ProtoMessageFetchResult {
            messages: vec![BaseProtoMessage {
                method: "WebcastChatMessage".into(),
                payload: serialize_message(
                    "WebcastChatMessage",
                    &json!({"content":"hello","user":{"idStr":"7123456789012345001"}}),
                )
                .unwrap(),
                ..Default::default()
            }],
            need_ack: true,
            internal_ext: "ack-data".into(),
            ..Default::default()
        };
        let mut zip = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
        zip.write_all(&fetch.encode_to_vec()).unwrap();
        let mut frame = create_base_webcast_push_frame("msg", zip.finish().unwrap());
        frame.log_id = 987;
        socket
            .send(WsMessage::Binary(frame.encode_to_vec().into()))
            .await
            .unwrap();
        let mut ack = false;
        let mut heartbeat = false;
        while !ack || !heartbeat {
            let binary = socket.next().await.unwrap().unwrap().into_data();
            let frame = WebcastPushFrame::decode(binary).unwrap();
            match frame.payload_type.as_str() {
                "ack" => {
                    ack = true;
                    assert_eq!(frame.log_id, 987);
                    assert_eq!(frame.payload, b"ack-data");
                }
                "hb" => {
                    heartbeat = true;
                    let hb = HeartBeatMessage::decode(frame.payload.as_slice()).unwrap();
                    assert_eq!(hb.room_id, 123);
                    assert_eq!(hb.send_packet_seq_id, 1);
                }
                _ => panic!("Unexpected frame {}", frame.payload_type),
            }
        }
        ready_tx.send(()).unwrap();
        loop {
            let frame = socket.next().await.unwrap().unwrap();
            match frame {
                WsMessage::Binary(binary) => {
                    let frame = WebcastPushFrame::decode(binary).unwrap();
                    if frame.payload_type == "im_enter_room" {
                        let enter =
                            WebcastImEnterRoomMessage::decode(frame.payload.as_slice()).unwrap();
                        assert_eq!(enter.room_id, 456);
                        assert_ne!(enter.enter_unique_id, 0);
                    }
                }
                WsMessage::Close(_) => {
                    socket.flush().await.unwrap();
                    break;
                }
                _ => {}
            }
        }
    });
    signer(
        &server,
        ProtoMessageFetchResult {
            cursor: "cursor".into(),
            internal_ext: "initial".into(),
            push_server: format!("ws://{address}/?signed=value"),
            route_params: [("custom".into(), "route".into())].into(),
            ..Default::default()
        },
    )
    .await;
    let mut opts = options(&server);
    opts.ws_config = Some(WsConfig {
        ping_interval: Duration::from_millis(20),
        ..Default::default()
    });
    let mut client = TikTokLiveConnection::new("@user", opts).unwrap();
    let mut rx = client.subscribe();
    assert!(client.connect(Some("123")).await.unwrap().is_connected());
    assert!(matches!(
        client.connect(None).await,
        Err(Error::AlreadyConnected)
    ));
    if let Event::Webcast {
        event: WebcastEvent::Chat,
        data,
    } = next_event(&mut rx, "chat").await
    {
        assert_eq!(data["content"], "hello");
        assert_eq!(data["user"]["idStr"], "7123456789012345001");
    } else {
        panic!("chat event");
    }
    tokio::time::timeout(Duration::from_secs(5), ready_rx)
        .await
        .unwrap()
        .unwrap();
    client.switch_rooms("456").await.unwrap();
    assert_eq!(client.room_id(), "456");
    client.disconnect().await.unwrap();
    assert!(!client.is_connected());
    assert!(client.room_id().is_empty());
    next_event(&mut rx, "disconnected").await;
    tokio::time::timeout(Duration::from_secs(5), ws_task)
        .await
        .unwrap()
        .unwrap();
    let seen = handshake.lock().unwrap();
    let (url, cookie) = seen.as_ref().unwrap();
    assert!(url.contains("signed=value"));
    assert!(url.contains("custom=route"));
    assert_eq!(url.matches("version_code=").count(), 3); // update_version_code plus both version_code params
    assert!(!cookie.contains("provider-secret"));
    assert!(!cookie.contains("sessionid"));
}
#[tokio::test]
async fn failed_connect_resets_state_and_can_retry() {
    let server = MockServer::start().await;
    signer(&server, ProtoMessageFetchResult::default()).await;
    let mut client = TikTokLiveConnection::new("user", options(&server)).unwrap();
    assert!(
        client
            .connect(Some("123"))
            .await
            .unwrap_err()
            .to_string()
            .contains("Missing cursor")
    );
    assert!(!client.is_connecting());
    assert!(client.room_id().is_empty());
    assert_eq!(client.web_client.room_id(), "");
    assert!(
        client
            .connect(Some("123"))
            .await
            .unwrap_err()
            .to_string()
            .contains("Missing cursor")
    );
}
#[tokio::test]
async fn websocket_handshake_timeout_cleans_connection_state() {
    let server = MockServer::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let hold = tokio::spawn(async move {
        let (_tcp, _) = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
    });
    signer(
        &server,
        ProtoMessageFetchResult {
            cursor: "cursor".into(),
            push_server: format!("ws://{address}/"),
            ..Default::default()
        },
    )
    .await;
    let mut opts = options(&server);
    opts.ws_config = Some(WsConfig {
        connect_timeout: Duration::from_millis(50),
        ..Default::default()
    });
    let mut client = TikTokLiveConnection::new("user", opts).unwrap();
    assert!(matches!(
        client.connect(Some("123")).await,
        Err(Error::ConnectTimeout)
    ));
    assert!(!client.is_connecting());
    hold.abort();
}
#[tokio::test]
async fn offline_mobile_auth_and_cancelled_wait_fail_cleanly() {
    let server = MockServer::start().await;
    Mock::given(path("/webcast/room/info/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":{"status":4}})))
        .mount(&server)
        .await;
    let mut opts = options(&server);
    opts.fetch_room_info_on_connect = true;
    opts.web_config = Some(WebConfig {
        webcast_base: server.uri(),
        ..Default::default()
    });
    let mut client = TikTokLiveConnection::new("user", opts).unwrap();
    assert!(matches!(
        client.connect(Some("123")).await,
        Err(Error::UserOffline)
    ));
    client.options.use_mobile = true;
    assert!(matches!(
        client.connect(Some("123")).await,
        Err(Error::AuthenticatedWebSocket(_))
    ));
    let cancellation = tokio_util::sync::CancellationToken::new();
    cancellation.cancel();
    assert!(matches!(
        client
            .wait_until_live(Duration::from_secs(1), &cancellation)
            .await,
        Err(Error::Cancelled)
    ));
    assert!(client.send_bytes(vec![1]).await.is_err());
    client.disconnect().await.unwrap();
}
#[tokio::test]
async fn stream_end_closes_and_emits_disconnected() {
    let server = MockServer::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
        socket.next().await.unwrap().unwrap();
        let fetch = ProtoMessageFetchResult {
            messages: vec![BaseProtoMessage {
                method: "WebcastControlMessage".into(),
                payload: serialize_message("WebcastControlMessage", &json!({"action":3})).unwrap(),
                ..Default::default()
            }],
            ..Default::default()
        };
        socket
            .send(WsMessage::Binary(
                create_base_webcast_push_frame("msg", fetch.encode_to_vec())
                    .encode_to_vec()
                    .into(),
            ))
            .await
            .unwrap();
        while let Some(Ok(msg)) = socket.next().await {
            if matches!(msg, WsMessage::Close(_)) {
                let _ = socket.flush().await;
                break;
            }
        }
    });
    signer(
        &server,
        ProtoMessageFetchResult {
            cursor: "cursor".into(),
            push_server: format!("ws://{address}/"),
            ..Default::default()
        },
    )
    .await;
    let mut client = TikTokLiveConnection::new("user", options(&server)).unwrap();
    let mut rx = client.subscribe();
    client.connect(Some("123")).await.unwrap();
    next_event(&mut rx, "streamEnd").await;
    next_event(&mut rx, "disconnected").await;
    assert!(!client.is_connected());
    assert!(client.room_id().is_empty());
    task.await.unwrap();
}
