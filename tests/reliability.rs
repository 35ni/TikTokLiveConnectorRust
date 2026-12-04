use futures_util::{SinkExt, StreamExt};
use prost::Message;
use serde_json::json;
use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tiktok_live_connector_rust::{
    client::{ConnectState, process_fetch_result},
    config::WsConfig,
    protocol::*,
    *,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_util::sync::CancellationToken;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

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
fn message(method: &str, id: i64, data: serde_json::Value) -> BaseProtoMessage {
    BaseProtoMessage {
        method: method.into(),
        msg_id: id,
        payload: serialize_message(method, &data).unwrap(),
        ..Default::default()
    }
}
fn replay(
    processor: &mut MessageProcessor,
    messages: Vec<BaseProtoMessage>,
    options: &ConnectionOptions,
) -> Vec<Event> {
    let (events, mut rx) = tokio::sync::broadcast::channel(128);
    processor.process(
        &ProtoMessageFetchResult {
            messages,
            ..Default::default()
        },
        &events,
        &Arc::new(RwLock::new(ConnectionState::default())),
        options,
    );
    std::iter::from_fn(|| rx.try_recv().ok()).collect()
}
#[test]
fn exact_replays_are_suppressed_while_changed_gifts_and_distinct_ids_survive() {
    let mut p = MessageProcessor::default();
    let opts = ConnectionOptions {
        event_options: EventOptions {
            raw_data: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let chat = message(
        "WebcastChatMessage",
        0,
        json!({"common":{"msgId":"77"},"content":"hello"}),
    );
    let gift = |count| message("WebcastGiftMessage", 88, json!({"repeatCount":count}));
    assert_eq!(
        replay(&mut p, vec![chat.clone()], &opts)
            .iter()
            .filter(|e| matches!(e, Event::Webcast { .. }))
            .count(),
        1
    );
    let events = replay(
        &mut p,
        vec![
            chat.clone(),
            chat,
            gift(1),
            gift(2),
            message("WebcastChatMessage", 99, json!({"content":"same"})),
            message("WebcastChatMessage", 100, json!({"content":"same"})),
            message("WebcastLikeMessage", 0, json!({"count":1})),
            message("WebcastLikeMessage", 0, json!({"count":1})),
        ],
        &opts,
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::Webcast { .. }))
            .count(),
        6
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::RawData { .. }))
            .count(),
        8
    );
    assert_eq!(p.stats().duplicates_suppressed, 2);
    assert_eq!(p.stats().messages_emitted, 7);
}
#[test]
fn replay_suppression_is_optional_and_control_filters_cannot_prevent_shutdown() {
    let mut p = MessageProcessor::default();
    let mut opts = ConnectionOptions::default();
    opts.deduplication.enabled = false;
    let chat = message("WebcastChatMessage", 1, json!({"content":"same"}));
    let events = replay(&mut p, vec![chat.clone(), chat], &opts);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::Webcast { .. }))
            .count(),
        2
    );
    opts.deserialize_config.include_message_types = Some(vec!["WebcastChatMessage".into()]);
    let (tx, mut rx) = tokio::sync::broadcast::channel(16);
    let state = Arc::new(RwLock::new(ConnectionState::default()));
    assert!(process_fetch_result(
        &ProtoMessageFetchResult {
            messages: vec![message("WebcastControlMessage", 2, json!({"action":3}))],
            ..Default::default()
        },
        &tx,
        &state,
        &opts
    ));
    assert!(state.read().unwrap().stream_ended);
    assert!(std::iter::from_fn(|| rx.try_recv().ok()).any(|e| matches!(
        e,
        Event::Webcast {
            event: WebcastEvent::StreamEnd,
            ..
        }
    )));
}
#[test]
fn old_room_messages_are_rejected_after_a_switch() {
    let (tx, mut rx) = tokio::sync::broadcast::channel(16);
    let state = Arc::new(RwLock::new(ConnectionState {
        room_id: "456".into(),
        ..Default::default()
    }));
    let mut p = MessageProcessor::default();
    p.process(
        &ProtoMessageFetchResult {
            messages: vec![message(
                "WebcastChatMessage",
                1,
                json!({"common":{"roomId":"123"},"content":"old room"}),
            )],
            ..Default::default()
        },
        &tx,
        &state,
        &ConnectionOptions::default(),
    );
    assert_eq!(p.stats().wrong_room_messages, 1);
    assert!(!std::iter::from_fn(|| rx.try_recv().ok()).any(|e| matches!(e, Event::Webcast { .. })));
}
#[tokio::test]
async fn overall_setup_deadline_cancellation_and_dropped_futures_reset_state() {
    let server = MockServer::start().await;
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(1)))
        .mount(&server)
        .await;
    let mut opts = options(&server);
    opts.connect_timeout = Duration::from_millis(30);
    let mut client = TikTokLiveConnection::new("user", opts).unwrap();
    assert!(matches!(
        client.connect(Some("123")).await,
        Err(Error::ConnectTimeout)
    ));
    assert_eq!(client.state().connect_state, ConnectState::Disconnected);
    assert_eq!(client.web_client.room_id(), "");
    client.options.connect_timeout = Duration::from_secs(10);
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        trigger.cancel();
    });
    assert!(matches!(
        client.connect_with_cancellation(Some("123"), &cancel).await,
        Err(Error::Cancelled)
    ));
    assert_eq!(client.web_client.room_id(), "");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), client.connect(Some("123")))
            .await
            .is_err()
    );
    assert!(!client.is_connecting());
    assert_eq!(client.web_client.room_id(), "");
}
#[tokio::test]
async fn reconnect_attempts_are_bounded_and_terminal_errors_are_not_retried() {
    let server = MockServer::start().await;
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let mut client = TikTokLiveConnection::new("user", options(&server)).unwrap();
    let policy = RetryPolicy {
        max_attempts: 3,
        initial_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(2),
    };
    assert!(
        client
            .connect_with_retry(Some("123"), &policy, &CancellationToken::new())
            .await
            .is_err()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    server.reset().await;
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(ResponseTemplate::new(403).set_body_string("Plan required"))
        .mount(&server)
        .await;
    assert!(matches!(
        client
            .connect_with_retry(Some("123"), &policy, &CancellationToken::new())
            .await,
        Err(Error::PremiumFeature(_))
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
#[tokio::test]
async fn cancellation_interrupts_provider_retry_after() {
    let server = MockServer::start().await;
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "60"))
        .mount(&server)
        .await;
    let mut client = TikTokLiveConnection::new("user", options(&server)).unwrap();
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        trigger.cancel();
    });
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        client.connect_with_retry(Some("123"), &RetryPolicy::default(), &cancel),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn http_helpers_bound_plain_and_decompressed_bodies() {
    use std::io::Write;
    let server = MockServer::start().await;
    let mut config = tiktok_live_connector_rust::config::WebConfig {
        web_base: server.uri(),
        max_response_bytes: 128,
        ..Default::default()
    };
    let provider = Arc::new(EulerProvider {
        base_url: server.uri(),
        max_response_bytes: 128,
        ..Default::default()
    });
    Mock::given(path("/plain"))
        .respond_with(ResponseTemplate::new(200).set_body_string("x".repeat(256)))
        .mount(&server)
        .await;
    let web =
        tiktok_live_connector_rust::web::WebcastHttpClient::new(config.clone(), provider.clone())
            .unwrap();
    assert!(matches!(
        web.get_html_from_tiktok_website("plain").await,
        Err(Error::ResponseTooLarge { limit: 128 })
    ));
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(&vec![b'x'; 4096]).unwrap();
    Mock::given(path("/compressed"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-encoding", "gzip")
                .set_body_bytes(gzip.finish().unwrap()),
        )
        .mount(&server)
        .await;
    assert!(matches!(
        web.get_html_from_tiktok_website("compressed").await,
        Err(Error::ResponseTooLarge { limit: 128 })
    ));
    Mock::given(path("/webcast/anchors/user/room_id"))
        .respond_with(ResponseTemplate::new(200).set_body_string("x".repeat(256)))
        .mount(&server)
        .await;
    assert!(matches!(
        provider.fetch_room_id("user").await,
        Err(Error::ResponseTooLarge { limit: 128 })
    ));
    config.max_response_bytes = 0;
    assert!(tiktok_live_connector_rust::web::WebcastHttpClient::new(config, provider).is_err());
}

#[test]
fn signing_debug_output_redacts_cookies_urls_tokens_and_request_bodies() {
    use tiktok_live_connector_rust::provider::{SignedUrl, SignedWebSocket};
    let signed = SignedWebSocket {
        fetch_result: ProtoMessageFetchResult::default(),
        cookie_header: "sessionid=secret-cookie".into(),
        room_id: None,
    };
    assert!(!format!("{signed:?}").contains("secret-cookie"));
    let signed = SignedUrl {
        url: "https://host/?token=secret-token".into(),
        user_agent: None,
        response: json!({"token":"secret-token"}),
    };
    assert!(!format!("{signed:?}").contains("secret-token"));
    let mut request =
        tiktok_live_connector_rust::web::HttpRequest::get("https://host/?key=secret-key", "route");
    request.body = Some(json!({"session":"secret-body"}));
    assert!(!format!("{request:?}").contains("secret-"));
}
#[tokio::test]
async fn initial_and_socket_replays_share_cache_and_remote_close_clears_http_context() {
    let server = MockServer::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let chat = message(
        "WebcastChatMessage",
        77,
        json!({"content":"hello","common":{"roomId":"123"}}),
    );
    let initial = chat.clone();
    let task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
        socket.next().await.unwrap().unwrap();
        let fetch = ProtoMessageFetchResult {
            messages: vec![
                chat.clone(),
                chat,
                message("WebcastControlMessage", 78, json!({"action":3})),
            ],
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
        while let Some(Ok(event)) = socket.next().await {
            if matches!(event, WsMessage::Close(_)) {
                let _ = socket.flush().await;
                break;
            }
        }
    });
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-set-tt-cookie", "demo=1")
                .set_body_bytes(
                    ProtoMessageFetchResult {
                        messages: vec![initial],
                        cursor: "cursor".into(),
                        push_server: format!("ws://{address}/"),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ),
        )
        .mount(&server)
        .await;
    let mut client = TikTokLiveConnection::new("user", options(&server)).unwrap();
    let mut rx = client.subscribe();
    client.connect(Some("123")).await.unwrap();
    let mut chats = 0;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match rx.recv().await.unwrap() {
                Event::Webcast {
                    event: WebcastEvent::Chat,
                    ..
                } => chats += 1,
                Event::Disconnected { .. } => break,
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(chats, 1);
    assert_eq!(client.stats().duplicates_suppressed, 2);
    assert_eq!(client.web_client.room_id(), "");
    assert!(client.web_client.fetch_room_info(None).await.is_err());
    task.await.unwrap();
}

struct FlakySigner {
    calls: Arc<AtomicUsize>,
    body: Vec<u8>,
}
impl wiremock::Respond for FlakySigner {
    fn respond(&self, _: &wiremock::Request) -> ResponseTemplate {
        self.calls.fetch_add(1, Ordering::SeqCst);
        ResponseTemplate::new(200)
            .insert_header("x-set-tt-cookie", "demo=1")
            .set_body_bytes(self.body.clone())
    }
}
#[tokio::test]
async fn supervisor_recovers_once_and_stops_on_stream_end() {
    let server = MockServer::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        for attempt in 0..2 {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            socket.next().await.unwrap().unwrap();
            if attempt == 0 {
                socket.close(None).await.unwrap();
            } else {
                let batch = ProtoMessageFetchResult {
                    messages: vec![message("WebcastControlMessage", 1, json!({"action":3}))],
                    ..Default::default()
                };
                socket
                    .send(WsMessage::Binary(
                        create_base_webcast_push_frame("msg", batch.encode_to_vec())
                            .encode_to_vec()
                            .into(),
                    ))
                    .await
                    .unwrap();
            }
            while let Some(Ok(event)) = socket.next().await {
                if matches!(event, WsMessage::Close(_)) {
                    let _ = socket.flush().await;
                    break;
                }
            }
        }
    });
    let calls = Arc::new(AtomicUsize::new(0));
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(FlakySigner {
            calls: calls.clone(),
            body: ProtoMessageFetchResult {
                cursor: "c".into(),
                push_server: format!("ws://{address}/"),
                ..Default::default()
            }
            .encode_to_vec(),
        })
        .mount(&server)
        .await;
    let mut opts = options(&server);
    opts.ws_config = Some(WsConfig {
        disconnect_timeout: Duration::from_millis(50),
        ..Default::default()
    });
    let mut client = TikTokLiveConnection::new("user", opts).unwrap();
    client.web_client.room_id_config.skip_html = true;
    client.web_client.room_id_config.skip_api = true;
    Mock::given(path("/webcast/anchors/user/room_id"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"ok":true,"code":200,"room_id":"123"})),
        )
        .mount(&server)
        .await;
    let policy = RetryPolicy {
        max_attempts: 3,
        initial_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(2),
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        client.run_with_reconnect(&policy, &CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(!client.is_connected());
    task.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_a_just_connected_client_notifies_subscribers() {
    let server = MockServer::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
        while let Some(Ok(message)) = socket.next().await {
            if matches!(message, WsMessage::Close(_)) {
                break;
            }
        }
    });
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-set-tt-cookie", "demo=1")
                .set_body_bytes(
                    ProtoMessageFetchResult {
                        cursor: "c".into(),
                        push_server: format!("ws://{address}/"),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ),
        )
        .mount(&server)
        .await;
    let mut client = TikTokLiveConnection::new("user", options(&server)).unwrap();
    let mut events = client.subscribe();
    client.connect(Some("123")).await.unwrap();
    drop(client);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(events.recv().await.unwrap(), Event::Disconnected { .. }) {
                break;
            }
        }
    })
    .await
    .unwrap();
    task.await.unwrap();
}
