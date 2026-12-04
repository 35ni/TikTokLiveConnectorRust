use futures_util::{SinkExt, StreamExt};
use prost::Message;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tiktok_live_connector_rust::{
    ConnectionOptions, Error, EulerProvider, Event, TikTokLiveClient, WebcastEvent, protocol::*,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

#[test]
fn managed_client_receives_events_without_an_application_runtime() {
    // This runtime serves only the fake remote endpoint. The client must own
    // its separate runtime and keep receiving while the caller is idle.
    let server_runtime = tokio::runtime::Runtime::new().unwrap();
    let server = server_runtime.block_on(MockServer::start());
    let listener = server_runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let address = listener.local_addr().unwrap();
    let task = server_runtime.spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
        socket.next().await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let batch = ProtoMessageFetchResult {
            messages: vec![
                BaseProtoMessage {
                    method: "WebcastChatMessage".into(),
                    payload: serialize_message(
                        "WebcastChatMessage",
                        &json!({"content":"one package"}),
                    )
                    .unwrap(),
                    ..Default::default()
                },
                BaseProtoMessage {
                    method: "WebcastControlMessage".into(),
                    payload: serialize_message("WebcastControlMessage", &json!({"action":3}))
                        .unwrap(),
                    ..Default::default()
                },
            ],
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
        while let Some(Ok(event)) = socket.next().await {
            if matches!(event, WsMessage::Close(_)) {
                let _ = socket.flush().await;
                break;
            }
        }
    });
    server_runtime.block_on(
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
            .mount(&server),
    );
    let options = ConnectionOptions {
        fetch_room_info_on_connect: false,
        provider: Some(Arc::new(EulerProvider {
            base_url: server.uri(),
            ..Default::default()
        })),
        ..Default::default()
    };
    let mut client = TikTokLiveClient::with_options("@user", options).unwrap();
    let mut events = client.subscribe();
    assert_eq!(client.connect_to_room("123").unwrap().room_id, "123");
    std::thread::sleep(Duration::from_millis(80));
    let mut chats = 0;
    loop {
        match events
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap()
        {
            Event::Webcast {
                event: WebcastEvent::Chat,
                data,
            } => {
                chats += 1;
                assert_eq!(data["content"], "one package");
            }
            Event::Disconnected { .. } => break,
            _ => {}
        }
    }
    assert_eq!(chats, 1);
    assert_eq!(client.stats().decode_errors, 0);
    assert!(!client.is_connected());
    client.disconnect().unwrap();
    server_runtime.block_on(task).unwrap();
    drop(client);
    assert!(events.next().is_none());
    assert!(events.next().is_none());
}

#[test]
fn receiver_reports_timeout_and_closes_after_client_drop() {
    let client = TikTokLiveClient::new("user").unwrap();
    let mut receiver = client.subscribe();
    assert!(matches!(
        receiver.recv_timeout(Duration::from_millis(5)),
        Err(Error::EventReceiveTimeout)
    ));
    drop(client);
    assert!(receiver.recv().unwrap().is_none());
    assert!(TikTokLiveClient::new("").is_err());
}

#[test]
fn dropping_one_client_does_not_shut_down_other_clients() {
    let first = TikTokLiveClient::new("first").unwrap();
    let second = TikTokLiveClient::new("second").unwrap();
    let mut first_events = first.subscribe();
    let mut second_events = second.subscribe();
    drop(first);
    assert!(first_events.recv().unwrap().is_none());
    assert!(matches!(
        second_events.recv_timeout(Duration::from_millis(5)),
        Err(Error::EventReceiveTimeout)
    ));
    drop(second);
    assert!(second_events.recv().unwrap().is_none());
}

#[tokio::test]
async fn existing_async_apps_get_an_error_instead_of_a_nested_runtime_panic() {
    assert!(matches!(
        TikTokLiveClient::new("user"),
        Err(Error::Configuration(_))
    ));
}

#[test]
fn blocking_receiver_reports_lag_without_losing_the_remaining_buffer() {
    // Lifecycle errors from failed attempts fill a deliberately tiny buffer.
    let server_runtime = tokio::runtime::Runtime::new().unwrap();
    let server = server_runtime.block_on(MockServer::start());
    server_runtime.block_on(
        Mock::given(path("/webcast/rooms/123/connect"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server),
    );
    let mut client = TikTokLiveClient::with_options(
        "user",
        ConnectionOptions {
            event_capacity: 1,
            fetch_room_info_on_connect: false,
            provider: Some(Arc::new(EulerProvider {
                base_url: server.uri(),
                ..Default::default()
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let mut events = client.subscribe();
    for _ in 0..3 {
        assert!(client.connect_to_room("123").is_err());
    }
    assert!(matches!(
        events.recv(),
        Err(Error::EventLagged { missed: 2 })
    ));
    assert!(matches!(events.recv().unwrap(), Some(Event::Error { .. })));
}
