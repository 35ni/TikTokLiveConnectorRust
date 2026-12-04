use serde_json::{Value, json};
use std::sync::Arc;
use tiktok_live_connector_rust::{
    Error, EulerProvider, SigningProvider,
    config::WebConfig,
    cookie::{CookieJar, CookieSession},
    provider::{AuthContext, SignRequest},
    web::{HttpRequest, WebcastHttpClient},
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, header, method, path, query_param},
};

fn web(server: &MockServer) -> WebcastHttpClient {
    WebcastHttpClient::new(
        WebConfig {
            web_base: server.uri(),
            webcast_base: server.uri(),
            ..Default::default()
        },
        Arc::new(EulerProvider {
            base_url: server.uri(),
            ..Default::default()
        }),
    )
    .unwrap()
}
fn html(room: &str, status: i32) -> String {
    format!(
        r#"<script id="SIGI_STATE" type="application/json">{{"LiveRoom":{{"liveRoomUserInfo":{{"user":{{"roomId":"{room}"}},"liveRoom":{{"status":{status}}}}}}}}}</script>"#
    )
}
#[test]
fn cookie_roundtrip_and_anonymous_headers() {
    let mut jar = CookieJar::new();
    jar.set_session_bundle(&CookieSession {
        session_id: "secret==value".into(),
        tt_target_idc: "eu".into(),
    });
    jar.process_set_cookie_header("token=a%3Db%3D; Secure; HttpOnly");
    assert_eq!(jar.store["token"], "a=b=");
    assert_eq!(
        jar.get_session_bundle().unwrap().session_id,
        "secret==value"
    );
    assert_eq!(jar.anonymous_cookie_string(), "token=a%3Db%3D");
    assert_eq!(
        CookieJar::from_header(&jar.cookie_string()).get_session_bundle(),
        jar.get_session_bundle()
    );
}
#[tokio::test]
async fn html_discovery_precedes_api_and_preserves_offline() {
    let server = MockServer::start().await;
    Mock::given(path("/@user/live"))
        .respond_with(ResponseTemplate::new(200).set_body_string(html("123", 4)))
        .expect(2)
        .mount(&server)
        .await;
    let web = web(&server);
    assert_eq!(web.fetch_room_id("user").await.unwrap(), "123");
    assert!(!web.fetch_is_live("user").await.unwrap());
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}
#[tokio::test]
async fn api_fallback_and_composite_causes() {
    let server = MockServer::start().await;
    Mock::given(path("/@user/live"))
        .respond_with(ResponseTemplate::new(200).set_body_string("captcha"))
        .mount(&server)
        .await;
    Mock::given(path("/api-live/user/room/"))
        .and(query_param("uniqueId", "user"))
        .and(query_param("sourceType", "54"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"statusCode":0,"data":{"user":{"roomId":"123"},"liveRoom":{"status":2}}}),
        ))
        .mount(&server)
        .await;
    let mut web = web(&server);
    assert_eq!(web.fetch_room_id("user").await.unwrap(), "123");
    assert!(web.fetch_is_live("user").await.unwrap());
    web.room_id_config.skip_api = true;
    web.room_id_config.skip_provider = true;
    let Error::Composite { causes, .. } = web.fetch_room_id("user").await.unwrap_err() else {
        panic!("Expected composite error");
    };
    assert_eq!(causes.len(), 1);
}
#[tokio::test]
async fn provider_fallback_and_permission_failures() {
    let server = MockServer::start().await;
    Mock::given(path("/webcast/anchors/user/room_id"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"ok":true,"code":200,"room_id":"123","is_live":false})),
        )
        .mount(&server)
        .await;
    let mut web = web(&server);
    web.room_id_config.skip_html = true;
    web.room_id_config.skip_api = true;
    web.is_live_config = web.room_id_config.clone();
    assert_eq!(web.fetch_room_id("user").await.unwrap(), "123");
    assert!(!web.fetch_is_live("user").await.unwrap());
    server.reset().await;
    Mock::given(path("/webcast/anchors/user/room_id"))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({"message":"Plan required"})))
        .mount(&server)
        .await;
    let error = web.fetch_room_id("user").await.unwrap_err().to_string();
    assert!(error.contains("Premium feature"));
    assert!(error.contains("Plan required"));
}
#[tokio::test]
async fn signing_removes_old_tokens_and_honors_url_and_user_agent() {
    let sign = MockServer::start().await;
    let tiktok = MockServer::start().await;
    Mock::given(path("/tiktok/sign_url")).and(method("POST")).and(header("x-api-key","key")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"response":{"signedUrl":format!("{}/signed",tiktok.uri()),"userAgent":"signed-agent","tokens":{"X-Bogus":"new"}}}))).mount(&sign).await;
    Mock::given(path("/signed"))
        .and(header("User-Agent", "signed-agent"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data":{"gifts":[{"id":1}]}})),
        )
        .mount(&tiktok)
        .await;
    let provider = EulerProvider {
        base_url: sign.uri(),
        api_key: Some("key".into()),
        ..Default::default()
    };
    let mut web = WebcastHttpClient::new(
        WebConfig {
            webcast_base: tiktok.uri(),
            ..Default::default()
        },
        Arc::new(provider),
    )
    .unwrap();
    web.set_room_id("123");
    web.client_params.insert("X-Bogus".into(), "old".into());
    web.client_params.insert("msToken".into(), "old".into());
    let gifts = web.fetch_room_gifts(None).await.unwrap();
    assert_eq!(gifts[0]["id"], 1);
    let requests = sign.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let url = body["url"].as_str().unwrap();
    assert!(!url.contains("X-Bogus"));
    assert!(!url.contains("msToken"));
}
#[tokio::test]
async fn request_merges_live_params_and_processes_set_cookie() {
    let server = MockServer::start().await;
    Mock::given(path("/test"))
        .and(query_param("room_id", "456"))
        .and(header("X-Custom", "value"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("set-cookie", "token=abc%3D; Path=/")
                .set_body_string("ok"),
        )
        .mount(&server)
        .await;
    let mut web = web(&server);
    web.set_room_id("123");
    let mut request = HttpRequest::get(&server.uri(), "test");
    request.params.insert("room_id".into(), "456".into());
    request.headers.insert("X-Custom".into(), "value".into());
    assert_eq!(
        web.request(request).await.unwrap().text().await.unwrap(),
        "ok"
    );
    assert_eq!(web.cookie_jar.read().unwrap().store["token"], "abc=");
}
#[tokio::test]
async fn signed_websocket_rate_limit_metadata_and_allowlist() {
    let server = MockServer::start().await;
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "5")
                .insert_header("x-ratelimit-reset", "123")
                .insert_header("x-log-id", "request")
                .set_body_json(json!({"message":"slow down"})),
        )
        .mount(&server)
        .await;
    let provider = EulerProvider {
        base_url: server.uri(),
        ..Default::default()
    };
    let request = SignRequest {
        room_id: "123".into(),
        cursor: "".into(),
        user_agent: "test".into(),
        authenticate_ws: false,
        use_mobile: false,
        country: None,
        auth: AuthContext::default(),
    };
    let Error::RateLimit {
        retry_after,
        reset_time_ms,
        request_id,
        ..
    } = provider
        .fetch_signed_websocket(request.clone())
        .await
        .unwrap_err()
    else {
        panic!("rate limit");
    };
    assert_eq!(retry_after.as_secs(), 5);
    assert_eq!(reset_time_ms, Some(123000));
    assert_eq!(request_id.as_deref(), Some("request"));
    let mut request = request;
    request.authenticate_ws = true;
    request.auth.cookie = "sessionid=secret".into();
    assert!(matches!(
        provider.fetch_signed_websocket(request).await,
        Err(Error::AuthenticatedWebSocket(_))
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
#[tokio::test]
async fn chat_oauth_and_cookie_precedence_and_missing_room() {
    let server = MockServer::start().await;
    Mock::given(path("/webcast/rooms/123/chat"))
        .and(method("POST"))
        .and(header("x-oauth-token", "token"))
        .and(body_json(json!({"content":"hello"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
        .mount(&server)
        .await;
    let provider = EulerProvider {
        base_url: server.uri(),
        ..Default::default()
    };
    provider
        .send_room_chat(
            "123",
            "hello",
            AuthContext {
                cookie: "".into(),
                oauth_token: Some("token".into()),
            },
        )
        .await
        .unwrap();
    assert!(
        provider
            .send_room_chat("", "hello", AuthContext::default())
            .await
            .is_err()
    );
    server.reset().await;
    Mock::given(path("/webcast/rooms/123/chat"))
        .and(header("x-cookie-header", "sessionid=abc"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
        .mount(&server)
        .await;
    provider
        .send_room_chat(
            "123",
            "hello",
            AuthContext {
                cookie: "sessionid=abc".into(),
                oauth_token: Some("token".into()),
            },
        )
        .await
        .unwrap();
    let request = &server.received_requests().await.unwrap()[0];
    assert!(!request.headers.contains_key("x-oauth-token"));
}
#[tokio::test]
async fn missing_tokens_and_missing_cookies_are_errors() {
    let server = MockServer::start().await;
    Mock::given(path("/tiktok/sign_url"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"response":{"tokens":{}}})))
        .mount(&server)
        .await;
    let provider = EulerProvider {
        base_url: server.uri(),
        ..Default::default()
    };
    assert!(matches!(
        provider
            .sign_url("https://www.tiktok.com/", "GET", "test", None)
            .await,
        Err(Error::SignatureMissingTokens)
    ));
    Mock::given(path("/webcast/rooms/123/connect"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![]))
        .mount(&server)
        .await;
    assert!(
        provider
            .fetch_signed_websocket(SignRequest {
                room_id: "123".into(),
                cursor: "".into(),
                user_agent: "test".into(),
                authenticate_ws: false,
                use_mobile: false,
                country: None,
                auth: Default::default()
            })
            .await
            .unwrap_err()
            .to_string()
            .contains("No cookies")
    );
}
