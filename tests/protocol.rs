use base64::Engine;
use prost::Message;
use serde_json::{Value, json};
use std::{
    io::Write,
    sync::{Arc, RwLock},
};
use tiktok_live_connector_rust::{
    ConnectionOptions, ConnectionState, Event, WebcastEvent,
    client::{classify_message, process_fetch_result},
    protocol::*,
};

fn assert_subset(actual: &Value, expected: &Value, path: &str) {
    match expected {
        Value::Object(map) => {
            for (key, value) in map {
                assert_subset(&actual[key], value, &format!("{path}.{key}"));
            }
        }
        Value::Array(list) => {
            assert_eq!(actual.as_array().map(Vec::len), Some(list.len()), "{path}");
            for (i, v) in list.iter().enumerate() {
                assert_subset(&actual[i], v, &format!("{path}[{i}]"));
            }
        }
        Value::Number(_) => assert_eq!(actual.as_f64(), expected.as_f64(), "{path}"),
        _ => assert_eq!(actual, expected, "{path}"),
    }
}
#[test]
fn all_typescript_messages_decode_identically() {
    let fixtures: Vec<Value> = serde_json::from_str(include_str!("oracle.json")).unwrap();
    let mut failures = vec![];
    for fixture in &fixtures {
        let name = fixture["name"].as_str().unwrap();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(fixture["base64"].as_str().unwrap())
            .unwrap();
        match deserialize_message(name, &bytes) {
            Ok(actual) => {
                // TS leaves absent submessages undefined; protobuf JSON may omit
                // them or emit null. Every defined upstream field must match.
                if std::panic::catch_unwind(|| assert_subset(&actual, &fixture["expected"], name))
                    .is_err()
                {
                    failures.push(name.to_string());
                }
            }
            Err(e) => failures.push(format!("{name}: {e}")),
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} schemas differ:\n{}",
        failures.len(),
        fixtures.len(),
        failures.join("\n")
    );
    assert_eq!(fixtures.len(), 730);
}
#[test]
fn power_up_fixtures_retain_every_id_and_emit_once() {
    let fixtures: Value = serde_json::from_str(include_str!("power-ups.json")).unwrap();
    for fixture in fixtures["fixtures"].as_array().unwrap() {
        let binary = base64::engine::general_purpose::STANDARD
            .decode(fixture["base64"].as_str().unwrap())
            .unwrap();
        let data = deserialize_message("WebcastLinkMicBattleItemCard", &binary).unwrap();
        let expected = &fixture["expected"];
        assert_eq!(data["battleId"], expected["battleId"]);
        assert_eq!(data["msgType"], expected["msgType"]);
        assert_eq!(data["common"]["roomId"], "7123456789012345004");
        if let Some(field) = expected["useField"].as_str() {
            assert_eq!(data[field]["anchorId"], expected["anchorId"]);
            let card = &data[field]["cardInfo"];
            let info = card.get("common").unwrap_or(card);
            assert_eq!(info["toAnchorId"], expected["targetId"]);
            assert_eq!(info["sendUser"]["user"]["userId"], expected["senderId"]);
            assert_eq!(info["sendTimeSec"], "1789080000");
        }
        let fetch = ProtoMessageFetchResult {
            messages: vec![BaseProtoMessage {
                method: "WebcastLinkMicBattleItemCard".into(),
                payload: binary,
                ..Default::default()
            }],
            ..Default::default()
        };
        for compressed in [false, true] {
            let payload = fetch.encode_to_vec();
            let payload = if compressed {
                let mut zip = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
                zip.write_all(&payload).unwrap();
                zip.finish().unwrap()
            } else {
                payload
            };
            let frame = create_base_webcast_push_frame("msg", payload).encode_to_vec();
            let decoded = deserialize_websocket_message(&frame, &Default::default()).unwrap();
            let (tx, mut rx) = tokio::sync::broadcast::channel(32);
            process_fetch_result(
                &decoded.fetch_result.unwrap(),
                &tx,
                &Arc::new(RwLock::new(ConnectionState::default())),
                &ConnectionOptions::default(),
            );
            let mut count = 0;
            while let Ok(event) = rx.try_recv() {
                if let Event::Webcast {
                    event: WebcastEvent::LinkMicBattleItemCard,
                    ..
                } = event
                {
                    count += 1;
                }
            }
            assert_eq!(count, 1, "{}", fixture["name"]);
        }
    }
}
#[test]
fn filters_errors_unknown_messages_and_valid_messages_are_independent() {
    let valid = serialize_message("WebcastLikeMessage", &json!({"count":3})).unwrap();
    let fetch = ProtoMessageFetchResult {
        messages: vec![
            BaseProtoMessage {
                method: "WebcastLinkMicBattleItemCard".into(),
                payload: vec![0x2a, 0xff],
                ..Default::default()
            },
            BaseProtoMessage {
                method: "UnknownFutureMessage".into(),
                payload: vec![0xff],
                ..Default::default()
            },
            BaseProtoMessage {
                method: "WebcastLikeMessage".into(),
                payload: valid,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let (tx, mut rx) = tokio::sync::broadcast::channel(32);
    process_fetch_result(
        &fetch,
        &tx,
        &Arc::new(RwLock::new(ConnectionState::default())),
        &ConnectionOptions::default(),
    );
    let mut errors = 0;
    let mut likes = 0;
    while let Ok(event) = rx.try_recv() {
        match event {
            Event::Error { .. } => errors += 1,
            Event::Webcast {
                event: WebcastEvent::Like,
                data,
            } => {
                likes += 1;
                assert_eq!(data["count"], 3);
            }
            _ => {}
        }
    }
    assert_eq!((errors, likes), (1, 1));
    let config = DeserializeConfig {
        skip_message_types: vec!["WebcastLikeMessage".into()],
        include_message_types: Some(vec!["WebcastLikeMessage".into()]),
        ..Default::default()
    };
    assert!(config.includes("WebcastLikeMessage"));
    assert!(!config.includes("WebcastGiftMessage"));
}
#[test]
fn social_stream_and_superfan_events_match_upstream() {
    assert_eq!(
        classify_message(
            "WebcastSocialMessage",
            &json!({"common":{"displayText":{"key":"user_follow"}}})
        ),
        vec![WebcastEvent::Follow]
    );
    assert_eq!(
        classify_message("WebcastControlMessage", &json!({"action":3})),
        vec![WebcastEvent::ControlMessage, WebcastEvent::StreamEnd]
    );
    assert_eq!(
        classify_message(
            "WebcastBarrageMessage",
            &json!({"content":{"key":"TTLIVE_SUPERFAN_COMMENTNOTIF_SUPERFANJOINED"}})
        ),
        vec![WebcastEvent::SuperFanJoin, WebcastEvent::Barrage]
    );
    assert_eq!(
        classify_message(
            "WebcastEnvelopeMessage",
            &json!({"envelopeInfo":{"businessType":19}})
        ),
        vec![WebcastEvent::SuperFanBox, WebcastEvent::Envelope]
    );
    assert_eq!(WebcastEvent::ALL.len(), 68);
}
#[test]
fn normalization_and_limits() {
    assert_eq!(
        validate_and_normalize_unique_id(" https://www.tiktok.com/@35ni/live?foo=1 ").unwrap(),
        "35ni"
    );
    assert!(validate_and_normalize_unique_id("").is_err());
    assert!(validate_and_normalize_unique_id("https://example.com/@x").is_err());
    let mut zip = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
    zip.write_all(&[0; 1024]).unwrap();
    let frame = create_base_webcast_push_frame("msg", zip.finish().unwrap()).encode_to_vec();
    assert!(
        deserialize_websocket_message(
            &frame,
            &DeserializeConfig {
                max_decompressed_size: 32,
                ..Default::default()
            }
        )
        .is_err()
    );
}

#[test]
fn non_message_protobuf_frames_are_preserved_without_batch_decoding() {
    for payload_type in ["im_enter_room_resp", "hb", "ack"] {
        // A valid protobuf scalar field, incompatible with fetch-result field 1.
        let frame = create_base_webcast_push_frame(payload_type, vec![0x08, 0x7b]);
        let decoded =
            deserialize_websocket_message(&frame.encode_to_vec(), &Default::default()).unwrap();
        assert!(decoded.fetch_result.is_none());
        assert_eq!(decoded.frame.payload, vec![0x08, 0x7b]);
    }
}

#[test]
fn generated_enum_names_remain_distinct_and_nested_errors_are_retained() {
    use tiktok_live_connector_rust::proto::v3::webcast::{
        chatroom::api::{SubPinCardText, Text},
        model::data::{SubPinCardLegacyTextType, SubPinCardTextTextType},
    };
    let legacy = Text {
        r#type: 2,
        ..Default::default()
    };
    let _: SubPinCardLegacyTextType = legacy.r#type();
    let modern = SubPinCardText {
        r#type: 2,
        ..Default::default()
    };
    let _: SubPinCardTextTextType = modern.r#type();
    let fetch = ProtoMessageFetchResult {
        messages: vec![
            BaseProtoMessage {
                method: "WebcastChatMessage".into(),
                payload: vec![0xff],
                ..Default::default()
            },
            BaseProtoMessage {
                method: "FutureMessage".into(),
                payload: vec![0xff],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let (_, messages) =
        deserialize_fetch_result(&fetch.encode_to_vec(), &Default::default()).unwrap();
    assert!(messages[0].decode_error.is_some());
    assert!(messages[1].decode_error.is_none());
    assert!(messages[1].decoded_data.is_none());
}
