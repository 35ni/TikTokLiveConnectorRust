pub use crate::proto::v3::webcast::{
    im::{HeartBeatMessage, WebcastImEnterRoomMessage, WebcastPushFrame},
    shared::message::{BaseProtoMessage, ProtoMessageFetchResult},
};
use crate::{Error, Result};
use base64::Engine;
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, SerializeOptions};
use serde_json::Value;
use std::{io::Read, sync::OnceLock};

#[derive(Clone, Debug)]
pub struct DeserializeConfig {
    pub skip_message_types: Vec<String>,
    pub include_message_types: Option<Vec<String>>,
    pub show_base64_on_decode_error: bool,
    /// Bounds decompression to avoid allocating unbounded server-controlled payloads.
    pub max_decompressed_size: usize,
}
impl Default for DeserializeConfig {
    fn default() -> Self {
        Self {
            skip_message_types: vec![],
            include_message_types: None,
            show_base64_on_decode_error: true,
            max_decompressed_size: 32 * 1024 * 1024,
        }
    }
}
impl DeserializeConfig {
    pub fn includes(&self, name: &str) -> bool {
        self.include_message_types.as_ref().map_or_else(
            || !self.skip_message_types.iter().any(|x| x == name),
            |list| list.iter().any(|x| x == name),
        )
    }
}

pub fn descriptor_pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(include_bytes!(concat!(env!("OUT_DIR"), "/v3.bin")).as_ref())
            .expect("bundled v3 descriptors")
    })
}

pub fn schema(name: &str) -> Result<prost_reflect::MessageDescriptor> {
    static SCHEMAS: OnceLock<std::collections::HashMap<String, prost_reflect::MessageDescriptor>> =
        OnceLock::new();
    let registry = SCHEMAS.get_or_init(|| {
        let normalize = |value: &str| {
            value
                .chars()
                .filter(|c| *c != '_' && *c != '.')
                .flat_map(char::to_lowercase)
                .collect::<String>()
        };
        let mut registry = std::collections::HashMap::new();
        let mut normalized = std::collections::HashMap::new();
        for message in descriptor_pool().all_messages() {
            registry.insert(message.full_name().to_string(), message.clone());
            registry
                .entry(message.name().to_string())
                .or_insert_with(|| message.clone());
            normalized.insert(normalize(message.full_name()), message);
        }
        let aliases: std::collections::HashMap<String, String> =
            serde_json::from_str(include_str!("schema_aliases.json")).expect("bundled aliases");
        for (alias, qualified) in aliases {
            if let Some(message) = registry
                .get(&qualified)
                .or_else(|| normalized.get(&normalize(&qualified)))
                .cloned()
            {
                registry.insert(alias, message);
            }
        }
        registry
    });
    registry
        .get(name)
        .cloned()
        .ok_or_else(|| Error::InvalidSchemaName(name.into()))
}

/// Decode any v3 message by short or fully-qualified protobuf name.
/// JSON keeps 64-bit integers as strings, matching the TypeScript public API.
pub fn deserialize_message(name: &str, bytes: &[u8]) -> Result<Value> {
    deserialize_message_with_config(name, bytes, &DeserializeConfig::default())
}
pub fn deserialize_message_with_config(
    name: &str,
    bytes: &[u8],
    config: &DeserializeConfig,
) -> Result<Value> {
    let message =
        DynamicMessage::decode(schema(name)?, bytes).map_err(|e| Error::SchemaDecode {
            schema: name.into(),
            message: if config.show_base64_on_decode_error {
                format!(
                    "{e}; Base64: {}",
                    base64::engine::general_purpose::STANDARD
                        .encode(&bytes[..bytes.len().min(4096)])
                )
            } else {
                e.to_string()
            },
        })?;
    Ok(message.serialize_with_options(
        serde_json::value::Serializer,
        &SerializeOptions::new()
            .skip_default_fields(false)
            .use_enum_numbers(true),
    )?)
}

pub fn serialize_message(name: &str, value: &Value) -> Result<Vec<u8>> {
    let json = value.to_string();
    let mut deserializer = serde_json::Deserializer::from_str(&json);
    Ok(DynamicMessage::deserialize(schema(name)?, &mut deserializer)?.encode_to_vec())
}

#[derive(Debug, Clone)]
pub struct DecodedFrame {
    pub frame: WebcastPushFrame,
    pub fetch_result: Option<ProtoMessageFetchResult>,
}

#[derive(Debug)]
pub struct DecodedMessage {
    pub message: BaseProtoMessage,
    pub decoded_data: Option<Value>,
    pub decode_error: Option<Error>,
}

/// Decode nested messages independently, preserving unknown/filtered bytes and
/// isolating malformed entries from valid siblings.
pub fn deserialize_fetch_result(
    bytes: &[u8],
    config: &DeserializeConfig,
) -> Result<(ProtoMessageFetchResult, Vec<DecodedMessage>)> {
    let fetch = ProtoMessageFetchResult::decode(bytes).map_err(|e| Error::SchemaDecode {
        schema: "ProtoMessageFetchResult".into(),
        message: e.to_string(),
    })?;
    let messages = fetch
        .messages
        .iter()
        .map(|message| {
            let mut decoded = DecodedMessage {
                message: message.clone(),
                decoded_data: None,
                decode_error: None,
            };
            if config.includes(&message.method) {
                match deserialize_message_with_config(&message.method, &message.payload, config) {
                    Ok(data) => decoded.decoded_data = Some(data),
                    Err(Error::InvalidSchemaName(_)) => {}
                    Err(error) => decoded.decode_error = Some(error),
                }
            }
            decoded
        })
        .collect();
    Ok((fetch, messages))
}
pub fn deserialize_websocket_message(
    bytes: &[u8],
    config: &DeserializeConfig,
) -> Result<DecodedFrame> {
    let mut frame = WebcastPushFrame::decode(bytes).map_err(|e| Error::SchemaDecode {
        schema: "WebcastPushFrame".into(),
        message: e.to_string(),
    })?;
    // Entry responses, heartbeats, and acknowledgements also use protobuf,
    // but do not carry the ProtoMessageFetchResult schema.
    let fetch_result = if frame.payload_encoding == "pb"
        && frame.payload_type == "msg"
        && !frame.payload.is_empty()
    {
        if frame.payload.starts_with(&[0x1f, 0x8b, 0x08]) {
            let mut payload = vec![];
            flate2::read::GzDecoder::new(frame.payload.as_slice())
                .take((config.max_decompressed_size as u64).saturating_add(1))
                .read_to_end(&mut payload)?;
            if payload.len() > config.max_decompressed_size {
                return Err(Error::response(
                    "websocket",
                    "Decompressed payload exceeds limit",
                ));
            }
            frame.payload = payload;
        }
        Some(
            ProtoMessageFetchResult::decode(frame.payload.as_slice()).map_err(|e| {
                Error::SchemaDecode {
                    schema: "ProtoMessageFetchResult".into(),
                    message: e.to_string(),
                }
            })?,
        )
    } else {
        None
    };
    Ok(DecodedFrame {
        frame,
        fetch_result,
    })
}

pub fn create_base_webcast_push_frame(payload_type: &str, payload: Vec<u8>) -> WebcastPushFrame {
    WebcastPushFrame {
        payload_encoding: "pb".into(),
        payload_type: payload_type.into(),
        payload,
        ..Default::default()
    }
}
pub fn generate_unique_id() -> i64 {
    rand::random_range(1..=i64::MAX)
}

pub fn validate_and_normalize_unique_id(input: &str) -> Result<String> {
    let value = input.trim();
    let value = if value.starts_with("https://") || value.starts_with("http://") {
        let url = url::Url::parse(value)?;
        if !matches!(url.host_str(), Some("www.tiktok.com" | "tiktok.com")) {
            return Err(Error::InvalidUniqueId(input.into()));
        }
        url.path()
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or("")
            .to_string()
    } else {
        value.to_string()
    };
    let value = value.trim_start_matches('@');
    if value.is_empty()
        || !value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
    {
        return Err(Error::InvalidUniqueId(input.into()));
    }
    Ok(value.into())
}
