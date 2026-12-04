//! Optional flattened payloads for migration from WebcastPushConnection.
use crate::{ConnectionOptions, Result, TikTokLiveConnection};
use serde_json::{Value, json};

/// Legacy constructor preserving flattened event payloads.
pub struct WebcastPushConnection(TikTokLiveConnection);
impl WebcastPushConnection {
    pub fn new(unique_id: &str, options: ConnectionOptions) -> Result<Self> {
        webcast_push_connection(unique_id, options).map(Self)
    }
    pub fn into_inner(self) -> TikTokLiveConnection {
        self.0
    }
}
impl std::ops::Deref for WebcastPushConnection {
    type Target = TikTokLiveConnection;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl std::ops::DerefMut for WebcastPushConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

pub fn get_event_attributes(mut event: Value) -> Value {
    for field in ["msgId", "createTime"] {
        if let Some(value) = event.get_mut(field)
            && value.is_number()
        {
            *value = Value::String(value.to_string());
        }
    }
    event
}

pub fn webcast_push_connection(
    unique_id: &str,
    mut options: ConnectionOptions,
) -> Result<TikTokLiveConnection> {
    options.legacy = true;
    TikTokLiveConnection::new(unique_id, options)
}
pub fn get_preferred_picture_format(pictures: &Value) -> Value {
    let list = if pictures.is_array() {
        pictures.as_array()
    } else {
        pictures["urlList"].as_array()
    };
    let Some(list) = list else {
        return Value::Null;
    };
    for predicate in [0, 1, 2] {
        if let Some(url) = list.iter().find(|v| {
            v.as_str().is_some_and(|s| match predicate {
                0 => s.contains("100x100") && s.contains(".webp"),
                1 => s.contains("100x100") && s.contains(".jpeg"),
                _ => !s.contains("shrink"),
            })
        }) {
            return url.clone();
        }
    }
    list.first().cloned().unwrap_or(Value::Null)
}
pub fn map_badges(badges: &Value) -> Vec<Value> {
    let mut result = vec![];
    if let Some(badges) = badges.as_array() {
        for item in badges {
            let scene = item["badgeSceneType"].clone();
            if let Some(badges) = item["badges"].as_array() {
                for badge in badges {
                    let mut badge = badge.clone();
                    badge["badgeSceneType"] = scene.clone();
                    result.push(badge);
                }
            }
            if let Some(images) = item["imageBadges"].as_array() {
                for badge in images {
                    if !badge["image"]["url"].is_null() {
                        result.push(json!({"type":"image","badgeSceneType":scene,"displayType":badge["displayType"],"url":badge["image"]["url"]}));
                    }
                }
            }
            let extra = &item["privilegeLogExtra"];
            let level = extra["level"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .or_else(|| extra["level"].as_i64())
                .unwrap_or(0);
            if level != 0 {
                result.push(json!({"type":"privilege","privilegeId":extra["privilegeId"],"level":level,"badgeSceneType":scene}));
            }
        }
    }
    result
}
pub fn get_user_attributes(user: &Value) -> Value {
    let badges = map_badges(&user["badgeList"]);
    let has = |field: &str, needle: &str| {
        badges.iter().any(|b| {
            b[field]
                .as_str()
                .is_some_and(|s| s.to_lowercase().contains(needle))
        })
    };
    let scene = |number: i64| {
        badges
            .iter()
            .any(|b| b["badgeSceneType"].as_i64() == Some(number))
    };
    let level = |number: i64| {
        badges
            .iter()
            .find(|b| b["badgeSceneType"].as_i64() == Some(number))
            .and_then(|b| b["level"].as_i64())
            .unwrap_or(0)
    };
    let top_rank = badges.iter().find_map(|b| {
        b["url"]
            .as_str()
            .and_then(|s| s.split("/ranklist_top_gifter_").nth(1))
            .and_then(|s| s.split('.').next())
            .and_then(|s| s.parse::<u64>().ok())
    });
    let mut value = json!({
        "userId":user["idStr"],"secUid":user["secUid"],"uniqueId":user["displayId"],"nickname":user["nickname"],
        "profilePictureUrl":get_preferred_picture_format(&user["avatarLarge"]),"followRole":user["followInfo"]["followStatus"],
        "userBadges":badges,"userSceneTypes":user["badgeList"].as_array().map(|b|b.iter().map(|v|v["sceneType"].as_i64().unwrap_or(0)).collect::<Vec<_>>()).unwrap_or_default(),
        "userDetails":{"createTime":user["createTime"],"bioDescription":user["bioDescription"],"profilePictureUrls":user["avatarLarge"]["urlList"][0]},
        "isModerator":has("type","moderator")||scene(1),"isNewGifter":has("type","live_ng_"),
        "isSubscriber":has("url","/sub_")||scene(4)||scene(7),"topGifterRank":top_rank,"gifterLevel":level(8),"teamMemberLevel":level(10)
    });
    if user["followInfo"].is_object() {
        value["followInfo"] = user["followInfo"].clone();
    }
    value
}
fn merge(target: &mut Value, source: Value) {
    if let (Some(target), Some(source)) = (target.as_object_mut(), source.as_object()) {
        target.extend(source.clone());
    }
}
fn remove(value: &mut Value, key: &str) -> Option<Value> {
    value.as_object_mut().and_then(|m| m.remove(key))
}
pub fn get_top_viewer_attributes(viewers: &Value) -> Value {
    json!(viewers.as_array().map(|list|list.iter().map(|v|json!({"user":if v["user"].is_object() {get_user_attributes(&v["user"])} else {Value::Null},"coinCount":v["coinCount"].as_str().and_then(|s|s.parse::<i64>().ok()).or_else(||v["coinCount"].as_i64()).unwrap_or(0)})).collect::<Vec<_>>()).unwrap_or_default())
}
pub fn simplify_object(method: &str, mut data: Value) -> Value {
    if !data.is_object() {
        return data;
    }
    if let Some(user) = remove(&mut data, "user") {
        merge(&mut data, get_user_attributes(&user));
    }
    if let Some(mut common) = remove(&mut data, "common") {
        if let Some(display) = remove(&mut common, "displayText") {
            merge(&mut data, display);
        }
        merge(&mut data, common);
    }
    match method {
        "WebcastQuestionNewMessage" => {
            if let Some(details) = remove(&mut data, "details") {
                merge(&mut data, details);
            }
        }
        "WebcastRoomUserSeqMessage" => {
            let ranks = remove(&mut data, "ranksList").unwrap_or_default();
            data["topViewers"] = get_top_viewer_attributes(&ranks);
        }
        "WebcastLinkMicBattle" => {
            let users = data["anchorsInfo"]
                .as_object()
                .map(|v| {
                    v.values()
                        .filter(|v| !v["value"].is_null())
                        .map(|v| get_user_attributes(&v["user"]))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            data["battleUsers"] = json!(users);
        }
        "WebcastGiftMessage" => {
            let repeat = data["repeatEnd"]
                .as_bool()
                .unwrap_or_else(|| data["repeatEnd"].as_i64().unwrap_or(0) != 0);
            data["repeatEnd"] = json!(repeat);
            data["gift"] = json!({"gift_id":data["giftId"],"repeat_count":data["repeatCount"],"repeat_end":if repeat {1}else {0},"gift_type":data["giftDetails"]["giftType"]});
            if let Some(details) = remove(&mut data, "giftDetails") {
                if !details["giftImage"]["url"][0].is_null() {
                    data["giftPictureUrl"] = details["giftImage"]["url"][0].clone();
                }
                merge(&mut data, details);
            }
            if let Some(mut extra) = remove(&mut data, "giftExtra") {
                if let Some(id) = remove(&mut extra, "toUserId") {
                    data["receiverUserId"] = id;
                }
                if let Some(ms) = remove(&mut extra, "sendGiftSendMessageSuccessMs") {
                    data["timestamp"] = json!(
                        ms.as_str()
                            .and_then(|s| s.parse::<i64>().ok())
                            .or_else(|| ms.as_i64())
                            .unwrap_or(0)
                    );
                }
                merge(&mut data, extra);
            }
            if let Some(text) = data["monitorExtra"].as_str()
                && let Ok(parsed) = serde_json::from_str::<Value>(text)
            {
                data["monitorExtra"] = parsed;
            }
        }
        "WebcastChatMessage" => {
            if let Some(list) = data["emotes"].as_array() {
                data["emotes"]=json!(list.iter().map(|e|json!({"emoteId":e["emote"]["emoteId"],"emoteImageUrl":e["emote"]["image"]["imageUrl"],"placeInComment":e["placeInComment"]})).collect::<Vec<_>>());
            }
        }
        "WebcastEmoteChatMessage" => {
            if let Some(list) = data["emoteList"].as_array() {
                data["emotes"]=json!(list.iter().map(|e|json!({"emoteId":e["emoteId"],"emoteImageUrl":e["image"]["urlList"][0]})).collect::<Vec<_>>());
            }
        }
        _ => {}
    }
    data
}
