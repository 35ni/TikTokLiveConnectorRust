use serde_json::json;
use tiktok_live_connector_rust::{ConnectionOptions, legacy::*};

#[test]
fn user_badges_follow_info_and_common_metadata_flatten() {
    let input = json!({"user":{"idStr":"7123456789012345001","displayId":"name","nickname":"Nick","secUid":"sec","avatarLarge":{"urlList":["https://image/100x100.webp"]},"followInfo":{"followStatus":1,"followerCount":"15"},"badgeList":[{"badgeSceneType":1,"badges":[{"type":"moderator"}]},{"badgeSceneType":8,"privilegeLogExtra":{"level":"21","privilegeId":"gift"}},{"badgeSceneType":7,"badges":[{"type":"subscriber"}]}]},"common":{"msgId":"7123456789012345002","displayText":{"key":"comment"}},"content":"hello","emotes":[]});
    let output = simplify_object("WebcastChatMessage", input);
    assert_eq!(output["userId"], "7123456789012345001");
    assert_eq!(output["msgId"], "7123456789012345002");
    assert_eq!(output["key"], "comment");
    assert_eq!(output["isModerator"], true);
    assert_eq!(output["isSubscriber"], true);
    assert_eq!(output["gifterLevel"], 21);
    assert_eq!(output["profilePictureUrl"], "https://image/100x100.webp");
    assert!(output.get("user").is_none());
    assert!(output.get("common").is_none());
}
#[test]
fn gifts_viewers_questions_and_emotes_convert() {
    let output = simplify_object(
        "WebcastGiftMessage",
        json!({"giftId":"1","repeatCount":3,"repeatEnd":1,"giftDetails":{"giftType":1,"giftImage":{"url":["image"]},"diamondCount":99},"giftExtra":{"toUserId":"123","sendGiftSendMessageSuccessMs":"123456"},"monitorExtra":"{\"value\":1}"}),
    );
    assert_eq!(output["repeatEnd"], true);
    assert_eq!(output["gift"]["gift_type"], 1);
    assert_eq!(output["diamondCount"], 99);
    assert_eq!(output["giftPictureUrl"], "image");
    assert_eq!(output["receiverUserId"], "123");
    assert_eq!(output["timestamp"], 123456);
    assert_eq!(output["monitorExtra"]["value"], 1);
    let viewers = simplify_object(
        "WebcastRoomUserSeqMessage",
        json!({"ranksList":[{"user":{"idStr":"123"},"coinCount":"12"}]}),
    );
    assert_eq!(viewers["topViewers"][0]["coinCount"], 12);
    assert_eq!(
        simplify_object(
            "WebcastQuestionNewMessage",
            json!({"details":{"text":"why"}})
        )["text"],
        "why"
    );
    assert_eq!(
        simplify_object(
            "WebcastEmoteChatMessage",
            json!({"emoteList":[{"emoteId":"id","image":{"urlList":["image"]}}]})
        )["emotes"][0]["emoteImageUrl"],
        "image"
    );
    assert_eq!(
        get_event_attributes(json!({"msgId":123,"createTime":456})),
        json!({"msgId":"123","createTime":"456"})
    );
    let client = WebcastPushConnection::new("username", ConnectionOptions::default()).unwrap();
    assert!(client.options.legacy);
}
