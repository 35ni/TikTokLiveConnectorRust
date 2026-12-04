// Event names and method mappings from TikTok-Live-Connector 2.5.0.
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum WebcastEvent {
    #[serde(rename = "chat")]
    Chat,
    #[serde(rename = "member")]
    Member,
    #[serde(rename = "gift")]
    Gift,
    #[serde(rename = "roomUser")]
    RoomUser,
    #[serde(rename = "social")]
    Social,
    #[serde(rename = "like")]
    Like,
    #[serde(rename = "questionNew")]
    QuestionNew,
    #[serde(rename = "linkMicBattle")]
    LinkMicBattle,
    #[serde(rename = "linkMicArmies")]
    LinkMicArmies,
    #[serde(rename = "liveIntro")]
    LiveIntro,
    #[serde(rename = "emote")]
    Emote,
    #[serde(rename = "envelope")]
    Envelope,
    #[serde(rename = "follow")]
    Follow,
    #[serde(rename = "share")]
    Share,
    #[serde(rename = "streamEnd")]
    StreamEnd,
    #[serde(rename = "controlMessage")]
    ControlMessage,
    #[serde(rename = "barrage")]
    Barrage,
    #[serde(rename = "system")]
    System,
    #[serde(rename = "hourlyRank")]
    HourlyRank,
    #[serde(rename = "goalUpdate")]
    GoalUpdate,
    #[serde(rename = "roomMessage")]
    RoomMessage,
    #[serde(rename = "captionMessage")]
    CaptionMessage,
    #[serde(rename = "imDelete")]
    ImDelete,
    #[serde(rename = "inRoomBanner")]
    InRoomBanner,
    #[serde(rename = "rankUpdate")]
    RankUpdate,
    #[serde(rename = "pollMessage")]
    PollMessage,
    #[serde(rename = "rankText")]
    RankText,
    #[serde(rename = "linkMicBattleItemCard")]
    LinkMicBattleItemCard,
    #[serde(rename = "linkMicBattlePunishFinish")]
    LinkMicBattlePunishFinish,
    #[serde(rename = "linkMicBattleTask")]
    LinkMicBattleTask,
    #[serde(rename = "linkMicFanTicketMethod")]
    LinkMicFanTicketMethod,
    #[serde(rename = "linkMicMethod")]
    LinkMicMethod,
    #[serde(rename = "unauthorizedMember")]
    UnauthorizedMember,
    #[serde(rename = "oecLiveShopping")]
    OecLiveShopping,
    #[serde(rename = "msgDetect")]
    MsgDetect,
    #[serde(rename = "linkMessage")]
    LinkMessage,
    #[serde(rename = "roomVerify")]
    RoomVerify,
    #[serde(rename = "linkLayer")]
    LinkLayer,
    #[serde(rename = "roomPin")]
    RoomPin,
    #[serde(rename = "superFan")]
    SuperFan,
    #[serde(rename = "superFanJoin")]
    SuperFanJoin,
    #[serde(rename = "superFanBox")]
    SuperFanBox,
    #[serde(rename = "accessControl")]
    AccessControl,
    #[serde(rename = "accessRecall")]
    AccessRecall,
    #[serde(rename = "boostCard")]
    BoostCard,
    #[serde(rename = "bottomMessage")]
    BottomMessage,
    #[serde(rename = "capsule")]
    Capsule,
    #[serde(rename = "gameRankNotify")]
    GameRankNotify,
    #[serde(rename = "giftBroadcast")]
    GiftBroadcast,
    #[serde(rename = "giftDynamicRestriction")]
    GiftDynamicRestriction,
    #[serde(rename = "giftPanelUpdate")]
    GiftPanelUpdate,
    #[serde(rename = "giftPrompt")]
    GiftPrompt,
    #[serde(rename = "guide")]
    Guide,
    #[serde(rename = "linkMicLayoutState")]
    LinkMicLayoutState,
    #[serde(rename = "linkState")]
    LinkState,
    #[serde(rename = "liveGameIntro")]
    LiveGameIntro,
    #[serde(rename = "marqueeAnnouncement")]
    MarqueeAnnouncement,
    #[serde(rename = "notice")]
    Notice,
    #[serde(rename = "partnershipDropsUpdate")]
    PartnershipDropsUpdate,
    #[serde(rename = "partnershipGameOffline")]
    PartnershipGameOffline,
    #[serde(rename = "partnershipPunish")]
    PartnershipPunish,
    #[serde(rename = "perception")]
    Perception,
    #[serde(rename = "roomNotify")]
    RoomNotify,
    #[serde(rename = "speaker")]
    Speaker,
    #[serde(rename = "subNotify")]
    SubNotify,
    #[serde(rename = "subPinEvent")]
    SubPinEvent,
    #[serde(rename = "toast")]
    Toast,
    #[serde(rename = "viewerPicksUpdate")]
    ViewerPicksUpdate,
}
impl WebcastEvent {
    pub const ALL: &'static [Self] = &[
        Self::Chat,
        Self::Member,
        Self::Gift,
        Self::RoomUser,
        Self::Social,
        Self::Like,
        Self::QuestionNew,
        Self::LinkMicBattle,
        Self::LinkMicArmies,
        Self::LiveIntro,
        Self::Emote,
        Self::Envelope,
        Self::Follow,
        Self::Share,
        Self::StreamEnd,
        Self::ControlMessage,
        Self::Barrage,
        Self::System,
        Self::HourlyRank,
        Self::GoalUpdate,
        Self::RoomMessage,
        Self::CaptionMessage,
        Self::ImDelete,
        Self::InRoomBanner,
        Self::RankUpdate,
        Self::PollMessage,
        Self::RankText,
        Self::LinkMicBattleItemCard,
        Self::LinkMicBattlePunishFinish,
        Self::LinkMicBattleTask,
        Self::LinkMicFanTicketMethod,
        Self::LinkMicMethod,
        Self::UnauthorizedMember,
        Self::OecLiveShopping,
        Self::MsgDetect,
        Self::LinkMessage,
        Self::RoomVerify,
        Self::LinkLayer,
        Self::RoomPin,
        Self::SuperFan,
        Self::SuperFanJoin,
        Self::SuperFanBox,
        Self::AccessControl,
        Self::AccessRecall,
        Self::BoostCard,
        Self::BottomMessage,
        Self::Capsule,
        Self::GameRankNotify,
        Self::GiftBroadcast,
        Self::GiftDynamicRestriction,
        Self::GiftPanelUpdate,
        Self::GiftPrompt,
        Self::Guide,
        Self::LinkMicLayoutState,
        Self::LinkState,
        Self::LiveGameIntro,
        Self::MarqueeAnnouncement,
        Self::Notice,
        Self::PartnershipDropsUpdate,
        Self::PartnershipGameOffline,
        Self::PartnershipPunish,
        Self::Perception,
        Self::RoomNotify,
        Self::Speaker,
        Self::SubNotify,
        Self::SubPinEvent,
        Self::Toast,
        Self::ViewerPicksUpdate,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Member => "member",
            Self::Gift => "gift",
            Self::RoomUser => "roomUser",
            Self::Social => "social",
            Self::Like => "like",
            Self::QuestionNew => "questionNew",
            Self::LinkMicBattle => "linkMicBattle",
            Self::LinkMicArmies => "linkMicArmies",
            Self::LiveIntro => "liveIntro",
            Self::Emote => "emote",
            Self::Envelope => "envelope",
            Self::Follow => "follow",
            Self::Share => "share",
            Self::StreamEnd => "streamEnd",
            Self::ControlMessage => "controlMessage",
            Self::Barrage => "barrage",
            Self::System => "system",
            Self::HourlyRank => "hourlyRank",
            Self::GoalUpdate => "goalUpdate",
            Self::RoomMessage => "roomMessage",
            Self::CaptionMessage => "captionMessage",
            Self::ImDelete => "imDelete",
            Self::InRoomBanner => "inRoomBanner",
            Self::RankUpdate => "rankUpdate",
            Self::PollMessage => "pollMessage",
            Self::RankText => "rankText",
            Self::LinkMicBattleItemCard => "linkMicBattleItemCard",
            Self::LinkMicBattlePunishFinish => "linkMicBattlePunishFinish",
            Self::LinkMicBattleTask => "linkMicBattleTask",
            Self::LinkMicFanTicketMethod => "linkMicFanTicketMethod",
            Self::LinkMicMethod => "linkMicMethod",
            Self::UnauthorizedMember => "unauthorizedMember",
            Self::OecLiveShopping => "oecLiveShopping",
            Self::MsgDetect => "msgDetect",
            Self::LinkMessage => "linkMessage",
            Self::RoomVerify => "roomVerify",
            Self::LinkLayer => "linkLayer",
            Self::RoomPin => "roomPin",
            Self::SuperFan => "superFan",
            Self::SuperFanJoin => "superFanJoin",
            Self::SuperFanBox => "superFanBox",
            Self::AccessControl => "accessControl",
            Self::AccessRecall => "accessRecall",
            Self::BoostCard => "boostCard",
            Self::BottomMessage => "bottomMessage",
            Self::Capsule => "capsule",
            Self::GameRankNotify => "gameRankNotify",
            Self::GiftBroadcast => "giftBroadcast",
            Self::GiftDynamicRestriction => "giftDynamicRestriction",
            Self::GiftPanelUpdate => "giftPanelUpdate",
            Self::GiftPrompt => "giftPrompt",
            Self::Guide => "guide",
            Self::LinkMicLayoutState => "linkMicLayoutState",
            Self::LinkState => "linkState",
            Self::LiveGameIntro => "liveGameIntro",
            Self::MarqueeAnnouncement => "marqueeAnnouncement",
            Self::Notice => "notice",
            Self::PartnershipDropsUpdate => "partnershipDropsUpdate",
            Self::PartnershipGameOffline => "partnershipGameOffline",
            Self::PartnershipPunish => "partnershipPunish",
            Self::Perception => "perception",
            Self::RoomNotify => "roomNotify",
            Self::Speaker => "speaker",
            Self::SubNotify => "subNotify",
            Self::SubPinEvent => "subPinEvent",
            Self::Toast => "toast",
            Self::ViewerPicksUpdate => "viewerPicksUpdate",
        }
    }
    pub fn from_method(method: &str) -> Option<Self> {
        Some(match method {
            "WebcastChatMessage" => Self::Chat,
            "WebcastMemberMessage" => Self::Member,
            "WebcastRoomUserSeqMessage" => Self::RoomUser,
            "WebcastSocialMessage" => Self::Social,
            "WebcastLikeMessage" => Self::Like,
            "WebcastQuestionNewMessage" => Self::QuestionNew,
            "WebcastLinkMicBattle" => Self::LinkMicBattle,
            "WebcastLinkMicArmies" => Self::LinkMicArmies,
            "WebcastLiveIntroMessage" => Self::LiveIntro,
            "WebcastEmoteChatMessage" => Self::Emote,
            "WebcastEnvelopeMessage" => Self::Envelope,
            "WebcastBarrageMessage" => Self::Barrage,
            "WebcastSystemMessage" => Self::System,
            "WebcastGoalUpdateMessage" => Self::GoalUpdate,
            "WebcastRoomMessage" => Self::RoomMessage,
            "WebcastCaptionMessage" => Self::CaptionMessage,
            "WebcastControlMessage" => Self::ControlMessage,
            "WebcastImDeleteMessage" => Self::ImDelete,
            "WebcastInRoomBannerMessage" => Self::InRoomBanner,
            "WebcastRankUpdateMessage" => Self::RankUpdate,
            "WebcastPollMessage" => Self::PollMessage,
            "WebcastRankTextMessage" => Self::RankText,
            "WebcastLinkMicBattlePunishFinish" => Self::LinkMicBattlePunishFinish,
            "WebcastLinkmicBattleTaskMessage" => Self::LinkMicBattleTask,
            "WebcastLinkMicFanTicketMethod" => Self::LinkMicFanTicketMethod,
            "WebcastLinkMicMethod" => Self::LinkMicMethod,
            "WebcastUnauthorizedMemberMessage" => Self::UnauthorizedMember,
            "WebcastOecLiveShoppingMessage" => Self::OecLiveShopping,
            "WebcastMsgDetectMessage" => Self::MsgDetect,
            "WebcastLinkMessage" => Self::LinkMessage,
            "WebcastLinkLayerMessage" => Self::LinkLayer,
            "WebcastRoomPinMessage" => Self::RoomPin,
            "WebcastAccessControlMessage" => Self::AccessControl,
            "WebcastAccessRecallMessage" => Self::AccessRecall,
            "WebcastBoostCardMessage" => Self::BoostCard,
            "WebcastBottomMessage" => Self::BottomMessage,
            "WebcastCapsuleMessage" => Self::Capsule,
            "WebcastGameRankNotifyMessage" => Self::GameRankNotify,
            "WebcastGiftBroadcastMessage" => Self::GiftBroadcast,
            "WebcastGiftDynamicRestrictionMessage" => Self::GiftDynamicRestriction,
            "WebcastGiftPanelUpdateMessage" => Self::GiftPanelUpdate,
            "WebcastGiftPromptMessage" => Self::GiftPrompt,
            "WebcastGuideMessage" => Self::Guide,
            "WebcastHourlyRankRewardMessage" => Self::HourlyRank,
            "WebcastLinkMicLayoutStateMessage" => Self::LinkMicLayoutState,
            "WebcastLinkStateMessage" => Self::LinkState,
            "WebcastLiveGameIntroMessage" => Self::LiveGameIntro,
            "WebcastMarqueeAnnouncementMessage" => Self::MarqueeAnnouncement,
            "WebcastNoticeMessage" => Self::Notice,
            "WebcastPartnershipDropsUpdateMessage" => Self::PartnershipDropsUpdate,
            "WebcastPartnershipGameOfflineMessage" => Self::PartnershipGameOffline,
            "WebcastPartnershipPunishMessage" => Self::PartnershipPunish,
            "WebcastPerceptionMessage" => Self::Perception,
            "WebcastRoomNotifyMessage" => Self::RoomNotify,
            "WebcastRoomVerifyMessage" => Self::RoomVerify,
            "WebcastSpeakerMessage" => Self::Speaker,
            "WebcastSubNotifyMessage" => Self::SubNotify,
            "WebcastSubPinEventMessage" => Self::SubPinEvent,
            "WebcastToastMessage" => Self::Toast,
            "WebcastViewerPicksUpdateMessage" => Self::ViewerPicksUpdate,
            "WebcastLinkMicBattleItemCard" => Self::LinkMicBattleItemCard,
            "WebcastGiftMessage" => Self::Gift,
            _ => return None,
        })
    }
}

/// Named lifecycle and webcast events. Binary data is retained for replay/debugging.
#[derive(Clone, Debug)]
pub enum Event {
    Connected(crate::client::ConnectionState),
    Disconnected {
        code: u16,
        reason: String,
    },
    Error {
        info: String,
        error: std::sync::Arc<crate::Error>,
    },
    WebsocketConnected,
    WebsocketData(Vec<u8>),
    EnterRoom(Value),
    RawData {
        method: String,
        binary: Vec<u8>,
    },
    DecodedData {
        method: String,
        data: Value,
        binary: Vec<u8>,
    },
    Webcast {
        event: WebcastEvent,
        data: Value,
    },
}
impl Event {
    pub fn name(&self) -> &str {
        match self {
            Self::Connected(_) => "connected",
            Self::Disconnected { .. } => "disconnected",
            Self::Error { .. } => "error",
            Self::WebsocketConnected => "websocketConnected",
            Self::WebsocketData(_) => "websocketData",
            Self::EnterRoom(_) => "enterRoom",
            Self::RawData { .. } => "rawData",
            Self::DecodedData { .. } => "decodedData",
            Self::Webcast { event, .. } => event.as_str(),
        }
    }
}
