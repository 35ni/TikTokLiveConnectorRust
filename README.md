# TikTokLiveConnectorRust

Unofficial TikTok LIVE API for Rust.

**TikTokLiveConnectorRust** is a Rust library for receiving TikTok LIVE events in your application. Connect using a creator's username and handle comments, gifts, likes, follows, shares, viewer updates, subscriptions, battles, and more.

Built by [@35ni](https://github.com/35ni), inspired by [zerodytrash’s TikTok-Live-Connector](https://github.com/zerodytrash/TikTok-Live-Connector). It manages the connection runtime internally and also offers an async API for applications that already use Tokio.

**Rust 1.100+ · One package · AGPL v3 with upstream permissions and exceptions**

The API includes all 68 event names from the supplied upstream 2.5.0 rewrite, pinned protocol schemas, and optional legacy payload conversion. Public-stream smoke tests have passed; authenticated/mobile connections and long-running deployments still need broader live validation.

### Table of Contents

- [Getting Started](#getting-started)
- [Params and Options](#params-and-options)
- [Methods](#methods)
- [Properties](#properties)
- [Events](#events)
  - [Control Events](#control-events)
  - [Message Events](#message-events)
- [Public Types](#public-types)
- [Examples](#examples)
- [Credits and License](#credits-and-license)

## Getting Started

### 1. Add the crate to your application

Once version 0.2.0 has been published to crates.io:

```sh
cargo add tiktok-live-connector-rust
```

Or add it to `Cargo.toml`:

```toml
[dependencies]
tiktok-live-connector-rust = "0.2"
```

**Publication status:** the crate is prepared for its first registry upload. Until it is published, use a local checkout:

```toml
tiktok-live-connector-rust = { path = "../TikTokLiveConnectorRust" }
```

After the GitHub repository is public, Cargo also supports a Git dependency:

```toml
tiktok-live-connector-rust = { git = "https://github.com/35ni/TikTokLiveConnectorRust" }
```

The package manages its async runtime. Your application needs no separate Tokio dependency, runtime macro, or async main function for the default client.

### 2. Connect to a live creator

Put this in your application's `src/main.rs`:

```rust,no_run
use tiktok_live_connector_rust::{Event, TikTokLiveClient, WebcastEvent};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = TikTokLiveClient::new("username")?;
    let mut events = client.subscribe();
    let state = client.connect()?;
    println!("Connected to room {}", state.room_id);

    while let Some(event) = events.recv()? {
        match event {
            Event::Webcast { event: WebcastEvent::Chat, data } => {
                println!("{}: {}", data["user"]["nickname"], data["content"]);
            }
            Event::Webcast { event: WebcastEvent::Gift, data } => {
                println!("Gift {} x {}", data["giftId"], data["repeatCount"]);
            }
            Event::Error { info, error } => eprintln!("{info}: {error}"),
            Event::Disconnected { .. } => break,
            _ => {}
        }
    }

    client.disconnect()?;
    Ok(())
}
```

The default signer is Euler Stream. Provider access and rate limits apply; some routes require a paid plan or session authentication. Set `SIGN_API_KEY` in the environment or pass `sign_api_key` when needed. The crate does not load `.env` files automatically.

## Params and Options

```rust
use tiktok_live_connector_rust::{ConnectionOptions, TikTokLiveClient};

let options = ConnectionOptions {
    process_initial_data: true,
    enable_extended_gift_info: false,
    sign_api_key: std::env::var("SIGN_API_KEY").ok(),
    ..Default::default()
};

let connection = TikTokLiveClient::with_options("@username", options)
    .expect("valid TikTok username");
```

The username can be `username`, `@username`, or a TikTok profile/live URL.

| Option | Default | Description |
| --- | --- | --- |
| `process_initial_data` | `true` | Include recent messages from the signing response. |
| `fetch_room_info_on_connect` | `true` | Retrieve room information and check offline status. |
| `enable_extended_gift_info` | `false` | Attach matching gift catalog details to gift events. |
| `sign_api_key` | environment | Euler Stream API key. |
| `provider` | Euler Stream | Replace the signing/provider implementation. |
| `authenticate_ws` | `false` | Forward cookie session authentication to the signer/socket. |
| `use_mobile` | `false` | Mobile flow; requires authenticated cookies. |
| `session` / `oauth_token` | `None` | Authentication for supported provider routes. |
| `connect_timeout` | 60 seconds | Deadline for the entire connection attempt. |
| `command_timeout` | 10 seconds | Deadline for raw writes and room switches. |
| `event_capacity` | 1024 | Buffered event slots for each subscriber. |
| `deduplication` | enabled | Bounded suppression of exact identified replays. |
| `event_options` | diagnostics off | Opt into raw, decoded, or socket data copies. |
| `deserialize_config` | all messages | Message filters and decompression limit. |
| `web_config` / `ws_config` | resolved presets | Customize transport endpoints, headers, parameters, and limits. |
| `legacy` | `false` | Flatten payloads for older connector conventions. |

Socket-task options are snapshotted when connecting. HTTP headers and query parameters can be customized through `web_client`. Set `SIGN_API_URL` to change the default signing service. Authenticated WebSockets require a `cookie::CookieSession` and `WHITELIST_AUTHENTICATED_SESSION_ID_HOST` matching the signer host; mobile mode also requires `authenticate_ws = true`.

## Methods

`TikTokLiveClient` provides ordinary blocking methods returning `Result`. Its connection continues running on an internal worker between calls. `EventReceiver::recv_timeout` lets applications wait for events with a deadline. Slow consumers receive `Error::EventLagged` and can choose whether to continue.

| Method | Description |
| --- | --- |
| `connect()` | Discover the room and open its event connection. |
| `connect_to_room(room_id)` | Connect to an explicit room ID. |
| `connect_with_cancellation(room_id, token)` | Cancel discovery, signing, or handshake. |
| `disconnect()` | Close the connection and stop its task. |
| `subscribe()` | Create an independent event receiver. |
| `fetch_room_id()` | Resolve the creator's current room ID. |
| `fetch_is_live()` | Check whether the creator is live. |
| `fetch_room_info()` | Retrieve current room details. |
| `fetch_available_gifts()` | Retrieve the room's gift catalog. |
| `fetch_gift_gallery()` | Retrieve the provider gift-gallery response. |
| `send_message(content)` | Send a chat through the provider with suitable access/authentication. |
| `send_message_to_room(content, room_id)` | Send a chat to an explicit room. |
| `wait_until_live(interval, token)` | Poll with cancellation and a minimum 30-second interval. |
| `switch_rooms(room_id)` | Enter another room on the existing socket. |
| `connect_with_retry(room_id, policy, token)` | Retry transient setup failures with bounded backoff. |
| `run_with_reconnect(policy, token)` | Supervise until cancellation, stream end, or exhausted retries. |
| `clear_replay_cache()` | Explicitly clear retained replay identities. |

## Properties

| Property or getter | Description |
| --- | --- |
| `unique_id()` | Normalized creator username. |
| `options()` | Connection configuration. |
| `is_connected()` / `is_connecting()` | Lightweight status checks. |
| `room_id()` | Current room ID. |
| `state()` | Snapshot with status, cached room information, and optional gifts. |
| `stats()` | Attempts, frames/bytes, messages, suppressed replays, and errors. |
| `EventReceiver::recv()` | Wait for an event; returns `None` after the channel closes. |
| `EventReceiver::recv_timeout(duration)` | Wait with a deadline. |

## Events

Receive events through `EventReceiver` or the async client's receiver. `event.name()` returns the familiar string name. In Rust, match the enum variant; there is no Node-style `ControlEvent` emitter API.

The Rust event variants and their string names are listed below. Event definitions and message mappings are available in [src/events.rs](src/events.rs), and payload schemas are included in [proto/](proto/). Generate a local API reference with `cargo doc --no-deps --open`. A listed event is implemented, but not every event has been observed in the live smoke tests.

### Control Events

All eight control event variants below exist in this crate. Their payloads are described alongside each variant.

- `Event::Connected` or `"connected"` — `ConnectionState` snapshot.
- `Event::Disconnected` or `"disconnected"` — `code` and `reason`.
- `Event::RawData` or `"rawData"` — `method` and `binary`; enable `event_options.raw_data`.
- `Event::DecodedData` or `"decodedData"` — `method`, JSON `data`, and `binary`; enable `event_options.decoded_data`.
- `Event::WebsocketConnected` or `"websocketConnected"` — Socket-open notification; no client handle is attached.
- `Event::Error` or `"error"` — `info` and shared `error`.
- `Event::WebsocketData` or `"websocketData"` — Socket bytes; enable `event_options.websocket_data`.
- `Event::EnterRoom` or `"enterRoom"` — JSON push-frame metadata for a room-entry response.

Raw, decoded, and socket-data diagnostics are opt-in. Named events and lifecycle/error notifications remain enabled by default.

### Message Events

All **68 message event variants** below are implemented. They arrive as `Event::Webcast { event, data }`; JSON payloads retain 64-bit IDs as strings and protocol enums as numbers.

- `WebcastEvent::Chat` or `"chat"`
- `WebcastEvent::Member` or `"member"`
- `WebcastEvent::Gift` or `"gift"`
- `WebcastEvent::RoomUser` or `"roomUser"`
- `WebcastEvent::Social` or `"social"`
- `WebcastEvent::Like` or `"like"`
- `WebcastEvent::QuestionNew` or `"questionNew"`
- `WebcastEvent::LinkMicBattle` or `"linkMicBattle"`
- `WebcastEvent::LinkMicArmies` or `"linkMicArmies"`
- `WebcastEvent::LiveIntro` or `"liveIntro"`
- `WebcastEvent::Emote` or `"emote"`
- `WebcastEvent::Envelope` or `"envelope"`
- `WebcastEvent::Follow` or `"follow"`
- `WebcastEvent::Share` or `"share"`
- `WebcastEvent::StreamEnd` or `"streamEnd"`
- `WebcastEvent::ControlMessage` or `"controlMessage"`
- `WebcastEvent::Barrage` or `"barrage"`
- `WebcastEvent::System` or `"system"`
- `WebcastEvent::HourlyRank` or `"hourlyRank"`
- `WebcastEvent::GoalUpdate` or `"goalUpdate"`
- `WebcastEvent::RoomMessage` or `"roomMessage"`
- `WebcastEvent::CaptionMessage` or `"captionMessage"`
- `WebcastEvent::ImDelete` or `"imDelete"`
- `WebcastEvent::InRoomBanner` or `"inRoomBanner"`
- `WebcastEvent::RankUpdate` or `"rankUpdate"`
- `WebcastEvent::PollMessage` or `"pollMessage"`
- `WebcastEvent::RankText` or `"rankText"`
- `WebcastEvent::LinkMicBattleItemCard` or `"linkMicBattleItemCard"`
- `WebcastEvent::LinkMicBattlePunishFinish` or `"linkMicBattlePunishFinish"`
- `WebcastEvent::LinkMicBattleTask` or `"linkMicBattleTask"`
- `WebcastEvent::LinkMicFanTicketMethod` or `"linkMicFanTicketMethod"`
- `WebcastEvent::LinkMicMethod` or `"linkMicMethod"`
- `WebcastEvent::UnauthorizedMember` or `"unauthorizedMember"`
- `WebcastEvent::OecLiveShopping` or `"oecLiveShopping"`
- `WebcastEvent::MsgDetect` or `"msgDetect"`
- `WebcastEvent::LinkMessage` or `"linkMessage"`
- `WebcastEvent::RoomVerify` or `"roomVerify"`
- `WebcastEvent::LinkLayer` or `"linkLayer"`
- `WebcastEvent::RoomPin` or `"roomPin"`
- `WebcastEvent::SuperFan` or `"superFan"`
- `WebcastEvent::SuperFanJoin` or `"superFanJoin"`
- `WebcastEvent::SuperFanBox` or `"superFanBox"`
- `WebcastEvent::AccessControl` or `"accessControl"`
- `WebcastEvent::AccessRecall` or `"accessRecall"`
- `WebcastEvent::BoostCard` or `"boostCard"`
- `WebcastEvent::BottomMessage` or `"bottomMessage"`
- `WebcastEvent::Capsule` or `"capsule"`
- `WebcastEvent::GameRankNotify` or `"gameRankNotify"`
- `WebcastEvent::GiftBroadcast` or `"giftBroadcast"`
- `WebcastEvent::GiftDynamicRestriction` or `"giftDynamicRestriction"`
- `WebcastEvent::GiftPanelUpdate` or `"giftPanelUpdate"`
- `WebcastEvent::GiftPrompt` or `"giftPrompt"`
- `WebcastEvent::Guide` or `"guide"`
- `WebcastEvent::LinkMicLayoutState` or `"linkMicLayoutState"`
- `WebcastEvent::LinkState` or `"linkState"`
- `WebcastEvent::LiveGameIntro` or `"liveGameIntro"`
- `WebcastEvent::MarqueeAnnouncement` or `"marqueeAnnouncement"`
- `WebcastEvent::Notice` or `"notice"`
- `WebcastEvent::PartnershipDropsUpdate` or `"partnershipDropsUpdate"`
- `WebcastEvent::PartnershipGameOffline` or `"partnershipGameOffline"`
- `WebcastEvent::PartnershipPunish` or `"partnershipPunish"`
- `WebcastEvent::Perception` or `"perception"`
- `WebcastEvent::RoomNotify` or `"roomNotify"`
- `WebcastEvent::Speaker` or `"speaker"`
- `WebcastEvent::SubNotify` or `"subNotify"`
- `WebcastEvent::SubPinEvent` or `"subPinEvent"`
- `WebcastEvent::Toast` or `"toast"`
- `WebcastEvent::ViewerPicksUpdate` or `"viewerPicksUpdate"`

Gift `repeatCount` can be cumulative within a streak. Inspect `repeatEnd` and metadata before calculating totals. Replay suppression preserves changed streak payloads and separate IDs; it does not provide durable exactly-once delivery.

Enable `EventOptions::decoded_data` for original bytes in `Event::DecodedData` and decode generated prost structs. Diagnostic copies are opt-in so applications consuming only named events avoid that overhead.

## Public Types

| Type | Purpose |
| --- | --- |
| `TikTokLiveClient` | Default client with an internally managed runtime. |
| `TikTokLiveConnection` | Async connection for existing Tokio applications. |
| `ConnectionOptions` / `ConnectionState` | Configuration and state snapshots. |
| `EventReceiver` / `Event` / `WebcastEvent` | Blocking receiver, lifecycle events, and named messages. |
| `EventOptions` / `DeserializeConfig` | Diagnostic copies, message filtering, and decode limits. |
| `ConnectionStats` / `DeduplicationConfig` / `MessageProcessor` | Counters and replay processing. |
| `RetryPolicy` / `CancellationToken` | Retry configuration and cooperative cancellation. |
| `SigningProvider` / `EulerProvider` | Provider interface and built-in Euler implementation. |
| `Error` / `Result<T>` | Typed operation results. |
| `ProtobufMessage` | Re-exported prost encoding/decoding trait. |
| `proto::v1` / `proto::v2` / `proto::v3` | Generated protocol messages and enums in their original namespaces. |

The v3 lookup supports 730 reference message bindings. Generate the full schema/type reference with `cargo doc --no-deps --open`; it is not necessary to install a separate protobuf package to use the exported types.

## Examples

### Typed chat messages

The package re-exports `ProtobufMessage`, so typed decoding also needs no extra package:

```rust,no_run
use tiktok_live_connector_rust::{ConnectionOptions, Event, EventOptions, ProtobufMessage, TikTokLiveClient};
use tiktok_live_connector_rust::proto::v3::webcast::model::message::WebcastChatMessage;

fn listen() -> Result<(), Box<dyn std::error::Error>> {
    let options = ConnectionOptions {
        event_options: EventOptions { decoded_data: true, ..Default::default() },
        ..Default::default()
    };
    let mut client = TikTokLiveClient::with_options("username", options)?;
    let mut events = client.subscribe();
    client.connect()?;
    while let Some(event) = events.recv()? {
        match event {
            Event::DecodedData { method, binary, .. } if method == "WebcastChatMessage" => {
                let chat = WebcastChatMessage::decode(binary.as_slice())?;
                println!("{}", chat.content);
            }
            Event::Disconnected { .. } => break,
            _ => {}
        }
    }
    client.disconnect()?;
    Ok(())
}
```

### Reconnect supervision

The crate exports `RetryPolicy` and `CancellationToken`. `connect_with_retry` retries transient setup failures. `run_with_reconnect` blocks while supervising the connection; consume its receiver on another standard thread and use a cloned cancellation token to stop it. No additional dependency is required.

Retries are bounded, respect provider retry delays, and stop on terminal credentials/plan errors. Chat writes are never retried automatically. Stream-end control messages close the connection even when filtered from ordinary events.

### Existing async applications

Applications already running Tokio can use the original `TikTokLiveConnection` API with `.await` and `tokio::select!`. The synchronous `TikTokLiveClient` should be used outside an existing async runtime; it reports a configuration error rather than attempting a nested runtime.

### Replay handling and limits

A bounded cache suppresses messages with the same room, method, nonzero ID, and identical payload. Defaults are 4096 entries, an 8 MiB retained payload/key budget, and a five-minute lifetime. Changed gift streak payloads, distinct IDs, and unidentified messages remain separate. Set `options.deduplication.enabled = false` to disable suppression. `client.stats()` exposes processing counters.

Broadcast capacity counts event slots, not bytes. Handle `Error::EventLagged` in blocking consumers (or `RecvError::Lagged` with the async client). HTTP helper bodies default to a 16 MiB limit; socket/decompression limits default to 32 MiB. Diagnostic payload copies are opt-in.

Generate API documentation with `cargo doc --no-deps --open`. The docs.rs URL becomes available after publication.

## Development

```sh
cargo fmt --all --check
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
cargo publish --dry-run --allow-dirty --locked
```

Tests are Rust-only and use local HTTP/WebSocket servers plus static JSON protocol fixtures. They cover 730 reference message types, connection lifecycle, replay suppression, retry/cancellation, and payload limits. No JavaScript or Node.js is needed. Build dependencies include bundled protoc and a TLS implementation needing a C compiler.

The library package contains only `src/`, required `proto/` schemas, `build.rs`, Cargo metadata, this README, and license information. Tests remain in the repository and are excluded from the published package.

To publish after reviewing the dry run, create the intended GitHub repository, authenticate your own crates.io account with `cargo login`, then run `cargo publish --locked` from a clean checkout. Actual publication has not been performed here.

## Credits and License

Rust library by **@35ni**, inspired by **zerodytrash’s TikTok-Live-Connector**. Adapted upstream components retain their source attribution and license notices. Schemas from **isaackogan/TikTok-Webcast-Protobuf**; provider contract from **EulerStream/Euler-Api-Sdk**.

Independent, unofficial software, unaffiliated with TikTok or ByteDance. Attribution does not imply upstream endorsement.

This project retains the upstream connector’s **AGPL v3 license text, including its additional permissions and exceptions in sections 18–21**. The complete terms and original component notices are preserved in [LICENSE](LICENSE), including the separate MIT notice for adapted Euler SDK material. Cargo uses `license-file = "LICENSE"` so package users receive the complete terms rather than a plain SPDX label that omits those exceptions.
