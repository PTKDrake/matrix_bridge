//! The conversations of the account, for the list an app shows, kept up to date.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use matrix_sdk::{
    Client, Room, RoomMemberships, RoomState,
    deserialized_responses::{MemberEvent, RawAnySyncOrStrippedState, TimelineEvent},
    event_cache::{RoomEventCache, RoomEventCacheGenericUpdate},
    media::{MediaFormat, MediaRequestParameters, MediaThumbnailSettings},
    ruma::{
        EventId, OwnedMxcUri, OwnedRoomId, RoomId, UserId,
        events::{
            AnyGlobalAccountDataEvent, GlobalAccountDataEventType, RoomAccountDataEventType,
            StateEventType,
            receipt::{ReceiptThread, ReceiptType},
            room::MediaSource,
        },
        media::Method,
        serde::Raw,
    },
};
use serde_json::Value;
use tokio::{
    sync::{Notify, Semaphore, broadcast::error::RecvError, mpsc},
    task::JoinSet,
    time::Instant,
};

use crate::{
    BridgeClient, Message,
    client::shown,
    error::{BridgeError, Result, sdk},
    timeline::{TakenBack, redactions},
};

/// One sync brings many changes; they are told together.
const SETTLE: Duration = Duration::from_millis(100);
/// How far back the last message of a room is looked for when what came last is no message.
const LOOK_BACK_BATCH: u16 = 50;
const LOOK_BACK_BATCHES: usize = 4;
const LOOK_BACKS_AT_ONCE: usize = 4;

/// What an app wants to know of each room beside what every Matrix room has.
#[derive(Debug, Clone, Default)]
pub struct RoomsRequest {
    /// Types of state events, each with all its state keys.
    pub state: Vec<String>,
    /// Types of room account data.
    pub room_account_data: Vec<String>,
    /// Types of account data that belong to no room.
    pub account_data: Vec<String>,
    /// The type of room account data whose `event_ids` are messages the user removed for themselves; none of them is
    /// a last message.
    pub removed_messages: Option<String>,
}

/// What changed. The first update has every room of the account.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoomsUpdate {
    pub rooms: Vec<RoomSummary>,
    /// Rooms the user is no longer in or invited to.
    pub removed: Vec<OwnedRoomId>,
    /// The content of the account data asked for that is new or changed, by type.
    pub account_data: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RoomSummary {
    pub room_id: OwnedRoomId,
    /// Invited and not joined yet.
    pub is_invitation: bool,
    pub room_type: Option<String>,
    /// The main alias first.
    pub aliases: Vec<String>,
    pub name: Option<String>,
    pub avatar_url: Option<String>,
    /// In milliseconds, as every time here.
    pub created_at: Option<u64>,
    /// Who is in the room or invited, the user too.
    pub members: Vec<RoomMember>,
    pub last_message: Option<LastMessage>,
    /// Messages not read that notify, by the push rules of the user.
    pub unread_count: u64,
    /// The user marked the room as unread.
    pub is_marked_unread: bool,
    pub state: Vec<StateContent>,
    pub account_data: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RoomMember {
    pub user_id: String,
    pub display_name: Option<String>,
    pub avatar_url: Option<String>,
    /// When their membership last changed.
    pub since: Option<u64>,
    pub is_invited: bool,
    /// What they may do is what the `m.room.power_levels` of the room ask at most this for; `i64::MAX` for who made
    /// a room whose version gives them everything.
    pub power_level: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LastMessage {
    pub event_id: String,
    pub sender: String,
    pub sent_at: u64,
    /// The message with its last edit applied; none when it was taken back.
    pub message: Option<Message>,
    /// Whether the user has read it, or anything after it.
    pub is_read: bool,
    /// For a message of the user: who else has read it, or anything after it.
    pub readers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StateContent {
    pub event_type: String,
    pub state_key: String,
    pub content: Value,
    pub sender: String,
    /// When the homeserver took it, in milliseconds.
    pub sent_at: u64,
}

impl BridgeClient {
    /// Follows the rooms of the account, starting with what the store has. A client has one list: a new one ends the
    /// one before.
    pub fn rooms(&self, request: RoomsRequest) -> mpsc::Receiver<RoomsUpdate> {
        let (updates, receiver) = mpsc::channel(8);
        let task = tokio::spawn(follow(self.client.clone(), request, updates));
        let before = self.rooms.lock().expect("rooms lock").replace(task);
        if let Some(before) = before {
            before.abort();
        }
        receiver
    }

    /// Marks a room as read up to its last event. With `private`, the others are not told.
    pub async fn mark_read(&self, room_id: &RoomId, private: bool) -> Result<()> {
        let events = cached(&self.client, room_id)
            .await?
            .events()
            .await
            .map_err(sdk)?;
        let Some(last) = events.iter().rev().find_map(|event| event.event_id()) else {
            return self
                .room(room_id)?
                .set_unread_flag(false)
                .await
                .map_err(sdk);
        };
        self.mark_read_to(room_id, last, private).await
    }

    pub async fn mark_unread(&self, room_id: &RoomId) -> Result<()> {
        self.room(room_id)?.set_unread_flag(true).await.map_err(sdk)
    }

    /// A picture that is not encrypted, as the avatar of a room is, cropped to a square of `size` pixels by the
    /// homeserver. The store keeps it.
    pub async fn thumbnail(&self, url: &str, size: u32) -> Result<Vec<u8>> {
        let request = MediaRequestParameters {
            source: MediaSource::Plain(OwnedMxcUri::from(url)),
            format: MediaFormat::Thumbnail(MediaThumbnailSettings::with_method(
                Method::Crop,
                size.into(),
                size.into(),
            )),
        };
        self.client
            .media()
            .get_media_content(&request, true)
            .await
            .map_err(sdk)
    }

    pub(crate) fn room(&self, room_id: &RoomId) -> Result<Room> {
        self.client
            .get_room(room_id)
            .ok_or(BridgeError::UnknownRoom)
    }
}

pub(crate) async fn cached(client: &Client, room_id: &RoomId) -> Result<RoomEventCache> {
    let cache = client.event_cache().ok_or(BridgeError::UnknownRoom)?;
    let (room, _) = cache.room(room_id).await.map_err(sdk)?;
    Ok(room)
}

/// What to read again.
#[derive(Default)]
struct Stale {
    every_room: bool,
    rooms: HashSet<OwnedRoomId>,
    account_data: bool,
}

impl Stale {
    fn is_empty(&self) -> bool {
        !self.every_room && !self.account_data && self.rooms.is_empty()
    }

    /// Takes the room of an update, or every room after missing some. False when no more will come.
    fn take<T>(
        &mut self,
        update: std::result::Result<T, RecvError>,
        rooms: impl FnOnce(T, &mut HashSet<OwnedRoomId>),
    ) -> bool {
        match update {
            Ok(update) => rooms(update, &mut self.rooms),
            Err(RecvError::Lagged(_)) => self.every_room = true,
            Err(RecvError::Closed) => return false,
        }
        true
    }
}

async fn follow(client: Client, request: RoomsRequest, updates: mpsc::Sender<RoomsUpdate>) {
    let Some(event_cache) = client.event_cache() else {
        return;
    };
    let mut synced = client.subscribe_to_all_room_updates();
    // Messages that were decrypted later, or found by looking back.
    let mut cache = event_cache.subscribe_to_room_generic_updates();
    // Unread counts and marks.
    let mut infos = client.room_info_notable_update_receiver();
    let account_data_changed = Arc::new(Notify::new());
    let handler = client.add_event_handler({
        let changed = account_data_changed.clone();
        move |_: Raw<AnyGlobalAccountDataEvent>| {
            changed.notify_one();
            std::future::ready(())
        }
    });
    let _handler = client.event_handler_drop_guard(handler);

    // The SDK drops all but the newest events of a room nobody subscribes to, the last message with them.
    let mut kept = HashMap::new();
    let mut told: HashMap<OwnedRoomId, RoomSummary> = HashMap::new();
    let mut told_account_data = BTreeMap::new();
    let mut is_first = true;
    let mut stale = Stale {
        every_room: true,
        account_data: true,
        ..Default::default()
    };
    let mut look_backs: JoinSet<(OwnedRoomId, bool)> = JoinSet::new();
    let look_back_turns = Arc::new(Semaphore::new(LOOK_BACKS_AT_ONCE));
    // Rooms whose older events were asked for since the last sync brought something: once is enough.
    let mut looked_back = HashSet::new();

    loop {
        let settled = tokio::time::sleep(if is_first { Duration::ZERO } else { SETTLE });
        tokio::pin!(settled);
        loop {
            let was_settled = stale.is_empty();
            let goes_on = tokio::select! {
                biased;
                () = updates.closed() => false,
                () = &mut settled, if !stale.is_empty() => break,
                update = synced.recv() => stale.take(update, |update, rooms| {
                    for room_id in update.joined.into_keys() {
                        looked_back.remove(&room_id);
                        rooms.insert(room_id);
                    }
                    rooms.extend(update.invited.into_keys());
                    rooms.extend(update.left.into_keys());
                }),
                update = cache.recv() => stale.take(update, |update: RoomEventCacheGenericUpdate, rooms| {
                    rooms.insert(update.room_id);
                }),
                update = infos.recv() => stale.take(update, |update, rooms| {
                    rooms.insert(update.room_id);
                }),
                () = account_data_changed.notified() => {
                    stale.account_data = true;
                    true
                }
                Some(found) = look_backs.join_next() => {
                    match found {
                        Ok((room_id, true)) => {
                            stale.rooms.insert(room_id);
                        }
                        // One that failed, as with no network, is tried again when the room changes.
                        Ok((room_id, false)) => {
                            looked_back.remove(&room_id);
                        }
                        Err(_) => {}
                    }
                    true
                }
            };
            if !goes_on {
                return;
            }
            if was_settled && !is_first {
                settled.as_mut().reset(Instant::now() + SETTLE);
            }
        }

        let stale = std::mem::take(&mut stale);
        let mut update = RoomsUpdate::default();
        let room_ids = if stale.every_room {
            let rooms = client.rooms();
            let known = rooms.iter().map(|room| room.room_id().to_owned());
            known.chain(told.keys().cloned()).collect()
        } else {
            stale.rooms
        };
        for room_id in room_ids {
            let summary = match client.get_room(&room_id) {
                Some(room) if matches!(room.state(), RoomState::Joined | RoomState::Invited) => {
                    if room.state() == RoomState::Joined
                        && !kept.contains_key(&room_id)
                        && let Ok(cache) = cached(&client, &room_id).await
                        && let Ok((_, subscriber)) = cache.subscribe().await
                    {
                        kept.insert(room_id.clone(), subscriber);
                    }
                    match summarize(&room, &request).await {
                        Ok(summary) => summary,
                        // The store failed; the room keeps what was told of it.
                        Err(_) => continue,
                    }
                }
                _ => {
                    kept.remove(&room_id);
                    if told.remove(&room_id).is_some() {
                        update.removed.push(room_id);
                    }
                    continue;
                }
            };
            if !summary.is_invitation
                && summary.last_message.is_none()
                && looked_back.insert(room_id.clone())
            {
                look_backs.spawn(look_back(
                    client.clone(),
                    room_id.clone(),
                    look_back_turns.clone(),
                ));
            }
            if told.get(&room_id) != Some(&summary) {
                told.insert(room_id, summary.clone());
                update.rooms.push(summary);
            }
        }
        if stale.account_data {
            for event_type in &request.account_data {
                let content = client
                    .account()
                    .account_data_raw(GlobalAccountDataEventType::from(event_type.as_str()))
                    .await;
                let Ok(Some(content)) = content else { continue };
                let Ok(content) = content.deserialize_as_unchecked::<Value>() else {
                    continue;
                };
                if told_account_data.get(event_type) != Some(&content) {
                    told_account_data.insert(event_type.clone(), content.clone());
                    update.account_data.insert(event_type.clone(), content);
                }
            }
        }
        if (is_first || update != RoomsUpdate::default()) && updates.send(update).await.is_err() {
            return;
        }
        is_first = false;
    }
}

/// Brings older events, from the store or else the homeserver, until one is a message. Tells whether it could.
async fn look_back(
    client: Client,
    room_id: OwnedRoomId,
    turns: Arc<Semaphore>,
) -> (OwnedRoomId, bool) {
    let _turn = turns.acquire().await;
    let Ok(cache) = cached(&client, &room_id).await else {
        return (room_id, false);
    };
    for _ in 0..LOOK_BACK_BATCHES {
        match cache.pagination().run_backwards_once(LOOK_BACK_BATCH).await {
            Ok(found) if found.reached_start || found.events.iter().any(is_message) => break,
            Ok(_) => {}
            Err(_) => return (room_id, false),
        }
    }
    (room_id, true)
}

async fn summarize(room: &Room, request: &RoomsRequest) -> Result<RoomSummary> {
    let mut members = Vec::new();
    for member in room
        .members_no_sync(RoomMemberships::ACTIVE)
        .await
        .map_err(sdk)?
    {
        let since = match &**member.event() {
            MemberEvent::Sync(event) => Some(event.origin_server_ts().get().into()),
            MemberEvent::Stripped(_) => None,
        };
        members.push(RoomMember {
            user_id: member.user_id().to_string(),
            display_name: member.display_name().map(str::to_owned),
            avatar_url: member.avatar_url().map(ToString::to_string),
            since,
            is_invited: RoomMemberships::INVITE.matches(member.membership()),
            power_level: match member.power_level() {
                matrix_sdk::ruma::events::room::power_levels::UserPowerLevel::Int(level) => {
                    level.into()
                }
                _ => i64::MAX,
            },
        });
    }
    // The store gives them in no order of its own, and a summary is compared with the one before.
    members.sort_by(|a, b| a.user_id.cmp(&b.user_id));

    let mut state = Vec::new();
    for event_type in &request.state {
        for event in room
            .get_state_events(StateEventType::from(event_type.as_str()))
            .await
            .map_err(sdk)?
        {
            let RawAnySyncOrStrippedState::Sync(event) = event else {
                continue;
            };
            let (Ok(Some(state_key)), Ok(Some(content)), Ok(Some(sender)), Ok(Some(sent_at))) = (
                event.get_field("state_key"),
                event.get_field("content"),
                event.get_field("sender"),
                event.get_field("origin_server_ts"),
            ) else {
                continue;
            };
            state.push(StateContent {
                event_type: event_type.clone(),
                state_key,
                content,
                sender,
                sent_at,
            });
        }
    }
    state.sort_by(|a, b| (&a.event_type, &a.state_key).cmp(&(&b.event_type, &b.state_key)));

    let mut account_data = BTreeMap::new();
    for event_type in &request.room_account_data {
        if let Some(content) = room_account_data(room, event_type).await? {
            account_data.insert(event_type.clone(), content);
        }
    }

    let created_at = match room
        .get_state_event(StateEventType::RoomCreate, "")
        .await
        .map_err(sdk)?
    {
        Some(RawAnySyncOrStrippedState::Sync(event)) => {
            event.get_field("origin_server_ts").map_err(sdk)?
        }
        _ => None,
    };
    let is_invitation = room.state() == RoomState::Invited;
    let last_message = if is_invitation {
        None
    } else {
        last_message(room, request).await?
    };
    Ok(RoomSummary {
        room_id: room.room_id().to_owned(),
        is_invitation,
        room_type: room.room_type().map(|room_type| room_type.to_string()),
        aliases: room
            .canonical_alias()
            .into_iter()
            .chain(room.alt_aliases())
            .map(|alias| alias.to_string())
            .collect(),
        name: room.name(),
        avatar_url: room.avatar_url().map(|url| url.to_string()),
        created_at,
        members,
        last_message,
        unread_count: room
            .num_unread_notifications()
            .max(room.num_unread_mentions()),
        is_marked_unread: room.is_marked_unread(),
        state,
        account_data,
    })
}

async fn room_account_data(room: &Room, event_type: &str) -> Result<Option<Value>> {
    let event = room
        .account_data(RoomAccountDataEventType::from(event_type))
        .await
        .map_err(sdk)?;
    match event {
        Some(event) => event.get_field("content").map_err(sdk),
        None => Ok(None),
    }
}

async fn last_message(room: &Room, request: &RoomsRequest) -> Result<Option<LastMessage>> {
    let removed: HashSet<String> = match &request.removed_messages {
        Some(event_type) => room_account_data(room, event_type)
            .await?
            .and_then(|content| serde_json::from_value(content.get("event_ids")?.clone()).ok())
            .unwrap_or_default(),
        None => HashSet::new(),
    };
    let client = room.client();
    let events = cached(&client, room.room_id())
        .await?
        .events()
        .await
        .map_err(sdk)?;
    let Some((index, event, event_id)) =
        events.iter().enumerate().rev().find_map(|(index, event)| {
            let event_id = event.event_id()?;
            (is_message(event) && !removed.contains(event_id.as_str()))
                .then_some((index, event, event_id))
        })
    else {
        return Ok(None);
    };
    let (Some(sender), Some(sent_at)) = (event.sender(), event.timestamp()) else {
        return Ok(None);
    };
    let redactions = redactions(&events);
    let message = if is_redacted(event) || redactions.contains_key(event_id.as_str()) {
        None
    } else {
        let mut message = shown(event)?;
        if let Message::Content(content) = &mut message
            && let Some(edited) = last_edit(&events[index + 1..], &sender, event_id, &redactions)
        {
            content["content"] = edited;
        }
        Some(message)
    };

    let mut read_by = HashSet::new();
    for event in &events[index..] {
        read_by.extend(event.sender().filter(|_| !is_membership(event)));
        let Some(event_id) = event.event_id() else {
            continue;
        };
        for thread in [ReceiptThread::Unthreaded, ReceiptThread::Main] {
            for receipt in [ReceiptType::Read, ReceiptType::ReadPrivate] {
                let receipts = room
                    .load_event_receipts(receipt, &thread, event_id)
                    .await
                    .map_err(sdk)?;
                read_by.extend(receipts.into_iter().map(|(user_id, _)| user_id));
            }
        }
    }
    let own_id = client.user_id().ok_or(BridgeError::NotVerified)?;
    let is_read = read_by.contains(own_id);
    let mut readers = Vec::new();
    if sender == own_id {
        readers.extend(
            read_by
                .iter()
                .filter(|user_id| *user_id != own_id)
                .map(ToString::to_string),
        );
        readers.sort();
    }
    Ok(Some(LastMessage {
        event_id: event_id.to_string(),
        sender: sender.to_string(),
        sent_at: sent_at.get().into(),
        message,
        is_read,
        readers,
    }))
}

pub(crate) fn event_type(event: &TimelineEvent) -> Option<String> {
    event.raw().get_field("type").ok()?
}

/// What an event says it does to another one. An encrypted event says it in clear.
pub(crate) fn relation(event: &TimelineEvent) -> Option<Value> {
    let mut content: Value = event.raw().get_field("content").ok()??;
    Some(content.get_mut("m.relates_to")?.take())
}

fn is_edit(event: &TimelineEvent) -> bool {
    relation(event).is_some_and(|relation| relation["rel_type"] == "m.replace")
}

/// Whether a list shows it as what was last said, also when it cannot be read or was taken back.
fn is_message(event: &TimelineEvent) -> bool {
    matches!(
        event_type(event).as_deref(),
        Some("m.room.message" | "m.sticker" | "m.room.encrypted")
    ) && !is_edit(event)
}

/// Coming and going says nothing about having read.
pub(crate) fn is_membership(event: &TimelineEvent) -> bool {
    event_type(event).as_deref() == Some("m.room.member")
}

fn is_redacted(event: &TimelineEvent) -> bool {
    matches!(
        event.raw().get_field::<Value>("unsigned"),
        Ok(Some(unsigned)) if unsigned.get("redacted_because").is_some()
    )
}

/// The content of the last edit of a message, by its sender from a device they signed.
fn last_edit(
    later: &[TimelineEvent],
    sender: &UserId,
    event_id: &EventId,
    redactions: &HashMap<String, TakenBack>,
) -> Option<Value> {
    later.iter().rev().find_map(|event| {
        let relation = relation(event)?;
        if relation["rel_type"] != "m.replace"
            || relation["event_id"] != event_id.as_str()
            || event.sender()? != sender
            || redactions.contains_key(event.event_id()?.as_str())
        {
            return None;
        }
        let Message::Content(mut edit) = shown(event).ok()? else {
            return None;
        };
        Some(edit["content"].get_mut("m.new_content")?.take())
    })
}
