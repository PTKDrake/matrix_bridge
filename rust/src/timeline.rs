//! The messages of one room, for the screen that shows them, kept up to date.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use matrix_sdk::{
    Client, Room, RoomMemberships,
    deserialized_responses::{TimelineEvent, TimelineEventKind},
    event_cache::RoomEventCache,
    ruma::{
        EventId, RoomId,
        api::client::receipt::create_receipt::v3::ReceiptType as SentReceipt,
        events::receipt::{ReceiptThread, ReceiptType},
    },
};
use serde_json::Value;
use tokio::sync::{
    broadcast::error::{RecvError, TryRecvError},
    mpsc,
};

use crate::{
    BridgeClient, Message,
    client::shown,
    error::{Result, sdk},
    rooms::{cached, event_type, is_membership, relation},
    sending::{Outbox, PendingMessage},
};

/// One sync brings many changes; they are told together.
const SETTLE: Duration = Duration::from_millis(50);
/// How many batches are asked for until one has something to show.
const OLDER_BATCHES: usize = 10;
/// How far, and how long, the messages missed while away are looked for to join them with those before.
const REJOIN_BATCHES: usize = 6;
const REJOIN_BATCH: u16 = 50;
const REJOIN_WAIT: Duration = Duration::from_secs(5);

/// Replaces `removed` items from `index` on with `items`. The first update has everything the device holds.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TimelineUpdate {
    pub index: usize,
    pub removed: usize,
    pub items: Vec<TimelineItem>,
    /// All that this device has yet to send, the oldest first. They come after the items.
    pub pending: Vec<PendingMessage>,
    /// Who else is typing now.
    pub typing: Vec<String>,
    /// The device was away for so many messages that the items before them are gone from the timeline. `load_older`
    /// brings them back, also after it told that there were no more.
    pub was_cut: bool,
}

/// An event of the room, oldest first. Edits and reactions are part of what they are about, not items.
#[derive(Debug, Clone, PartialEq)]
pub struct TimelineItem {
    pub event_id: String,
    /// The one it had as a pending message of this timeline.
    pub transaction_id: Option<String>,
    pub sender: String,
    /// In milliseconds, as every time here.
    pub sent_at: u64,
    /// The event with its last edit applied; none for a message taken back. A state event stays, with what is left of it.
    pub message: Option<Message>,
    /// False for state events, which never are, and for a message sent in clear: the homeserver could have written it.
    pub is_encrypted: bool,
    pub is_edited: bool,
    pub taken_back: Option<TakenBack>,
    /// In the order they came.
    pub reactions: Vec<Reaction>,
    /// Who read up to this item and no further, the user too. Someone who read less than what is loaded is on no item.
    pub readers: Vec<Reader>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TakenBack {
    pub by: String,
    pub at: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reaction {
    pub event_id: String,
    pub sender: String,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reader {
    pub user_id: String,
    pub at: Option<u64>,
}

impl BridgeClient {
    /// Follows the messages of a room, starting with what the store has. A room has one timeline: a new one ends the
    /// one before.
    pub fn timeline(&self, room_id: &RoomId) -> Result<mpsc::Receiver<TimelineUpdate>> {
        let room = self.room(room_id)?;
        let (updates, receiver) = mpsc::channel(8);
        let task = tokio::spawn(async move {
            // It fails only when the store cannot be read at all; the receiver then ends.
            let _ = follow(room, updates).await;
        });
        let mut timelines = self.timelines.lock().expect("timelines lock");
        timelines.retain(|_, task| !task.is_finished());
        if let Some(before) = timelines.insert(room_id.to_owned(), task) {
            before.abort();
        }
        Ok(receiver)
    }

    /// Brings older messages into the timeline, from the store or else the homeserver. Tells whether there are more.
    pub async fn load_older(&self, room_id: &RoomId, count: u16) -> Result<bool> {
        let cache = cached(&self.client, room_id).await?;
        for _ in 0..OLDER_BATCHES {
            let found = cache
                .pagination()
                .run_backwards_once(count)
                .await
                .map_err(sdk)?;
            if found.reached_start {
                return Ok(false);
            }
            if found.events.iter().any(is_item) {
                break;
            }
        }
        Ok(true)
    }

    /// Marks a room as read up to one event. With `private`, the others are not told. The homeserver keeps what the user
    /// read further, as on another device.
    pub async fn mark_read_to(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        private: bool,
    ) -> Result<()> {
        let room = self.room(room_id)?;
        let receipt = if private {
            SentReceipt::ReadPrivate
        } else {
            SentReceipt::Read
        };
        // It clears the mark of the user as well.
        room.send_single_receipt(receipt, ReceiptThread::Unthreaded, event_id.to_owned())
            .await
            .map_err(sdk)
    }
}

/// After missing many messages the SDK keeps only the newest: loads back until `event_id` is there again.
async fn rejoin(cache: &RoomEventCache, event_id: &str) -> Result<()> {
    for _ in 0..REJOIN_BATCHES {
        let found = cache
            .pagination()
            .run_backwards_once(REJOIN_BATCH)
            .await
            .map_err(sdk)?;
        if found.reached_start || has(&found.events, event_id) {
            break;
        }
    }
    Ok(())
}

fn has(events: &[TimelineEvent], event_id: &str) -> bool {
    events
        .iter()
        .any(|event| event.event_id().is_some_and(|id| id == event_id))
}

async fn follow(room: Room, updates: mpsc::Sender<TimelineUpdate>) -> Result<()> {
    let client = room.client();
    let cache = cached(&client, room.room_id()).await?;
    // While it is subscribed to, the SDK keeps every event that was loaded.
    let (_, mut events) = cache.subscribe().await.map_err(sdk)?;
    let mut synced = room.subscribe_to_updates();
    let (_typing_handler, mut typing) = room.subscribe_to_typing_notifications();

    let mut outbox = Outbox::open(room.clone()).await?;

    let mut told: Vec<TimelineItem> = Vec::new();
    let mut told_pending: Vec<PendingMessage> = Vec::new();
    let mut told_typing = Vec::new();
    let mut now_typing: Vec<String> = Vec::new();
    let mut is_first = true;
    loop {
        // When the store fails, the app keeps what it was told until the next change.
        let now = current(&client, &room, &cache, told.first(), &mut outbox).await;
        let (items, pending, was_cut) =
            now.unwrap_or_else(|_| (told.clone(), told_pending.clone(), false));
        let mut update = splice(&told, &items);
        update.was_cut = was_cut;
        if is_first
            || update.removed > 0
            || !update.items.is_empty()
            || pending != told_pending
            || now_typing != told_typing
        {
            update.typing.clone_from(&now_typing);
            update.pending.clone_from(&pending);
            if updates.send(update).await.is_err() {
                return Ok(());
            }
            told = items;
            told_pending = pending;
            told_typing.clone_from(&now_typing);
            is_first = false;
        }

        tokio::select! {
            () = updates.closed() => return Ok(()),
            update = events.recv() => if is_closed(&update) { return Ok(()) },
            update = synced.recv() => if is_closed(&update) { return Ok(()) },
            is_open = outbox.changed() => if !is_open { return Ok(()) },
            update = typing.recv() => match update {
                Ok(users) => now_typing = users.iter().map(ToString::to_string).collect(),
                Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return Ok(()),
            },
        }
        tokio::time::sleep(SETTLE).await;
        // What came meanwhile is read with it; having missed some changes nothing.
        while !matches!(
            events.try_recv(),
            Err(TryRecvError::Empty | TryRecvError::Closed)
        ) {}
        while !matches!(
            synced.try_recv(),
            Err(TryRecvError::Empty | TryRecvError::Closed)
        ) {}
        while let Ok(users) = typing.try_recv() {
            now_typing = users.iter().map(ToString::to_string).collect();
        }
    }
}

/// The items and what is pending now, and whether `oldest`, the first of the items before, could not be kept.
async fn current(
    client: &Client,
    room: &Room,
    cache: &RoomEventCache,
    oldest: Option<&TimelineItem>,
    outbox: &mut Outbox,
) -> Result<(Vec<TimelineItem>, Vec<PendingMessage>, bool)> {
    let mut events = cache.events().await.map_err(sdk)?;
    let mut was_cut = false;
    if let Some(oldest) = oldest
        && !has(&events, &oldest.event_id)
    {
        // With no answer in time, what is new is told without what was before.
        let _ = tokio::time::timeout(REJOIN_WAIT, rejoin(cache, &oldest.event_id)).await;
        events = cache.events().await.map_err(sdk)?;
        was_cut = !has(&events, &oldest.event_id);
    }
    let pending = outbox.beside(&events).await?;
    let mut items = read(client, room, events).await?;
    for item in &mut items {
        item.transaction_id = outbox.transaction_id(&item.event_id);
    }
    Ok((items, pending, was_cut))
}

fn is_closed<T>(update: &std::result::Result<T, RecvError>) -> bool {
    matches!(update, Err(RecvError::Closed))
}

/// The smallest run of items that changed: one at the end for a new message, many at the start for older ones.
fn splice(before: &[TimelineItem], after: &[TimelineItem]) -> TimelineUpdate {
    let shorter = before.len().min(after.len());
    let index = (0..shorter)
        .take_while(|&index| before[index] == after[index])
        .count();
    let same_end = (0..shorter - index)
        .take_while(|&back| before[before.len() - 1 - back] == after[after.len() - 1 - back])
        .count();
    TimelineUpdate {
        index,
        removed: before.len() - index - same_end,
        items: after[index..after.len() - same_end].to_vec(),
        pending: Vec::new(),
        typing: Vec::new(),
        was_cut: false,
    }
}

async fn read(
    client: &Client,
    room: &Room,
    events: Vec<TimelineEvent>,
) -> Result<Vec<TimelineItem>> {
    let mut edits: HashMap<String, Vec<&TimelineEvent>> = HashMap::new();
    let mut reactions: HashMap<String, Vec<Reaction>> = HashMap::new();
    let mut seen_reactions = HashSet::new();
    let mut items: Vec<TimelineItem> = Vec::new();
    // Where each event is among the items: what is no item counts as the one before it.
    let mut places = HashMap::new();
    let mut read_to: HashMap<String, (usize, Option<u64>)> = HashMap::new();

    let redactions = redactions(&events);
    for (order, event) in events.iter().enumerate() {
        let (Some(event_id), Some(sender), Some(sent_at)) =
            (event.event_id(), event.sender(), event.timestamp())
        else {
            continue;
        };
        let sent_at: u64 = sent_at.get().into();
        if is_item(event) {
            let taken_back =
                taken_back(event).or_else(|| redactions.get(event_id.as_str()).cloned());
            items.push(item(
                event,
                event_id,
                sender.to_string(),
                sent_at,
                taken_back,
            ));
        } else if !redactions.contains_key(event_id.as_str())
            && let Some(relation) = relation(event)
            && let Some(target) = relation["event_id"].as_str()
        {
            if relation["rel_type"] == "m.replace" {
                edits.entry(target.to_owned()).or_default().push(event);
            } else if let Some(key) = relation["key"].as_str()
                && !matches!(content(event), Message::Undecryptable | Message::UntrustedDevice)
                // Two devices may have sent the same one.
                && seen_reactions.insert((target.to_owned(), sender.to_string(), key.to_owned()))
            {
                reactions
                    .entry(target.to_owned())
                    .or_default()
                    .push(Reaction {
                        event_id: event_id.to_string(),
                        sender: sender.to_string(),
                        key: key.to_owned(),
                    });
            }
        }
        places.insert(event_id.to_owned(), (order, items.len()));
        // Writing is having read; coming and going says nothing about it.
        if !is_membership(event) {
            read_to.insert(sender.to_string(), (order, Some(sent_at)));
        }
    }

    for item in &mut items {
        if item.taken_back.is_some()
            || matches!(&item.message, Some(Message::Content(event)) if is_state(event))
        {
            continue;
        }
        item.reactions = reactions.remove(&item.event_id).unwrap_or_default();
        if let Some(Message::Content(shown)) = &mut item.message
            && let Some(edited) = edits
                .get(&item.event_id)
                .into_iter()
                .flatten()
                .rev()
                .find_map(|edit| edited(edit, &item.sender, item.is_encrypted))
        {
            // What the message answers is not changed by an edit, which does not repeat it.
            let relation = shown["content"].get("m.relates_to").cloned();
            shown["content"] = edited;
            if let Some(content) = shown["content"].as_object_mut() {
                content.remove("m.relates_to");
                if let Some(relation) = relation {
                    content.insert("m.relates_to".to_owned(), relation);
                }
            }
            item.is_edited = true;
        }
    }

    let own_id = client.user_id();
    let members = room
        .members_no_sync(RoomMemberships::JOIN)
        .await
        .map_err(sdk)?;
    let present: HashSet<_> = members
        .iter()
        .map(|member| member.user_id().to_string())
        .collect();
    for member in &members {
        let user_id = member.user_id();
        let mut types = vec![ReceiptType::Read];
        if Some(user_id) == own_id {
            types.push(ReceiptType::ReadPrivate);
        }
        for receipt_type in types {
            for thread in [ReceiptThread::Unthreaded, ReceiptThread::Main] {
                let Some((event_id, receipt)) = room
                    .load_user_receipt(receipt_type.clone(), &thread, user_id)
                    .await
                    .map_err(sdk)?
                else {
                    continue;
                };
                let Some(&(order, _)) = places.get(&event_id) else {
                    continue;
                };
                let known = read_to.entry(user_id.to_string()).or_insert((order, None));
                if order >= known.0 {
                    *known = (order, receipt.ts.map(|at| at.get().into()));
                }
            }
        }
    }
    let count_at: HashMap<usize, usize> = places.into_values().collect();
    for (user_id, (order, at)) in read_to {
        if present.contains(&user_id)
            && let Some(item) = count_at[&order]
                .checked_sub(1)
                .and_then(|index| items.get_mut(index))
        {
            item.readers.push(Reader { user_id, at });
        }
    }
    for item in &mut items {
        // A map gives them in no order of its own, and items are compared with those before.
        item.readers.sort_by(|a, b| a.user_id.cmp(&b.user_id));
    }
    Ok(items)
}

fn item(
    event: &TimelineEvent,
    event_id: &EventId,
    sender: String,
    sent_at: u64,
    taken_back: Option<TakenBack>,
) -> TimelineItem {
    let message = content(event);
    let is_kept =
        taken_back.is_none() || matches!(&message, Message::Content(event) if is_state(event));
    TimelineItem {
        event_id: event_id.to_string(),
        transaction_id: None,
        sender,
        sent_at,
        message: is_kept.then_some(message),
        is_encrypted: is_encrypted(event),
        is_edited: false,
        taken_back,
        reactions: Vec::new(),
        readers: Vec::new(),
    }
}

fn is_encrypted(event: &TimelineEvent) -> bool {
    !matches!(event.kind, TimelineEventKind::PlainText { .. })
        || event_type(event).as_deref() == Some("m.room.encrypted")
}

/// What an event says, also one sent in clear.
fn content(event: &TimelineEvent) -> Message {
    if is_encrypted(event) {
        return shown(event).unwrap_or(Message::Undecryptable);
    }
    event
        .raw()
        .deserialize_as_unchecked()
        .map_or(Message::Undecryptable, Message::Content)
}

fn is_state(event: &Value) -> bool {
    event.get("state_key").is_some()
}

/// Edits, reactions and taking back change another event. A state event never does, whatever it says.
fn is_item(event: &TimelineEvent) -> bool {
    if matches!(event.raw().get_field::<Value>("state_key"), Ok(Some(_))) {
        return true;
    }
    !matches!(
        event_type(event).as_deref(),
        None | Some("m.reaction" | "m.room.redaction")
    ) && !relation(event).is_some_and(|relation| {
        relation["rel_type"] == "m.replace" || relation["rel_type"] == "m.annotation"
    })
}

fn taken_back(event: &TimelineEvent) -> Option<TakenBack> {
    let unsigned: Value = event.raw().get_field("unsigned").ok()??;
    let redaction = unsigned.get("redacted_because")?;
    Some(TakenBack {
        by: redaction["sender"].as_str().unwrap_or_default().to_owned(),
        at: redaction["origin_server_ts"].as_u64().unwrap_or_default(),
    })
}

/// The events that were taken back among `events`. The SDK leaves one as it is when its content is not what Matrix allows,
/// such as a number with a fraction, which the homeserver cannot see in an encrypted event.
///
/// An encrypted event takes nothing back: the homeserver could not check whether its sender may.
pub(crate) fn redactions(events: &[TimelineEvent]) -> HashMap<String, TakenBack> {
    events
        .iter()
        .filter(|event| {
            !is_encrypted(event) && event_type(event).as_deref() == Some("m.room.redaction")
        })
        .filter_map(|event| {
            let raw = event.raw();
            let target = raw.get_field::<String>("redacts").ok().flatten();
            let target = target.or_else(|| {
                let content: Value = raw.get_field("content").ok()??;
                Some(content.get("redacts")?.as_str()?.to_owned())
            })?;
            let taken_back = TakenBack {
                by: event.sender()?.to_string(),
                at: event.timestamp()?.get().into(),
            };
            Some((target, taken_back))
        })
        .collect()
}

/// The new content, when it is by the sender of the message and as well protected as that was.
fn edited(edit: &TimelineEvent, sender: &str, was_encrypted: bool) -> Option<Value> {
    if edit.sender()?.as_str() != sender || (was_encrypted && !is_encrypted(edit)) {
        return None;
    }
    let Message::Content(mut edit) = content(edit) else {
        return None;
    };
    if edit["type"] != "m.room.message" {
        return None;
    }
    Some(edit["content"].get_mut("m.new_content")?.take())
}

#[cfg(test)]
mod tests {
    use super::{TimelineItem, TimelineUpdate, splice};

    fn items(ids: &str) -> Vec<TimelineItem> {
        ids.chars()
            .map(|id| TimelineItem {
                event_id: id.to_string(),
                transaction_id: None,
                sender: String::new(),
                sent_at: 0,
                message: None,
                is_encrypted: true,
                is_edited: false,
                taken_back: None,
                reactions: Vec::new(),
                readers: Vec::new(),
            })
            .collect()
    }

    #[test]
    fn an_update_has_only_what_changed() {
        for (before, after, index, removed, new) in [
            ("", "abc", 0, 0, "abc"),
            ("abc", "abcd", 3, 0, "d"),
            ("abc", "xyabc", 0, 0, "xy"),
            ("abc", "axc", 1, 1, "x"),
            ("aa", "aaa", 2, 0, "a"),
            ("abc", "", 0, 3, ""),
            ("abc", "abc", 3, 0, ""),
        ] {
            let expected = TimelineUpdate {
                index,
                removed,
                items: items(new),
                pending: Vec::new(),
                typing: Vec::new(),
                was_cut: false,
            };
            assert_eq!(splice(&items(before), &items(after)), expected);
        }
    }
}
