use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupStateType {
    Idle,
    Waiting,
    Paused,
    Playing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommandType {
    Unpause,
    Pause,
    Stop,
    Seek,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepeatMode {
    RepeatNone,
    RepeatOne,
    RepeatAll,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShuffleMode {
    Sorted,
    Shuffle,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueItemInput {
    #[serde(rename = "ref")]
    pub item_ref: String,
    pub runtime_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaylistItem {
    pub playlist_item_id: String,
    #[serde(rename = "ref")]
    pub item_ref: String,
    pub runtime_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueSnapshot {
    pub reason: String,
    pub last_update: i64,
    pub playlist: Vec<PlaylistItem>,
    pub playing_index: isize,
    pub start_position_ms: u64,
    pub is_playing: bool,
    pub shuffle_mode: ShuffleMode,
    pub repeat_mode: RepeatMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupCommand {
    pub playlist_item_id: String,
    pub when: i64,
    pub position_ms: u64,
    pub command: CommandType,
    pub emitted_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMember {
    pub id: String,
    pub name: String,
    pub ping: u64,
    pub buffering: bool,
    pub ignore_wait: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum GroupRequest {
    Play {
        items: Vec<QueueItemInput>,
        index: usize,
        #[serde(rename = "startMs")]
        start_ms: f64,
    },
    SetPlaylistItem {
        #[serde(rename = "playlistItemId")]
        playlist_item_id: String,
    },
    RemoveFromPlaylist {
        #[serde(rename = "playlistItemIds")]
        playlist_item_ids: Vec<String>,
        #[serde(rename = "clearPlaylist")]
        clear_playlist: bool,
        #[serde(rename = "clearPlayingItem")]
        clear_playing_item: bool,
    },
    MovePlaylistItem {
        #[serde(rename = "playlistItemId")]
        playlist_item_id: String,
        #[serde(rename = "newIndex")]
        new_index: usize,
    },
    Queue {
        items: Vec<QueueItemInput>,
        mode: String,
    },
    Unpause,
    Pause,
    Stop,
    Seek {
        #[serde(rename = "positionMs")]
        position_ms: f64,
    },
    Buffer {
        when: f64,
        #[serde(rename = "positionMs")]
        position_ms: f64,
        #[serde(rename = "isPlaying")]
        is_playing: bool,
        #[serde(rename = "playlistItemId")]
        playlist_item_id: String,
    },
    Ready {
        when: f64,
        #[serde(rename = "positionMs")]
        position_ms: f64,
        #[serde(rename = "isPlaying")]
        is_playing: bool,
        #[serde(rename = "playlistItemId")]
        playlist_item_id: String,
    },
    NextItem {
        #[serde(rename = "playlistItemId")]
        playlist_item_id: String,
    },
    PreviousItem {
        #[serde(rename = "playlistItemId")]
        playlist_item_id: String,
    },
    SetRepeatMode {
        mode: RepeatMode,
    },
    SetShuffleMode {
        mode: ShuffleMode,
    },
    IgnoreWait {
        #[serde(rename = "ignoreWait")]
        ignore_wait: bool,
    },
}

impl GroupRequest {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Play { .. } => "Play",
            Self::SetPlaylistItem { .. } => "SetPlaylistItem",
            Self::RemoveFromPlaylist { .. } => "RemoveFromPlaylist",
            Self::MovePlaylistItem { .. } => "MovePlaylistItem",
            Self::Queue { .. } => "Queue",
            Self::Unpause => "Unpause",
            Self::Pause => "Pause",
            Self::Stop => "Stop",
            Self::Seek { .. } => "Seek",
            Self::Buffer { .. } => "Buffer",
            Self::Ready { .. } => "Ready",
            Self::NextItem { .. } => "NextItem",
            Self::PreviousItem { .. } => "PreviousItem",
            Self::SetRepeatMode { .. } => "SetRepeatMode",
            Self::SetShuffleMode { .. } => "SetShuffleMode",
            Self::IgnoreWait { .. } => "IgnoreWait",
        }
    }

    pub fn is_uncontrolled(&self) -> bool {
        matches!(
            self,
            Self::Buffer { .. } | Self::Ready { .. } | Self::IgnoreWait { .. }
        )
    }
}

#[derive(Debug, Clone)]
pub enum GroupEvent {
    Command(GroupCommand),
    Queue(QueueSnapshot),
    State {
        state: GroupStateType,
        reason: String,
    },
}

fn new_playlist_item_id() -> String {
    Uuid::new_v4().simple().to_string()
}

#[derive(Debug, Clone)]
pub struct SyncGroup {
    pub state: GroupStateType,
    pub playlist: Vec<PlaylistItem>,
    pub playing_index: isize,
    pub position_ms: u64,
    pub position_at_ms: i64,
    pub shuffle_mode: ShuffleMode,
    pub repeat_mode: RepeatMode,
    pub last_queue_reason: String,
    pub last_queue_update_ms: i64,
    pub members: HashMap<String, GroupMember>,
}

impl Default for SyncGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl SyncGroup {
    pub fn new() -> Self {
        let now = Utc::now().timestamp_millis();
        Self {
            state: GroupStateType::Idle,
            playlist: Vec::new(),
            playing_index: -1,
            position_ms: 0,
            position_at_ms: now,
            shuffle_mode: ShuffleMode::Sorted,
            repeat_mode: RepeatMode::RepeatNone,
            last_queue_reason: "NewPlaylist".to_string(),
            last_queue_update_ms: now,
            members: HashMap::new(),
        }
    }

    pub fn playing_item(&self) -> Option<&PlaylistItem> {
        if self.playing_index < 0 {
            return None;
        }
        self.playlist.get(self.playing_index as usize)
    }

    pub fn playing_item_id(&self) -> String {
        self.playing_item()
            .map(|p| p.playlist_item_id.clone())
            .unwrap_or_default()
    }

    pub fn current_position_ms(&self) -> u64 {
        if self.state == GroupStateType::Playing {
            let elapsed = (Utc::now().timestamp_millis() - self.position_at_ms).max(0) as u64;
            self.position_ms.saturating_add(elapsed)
        } else {
            self.position_ms
        }
    }

    pub fn queue_snapshot(&self) -> QueueSnapshot {
        QueueSnapshot {
            reason: self.last_queue_reason.clone(),
            last_update: self.last_queue_update_ms,
            playlist: self.playlist.clone(),
            playing_index: self.playing_index,
            start_position_ms: self.current_position_ms(),
            is_playing: self.state == GroupStateType::Playing,
            shuffle_mode: self.shuffle_mode,
            repeat_mode: self.repeat_mode,
        }
    }

    pub fn add_member(&mut self, id: String, name: String) {
        self.members.insert(
            id.clone(),
            GroupMember {
                id,
                name,
                ping: 0,
                buffering: false,
                ignore_wait: false,
            },
        );
    }

    pub fn remove_member(&mut self, id: &str) {
        self.members.remove(id);
    }

    pub fn set_member_ping(&mut self, id: &str, rtt_ms: u64) {
        if let Some(m) = self.members.get_mut(id) {
            m.ping = rtt_ms;
        }
    }

    pub fn handle(&mut self, member_id: &str, req: GroupRequest) -> Vec<GroupEvent> {
        let now = Utc::now().timestamp_millis();
        let reason = req.type_name().to_string();
        let mut events = Vec::new();
        let prev_state = self.state;

        match req {
            GroupRequest::Play {
                items,
                index,
                start_ms,
            } => {
                self.playlist = items
                    .into_iter()
                    .map(|it| PlaylistItem {
                        playlist_item_id: new_playlist_item_id(),
                        item_ref: it.item_ref,
                        runtime_ms: it.runtime_ms,
                    })
                    .collect();
                self.playing_index = if self.playlist.is_empty() {
                    -1
                } else {
                    index.min(self.playlist.len().saturating_sub(1)) as isize
                };
                self.position_ms = start_ms.max(0.0).round() as u64;
                self.position_at_ms = now;
                self.state = if self.playing_index >= 0 {
                    GroupStateType::Playing
                } else {
                    GroupStateType::Idle
                };
                self.last_queue_reason = "NewPlaylist".to_string();
                self.last_queue_update_ms = now;
                events.push(GroupEvent::Queue(self.queue_snapshot()));
                events.push(GroupEvent::Command(GroupCommand {
                    playlist_item_id: self.playing_item_id(),
                    when: now + 150,
                    position_ms: self.position_ms,
                    command: CommandType::Unpause,
                    emitted_at: now,
                }));
            }
            GroupRequest::Queue { items, mode } => {
                let mut new_items: Vec<PlaylistItem> = items
                    .into_iter()
                    .map(|it| PlaylistItem {
                        playlist_item_id: new_playlist_item_id(),
                        item_ref: it.item_ref,
                        runtime_ms: it.runtime_ms,
                    })
                    .collect();
                if mode == "QueueNext" && self.playing_index >= 0 {
                    let insert_at =
                        ((self.playing_index as usize) + 1).min(self.playlist.len());
                    for (offset, it) in new_items.into_iter().enumerate() {
                        self.playlist.insert(insert_at + offset, it);
                    }
                    self.last_queue_reason = "QueueNext".to_string();
                } else {
                    self.playlist.append(&mut new_items);
                    self.last_queue_reason = "Queue".to_string();
                }
                self.last_queue_update_ms = now;
                events.push(GroupEvent::Queue(self.queue_snapshot()));
            }
            GroupRequest::SetPlaylistItem { playlist_item_id } => {
                if let Some(pos) = self
                    .playlist
                    .iter()
                    .position(|p| p.playlist_item_id == playlist_item_id)
                {
                    self.playing_index = pos as isize;
                    self.position_ms = 0;
                    self.position_at_ms = now;
                    self.last_queue_reason = "SetCurrentItem".to_string();
                    self.last_queue_update_ms = now;
                    events.push(GroupEvent::Queue(self.queue_snapshot()));
                }
            }
            GroupRequest::RemoveFromPlaylist {
                playlist_item_ids,
                clear_playlist,
                clear_playing_item,
            } => {
                if clear_playlist {
                    self.playlist.clear();
                    self.playing_index = -1;
                    self.state = GroupStateType::Idle;
                } else {
                    let cur_id = self.playing_item().map(|p| p.playlist_item_id.clone());
                    self.playlist
                        .retain(|p| !playlist_item_ids.contains(&p.playlist_item_id));
                    if clear_playing_item || self.playlist.is_empty() {
                        self.playing_index = -1;
                        self.state = GroupStateType::Idle;
                    } else if let Some(cid) = cur_id {
                        self.playing_index = self
                            .playlist
                            .iter()
                            .position(|p| p.playlist_item_id == cid)
                            .map(|i| i as isize)
                            .unwrap_or(0);
                    }
                }
                self.last_queue_reason = "RemoveItems".to_string();
                self.last_queue_update_ms = now;
                events.push(GroupEvent::Queue(self.queue_snapshot()));
            }
            GroupRequest::MovePlaylistItem {
                playlist_item_id,
                new_index,
            } => {
                if let Some(old_pos) = self
                    .playlist
                    .iter()
                    .position(|p| p.playlist_item_id == playlist_item_id)
                {
                    let cur_id = self.playing_item().map(|p| p.playlist_item_id.clone());
                    let item = self.playlist.remove(old_pos);
                    let dst = new_index.min(self.playlist.len());
                    self.playlist.insert(dst, item);
                    if let Some(cid) = cur_id {
                        if let Some(pos) = self
                            .playlist
                            .iter()
                            .position(|p| p.playlist_item_id == cid)
                        {
                            self.playing_index = pos as isize;
                        }
                    }
                    self.last_queue_reason = "MoveItem".to_string();
                    self.last_queue_update_ms = now;
                    events.push(GroupEvent::Queue(self.queue_snapshot()));
                }
            }
            GroupRequest::NextItem { playlist_item_id: _ } => {
                if !self.playlist.is_empty() {
                    let next = if self.playing_index < 0 {
                        0
                    } else {
                        ((self.playing_index as usize) + 1).min(self.playlist.len() - 1)
                    };
                    self.playing_index = next as isize;
                    self.position_ms = 0;
                    self.position_at_ms = now;
                    self.last_queue_reason = "NextItem".to_string();
                    self.last_queue_update_ms = now;
                    events.push(GroupEvent::Queue(self.queue_snapshot()));
                }
            }
            GroupRequest::PreviousItem { playlist_item_id: _ } => {
                if !self.playlist.is_empty() && self.playing_index > 0 {
                    self.playing_index -= 1;
                    self.position_ms = 0;
                    self.position_at_ms = now;
                    self.last_queue_reason = "PreviousItem".to_string();
                    self.last_queue_update_ms = now;
                    events.push(GroupEvent::Queue(self.queue_snapshot()));
                }
            }
            GroupRequest::Unpause => {
                self.position_ms = self.current_position_ms();
                self.position_at_ms = now;
                self.state = GroupStateType::Playing;
                events.push(GroupEvent::Command(GroupCommand {
                    playlist_item_id: self.playing_item_id(),
                    when: now + 100,
                    position_ms: self.position_ms,
                    command: CommandType::Unpause,
                    emitted_at: now,
                }));
            }
            GroupRequest::Pause => {
                self.position_ms = self.current_position_ms();
                self.position_at_ms = now;
                self.state = GroupStateType::Paused;
                events.push(GroupEvent::Command(GroupCommand {
                    playlist_item_id: self.playing_item_id(),
                    when: now,
                    position_ms: self.position_ms,
                    command: CommandType::Pause,
                    emitted_at: now,
                }));
            }
            GroupRequest::Stop => {
                self.position_ms = 0;
                self.position_at_ms = now;
                self.state = GroupStateType::Idle;
                events.push(GroupEvent::Command(GroupCommand {
                    playlist_item_id: self.playing_item_id(),
                    when: now,
                    position_ms: 0,
                    command: CommandType::Stop,
                    emitted_at: now,
                }));
            }
            GroupRequest::Seek { position_ms } => {
                self.position_ms = position_ms.max(0.0).round() as u64;
                self.position_at_ms = now;
                events.push(GroupEvent::Command(GroupCommand {
                    playlist_item_id: self.playing_item_id(),
                    when: now + 100,
                    position_ms: self.position_ms,
                    command: CommandType::Seek,
                    emitted_at: now,
                }));
            }
            GroupRequest::Buffer { position_ms, .. } => {
                if let Some(m) = self.members.get_mut(member_id) {
                    m.buffering = true;
                }
                if self.state == GroupStateType::Playing {
                    self.position_ms = position_ms.max(0.0).round() as u64;
                    self.position_at_ms = now;
                    self.state = GroupStateType::Waiting;
                    events.push(GroupEvent::Command(GroupCommand {
                        playlist_item_id: self.playing_item_id(),
                        when: now,
                        position_ms: self.position_ms,
                        command: CommandType::Pause,
                        emitted_at: now,
                    }));
                }
            }
            GroupRequest::Ready { position_ms, .. } => {
                if let Some(m) = self.members.get_mut(member_id) {
                    m.buffering = false;
                }
                let still_waiting = self
                    .members
                    .values()
                    .any(|m| m.buffering && !m.ignore_wait);
                if !still_waiting && self.state == GroupStateType::Waiting {
                    self.position_ms = position_ms.max(0.0).round() as u64;
                    self.position_at_ms = now;
                    self.state = GroupStateType::Playing;
                    events.push(GroupEvent::Command(GroupCommand {
                        playlist_item_id: self.playing_item_id(),
                        when: now + 100,
                        position_ms: self.position_ms,
                        command: CommandType::Unpause,
                        emitted_at: now,
                    }));
                }
            }
            GroupRequest::SetRepeatMode { mode } => {
                self.repeat_mode = mode;
                self.last_queue_reason = "RepeatMode".to_string();
                self.last_queue_update_ms = now;
                events.push(GroupEvent::Queue(self.queue_snapshot()));
            }
            GroupRequest::SetShuffleMode { mode } => {
                self.shuffle_mode = mode;
                self.last_queue_reason = "ShuffleMode".to_string();
                self.last_queue_update_ms = now;
                events.push(GroupEvent::Queue(self.queue_snapshot()));
            }
            GroupRequest::IgnoreWait { ignore_wait } => {
                if let Some(m) = self.members.get_mut(member_id) {
                    m.ignore_wait = ignore_wait;
                    if ignore_wait {
                        m.buffering = false;
                    }
                }
                if self.state == GroupStateType::Waiting
                    && !self.members.values().any(|m| m.buffering && !m.ignore_wait)
                {
                    self.position_ms = self.current_position_ms();
                    self.position_at_ms = now;
                    self.state = GroupStateType::Playing;
                    events.push(GroupEvent::Command(GroupCommand {
                        playlist_item_id: self.playing_item_id(),
                        when: now + 100,
                        position_ms: self.position_ms,
                        command: CommandType::Unpause,
                        emitted_at: now,
                    }));
                }
            }
        }

        if self.state != prev_state {
            events.push(GroupEvent::State {
                state: self.state,
                reason,
            });
        }
        events
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn play_pause_seek_lifecycle() {
        let mut g = SyncGroup::new();
        g.add_member("m1".to_string(), "Alice".to_string());
        let evs = g.handle(
            "m1",
            GroupRequest::Play {
                items: vec![QueueItemInput {
                    item_ref: "ref1".to_string(),
                    runtime_ms: 60_000.0,
                }],
                index: 0,
                start_ms: 1000.0,
            },
        );
        assert_eq!(g.state, GroupStateType::Playing);
        assert!(evs.iter().any(|e| matches!(e, GroupEvent::Queue(_))));
        let _ = g.handle("m1", GroupRequest::Pause);
        assert_eq!(g.state, GroupStateType::Paused);
        let seek_evs = g.handle("m1", GroupRequest::Seek { position_ms: 5000.0 });
        assert!(seek_evs.iter().any(|e| matches!(
            e,
            GroupEvent::Command(GroupCommand {
                command: CommandType::Seek,
                position_ms: 5000,
                ..
            })
        )));
    }
}
