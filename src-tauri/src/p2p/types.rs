use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum P2pConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Reconnecting,
    Error,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum P2pEvent {
    ConnectionStateChanged {
        state: P2pConnectionState,
        is_reconnection: bool,
    },
    PeerDiscovered {
        peer_id: String,
        nickname: Option<String>,
    },
    PeerExpired {
        peer_id: String,
    },
    MessageReceived {
        message: serde_json::Value,
    },
    PeerSubscribed {
        peer_id: String,
        topic: String,
    },
    PeerUnsubscribed {
        peer_id: String,
        topic: String,
    },
    Error {
        message: String,
    },
    DhtRecordFound {
        key: String,
        value: String,
    },
}

pub const TOPIC_PREFIX_GROUP: &str = "hula-group-";
pub const TOPIC_STATUS: &str = "hula-status";
pub const TOPIC_NOTIFY: &str = "hula-notify";

pub fn validate_topic_name(topic: &str) -> Result<(), String> {
    if topic.is_empty() {
        return Err("Topic name cannot be empty".to_string());
    }
    if !topic.starts_with("hula-") {
        return Err(format!(
            "Invalid topic name '{}': must start with 'hula-' prefix",
            topic
        ));
    }
    if topic.len() > 128 {
        return Err(format!(
            "Topic name too long ({} chars, max 128)",
            topic.len()
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct P2pConfig {
    pub listen_port: u16,
    pub bootstrap_nodes: Vec<String>,
    pub discovery_interval_ms: u64,
    pub heartbeat_interval_ms: u64,
}

impl Default for P2pConfig {
    fn default() -> Self {
        Self {
            listen_port: 0,
            bootstrap_nodes: Vec::new(),
            discovery_interval_ms: 5000,
            heartbeat_interval_ms: 10000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct P2pMessage {
    pub msg_type: String,
    pub data: serde_json::Value,
    pub timestamp: i64,
    pub msg_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerInfo {
    pub peer_id: String,
    pub nickname: Option<String>,
    pub avatar_hash: Option<String>,
    pub connected: bool,
    pub last_seen: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionHealth {
    pub is_healthy: bool,
    pub known_peers: usize,
    pub connected_peers: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingMessage {
    pub msg_id: String,
    pub data: serde_json::Value,
    pub target_peer: Option<String>,
    pub sent_at: i64,
    pub retry_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfflineMessage {
    pub target_peer_id: String,
    pub data: serde_json::Value,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UserStatus {
    Online,
    Offline,
    Busy,
    Away,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusMessage {
    pub peer_id: String,
    pub status: UserStatus,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationMessage {
    #[serde(rename = "type")]
    pub notification_type: String,
    pub data: serde_json::Value,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageFailedEvent {
    pub msg_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncRequest {
    pub last_message_timestamp: i64,
    pub room_ids: Vec<String>,
    pub requester_peer_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncResponse {
    pub messages: Vec<SyncMessageEntry>,
    pub responder_peer_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncMessageEntry {
    pub room_id: String,
    pub messages: Vec<serde_json::Value>,
    pub latest_timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistorySummaryRequest {
    pub peer_id: String,
    pub since_timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistorySummaryResponse {
    pub summaries: Vec<RoomSummary>,
    pub peer_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomSummary {
    pub room_id: String,
    pub message_count: i64,
    pub latest_timestamp: i64,
    pub earliest_timestamp: i64,
}
