use crate::p2p::discovery::DiscoveryService;
use crate::p2p::identity::IdentityManager;
use crate::p2p::messaging::{
    OfflineMessageStore, P2pMessageCodec, P2pMessageProtocol, deserialize_message,
    make_ack_response, serialize_message,
};
use crate::p2p::types::*;
use futures::StreamExt;
use libp2p::gossipsub::IdentTopic;
use libp2p::swarm::NetworkBehaviour;
use libp2p::PeerId;
use libp2p::Swarm;
use libp2p::SwarmBuilder;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tauri::{AppHandle, Emitter, Manager};
use tokio::sync::{Mutex, RwLock, mpsc};

#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p_swarm::derive_prelude")]
pub struct P2pBehaviour {
    pub mdns: libp2p::mdns::tokio::Behaviour,
    pub gossipsub: libp2p::gossipsub::Behaviour,
    pub kademlia: libp2p::kad::Behaviour<libp2p::kad::store::MemoryStore>,
    pub identify: libp2p::identify::Behaviour,
    pub request_response: libp2p::request_response::Behaviour<P2pMessageCodec>,
}

enum SwarmCommand {
    SendMessage {
        data: Vec<u8>,
        msg_id: String,
    },
    SendMessageToPeer {
        peer_id: PeerId,
        data: Vec<u8>,
        msg_id: String,
    },
    PublishMessage {
        topic: String,
        data: Vec<u8>,
    },
    SubscribeTopic {
        topic: String,
    },
    UnsubscribeTopic {
        topic: String,
    },
    Bootstrap,
    PutRecord {
        key: String,
        value: Vec<u8>,
    },
    GetRecord {
        key: String,
    },
    AddBootstrap {
        address: String,
    },
    BroadcastStatus {
        data: Vec<u8>,
    },
    BroadcastNotification {
        data: Vec<u8>,
    },
    SendDirectMessage {
        peer_id: PeerId,
        data: Vec<u8>,
        msg_id: String,
    },
}

#[derive(Clone)]
pub struct P2pNode {
    app_handle: AppHandle,
    identity: Arc<RwLock<IdentityManager>>,
    discovery: Arc<RwLock<DiscoveryService>>,
    state: Arc<RwLock<P2pConnectionState>>,
    should_stop: Arc<AtomicBool>,
    is_running: Arc<AtomicBool>,
    cmd_tx: Arc<Mutex<Option<mpsc::Sender<SwarmCommand>>>>,
    pending_messages: Arc<Mutex<HashMap<String, PendingMessage>>>,
    offline_store: Arc<Mutex<OfflineMessageStore>>,
    subscribed_topics: Arc<std::sync::RwLock<HashSet<String>>>,
    last_sync_timestamps: Arc<std::sync::RwLock<HashMap<String, i64>>>,
}

impl P2pNode {
    pub fn new(app_handle: AppHandle) -> Self {
        let identity = {
            let app_data_dir = app_handle
                .path()
                .app_data_dir()
                .expect("Failed to get app data directory");
            IdentityManager::load_or_create(&app_data_dir).unwrap_or_else(|e| {
                tracing::error!("Failed to load/create P2P identity: {}", e);
                panic!("Failed to load/create P2P identity: {}", e);
            })
        };

        tracing::info!(
            "P2pNode created with identity: {}",
            identity.peer_id()
        );

        Self {
            app_handle,
            identity: Arc::new(RwLock::new(identity)),
            discovery: Arc::new(RwLock::new(DiscoveryService::new())),
            state: Arc::new(RwLock::new(P2pConnectionState::Disconnected)),
            should_stop: Arc::new(AtomicBool::new(false)),
            is_running: Arc::new(AtomicBool::new(false)),
            cmd_tx: Arc::new(Mutex::new(None)),
            pending_messages: Arc::new(Mutex::new(HashMap::new())),
            offline_store: Arc::new(Mutex::new(OfflineMessageStore::new())),
            subscribed_topics: Arc::new(std::sync::RwLock::new(HashSet::new())),
            last_sync_timestamps: Arc::new(std::sync::RwLock::new(HashMap::new())),
        }
    }

    pub async fn start(&self, config: P2pConfig) -> anyhow::Result<()> {
        if self.is_running.load(Ordering::SeqCst) {
            tracing::warn!("P2pNode is already running");
            return Ok(());
        }

        *self.state.write().await = P2pConnectionState::Connecting;
        self.should_stop.store(false, Ordering::SeqCst);

        let keypair = self.identity.read().await.create_keypair()?;
        let local_peer_id = keypair.public().to_peer_id();
        tracing::info!("Starting P2P node with PeerId: {}", local_peer_id);

        let swarm = build_swarm(keypair)?;

        let listen_addr = format!("/ip4/0.0.0.0/tcp/{}", config.listen_port);
        let multiaddr = listen_addr.parse::<libp2p::Multiaddr>().map_err(|e| {
            anyhow::anyhow!("Failed to parse listen address '{}': {}", listen_addr, e)
        })?;

        let mut swarm = swarm;
        swarm.listen_on(multiaddr).map_err(|e| {
            anyhow::anyhow!("Failed to listen on '{}': {}", listen_addr, e)
        })?;

        for bootstrap in &config.bootstrap_nodes {
            if let Ok(addr) = bootstrap.parse::<libp2p::Multiaddr>() {
                if let Some(peer_id) = addr.iter().find_map(|p| match p {
                    libp2p::multiaddr::Protocol::P2p(peer_id) => Some(peer_id),
                    _ => None,
                }) {
                    swarm.add_peer_address(peer_id, addr.clone());
                    tracing::info!("Added bootstrap node: {}", bootstrap);
                    let dial_opts = libp2p_swarm::dial_opts::DialOpts::peer_id(peer_id)
                        .addresses(vec![])
                        .extend_addresses_through_behaviour()
                        .build();
                    if let Err(e) = swarm.dial(dial_opts) {
                        tracing::warn!("Failed to dial bootstrap node {}: {:?}", bootstrap, e);
                    }
                }
            }
        }

        let (cmd_tx, cmd_rx) = msc_channel(256);
        *self.cmd_tx.lock().await = Some(cmd_tx.clone());

        if let Err(e) = cmd_tx.send(SwarmCommand::SubscribeTopic { topic: TOPIC_STATUS.to_string() }).await {
            tracing::warn!("Failed to send subscribe command for status topic: {}", e);
        }
        if let Err(e) = cmd_tx.send(SwarmCommand::SubscribeTopic { topic: TOPIC_NOTIFY.to_string() }).await {
            tracing::warn!("Failed to send subscribe command for notify topic: {}", e);
        }

        let app_handle = self.app_handle.clone();
        let state = self.state.clone();
        let discovery = self.discovery.clone();
        let identity = self.identity.clone();
        let should_stop = self.should_stop.clone();
        let is_running = self.is_running.clone();
        let pending_messages = self.pending_messages.clone();
        let offline_store = self.offline_store.clone();
        let subscribed_topics = self.subscribed_topics.clone();
        let last_sync_timestamps = self.last_sync_timestamps.clone();

        tokio::spawn(async move {
            run_event_loop(
                swarm,
                cmd_rx,
                app_handle,
                state,
                discovery,
                identity,
                should_stop,
                is_running,
                pending_messages,
                offline_store,
                subscribed_topics,
                last_sync_timestamps,
            )
            .await;
        });

        {
            let retry_app_handle = self.app_handle.clone();
            let retry_cmd_tx = self.cmd_tx.clone();
            let retry_pending = self.pending_messages.clone();
            let retry_discovery = self.discovery.clone();
            let retry_should_stop = self.should_stop.clone();
            tokio::spawn(async move {
                run_retry_task(
                    retry_app_handle,
                    retry_cmd_tx,
                    retry_pending,
                    retry_discovery,
                    retry_should_stop,
                )
                .await;
            });
        }

        tracing::info!("P2P node started, listening on port {}", config.listen_port);
        Ok(())
    }

    pub async fn stop(&self) {
        if !self.is_running.load(Ordering::SeqCst) {
            tracing::warn!("P2pNode is not running");
            return;
        }

        tracing::info!("Stopping P2P node...");
        self.should_stop.store(true, Ordering::SeqCst);

        *self.cmd_tx.lock().await = None;

        let max_wait = Duration::from_secs(5);
        let start = std::time::Instant::now();
        while self.is_running.load(Ordering::SeqCst) && start.elapsed() < max_wait {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        *self.state.write().await = P2pConnectionState::Disconnected;
        tracing::info!("P2P node stopped");
    }

    pub async fn send_message(&self, data: serde_json::Value) -> anyhow::Result<()> {
        let message = P2pMessage {
            msg_type: "custom".to_string(),
            data: data.clone(),
            timestamp: chrono::Utc::now().timestamp_millis(),
            msg_id: uuid::Uuid::new_v4().to_string(),
        };

        let serialized = serialize_message(&message)?;

        let discovery = self.discovery.read().await;
        let connected_peers = discovery.connected_peer_ids();

        if connected_peers.is_empty() {
            tracing::warn!("No connected peers to send message to");
            return Err(anyhow::anyhow!("没有已连接的节点"));
        }

        self.pending_messages.lock().await.insert(
            message.msg_id.clone(),
            PendingMessage {
                msg_id: message.msg_id.clone(),
                data,
                target_peer: None,
                sent_at: chrono::Utc::now().timestamp_millis(),
                retry_count: 0,
            },
        );

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            let msg_id = message.msg_id;
            if let Err(e) = tx
                .send(SwarmCommand::SendMessage {
                    data: serialized,
                    msg_id,
                })
                .await
            {
                tracing::warn!("Failed to send command to swarm: {}", e);
            }
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn send_message_to_peer(
        &self,
        data: serde_json::Value,
        target_peer_id: String,
    ) -> anyhow::Result<()> {
        let message = P2pMessage {
            msg_type: "custom".to_string(),
            data: data.clone(),
            timestamp: chrono::Utc::now().timestamp_millis(),
            msg_id: uuid::Uuid::new_v4().to_string(),
        };

        let peer_id = target_peer_id
            .parse::<PeerId>()
            .map_err(|e| anyhow::anyhow!("Invalid peer ID '{}': {}", target_peer_id, e))?;

        let is_connected = {
            let discovery = self.discovery.read().await;
            discovery.connected_peer_ids().iter().any(|p| *p == peer_id)
        };

        if !is_connected {
            tracing::info!(
                "Peer {} not connected, storing message offline",
                target_peer_id
            );
            self.offline_store.lock().await.store(&target_peer_id, &data);
            return Ok(());
        }

        let serialized = serialize_message(&message)?;

        self.pending_messages.lock().await.insert(
            message.msg_id.clone(),
            PendingMessage {
                msg_id: message.msg_id.clone(),
                data,
                target_peer: Some(target_peer_id),
                sent_at: chrono::Utc::now().timestamp_millis(),
                retry_count: 0,
            },
        );

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            if let Err(e) = tx
                .send(SwarmCommand::SendMessageToPeer {
                    peer_id,
                    data: serialized,
                    msg_id: message.msg_id,
                })
                .await
            {
                tracing::warn!("Failed to send command to swarm: {}", e);
            }
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn get_state(&self) -> P2pConnectionState {
        self.state.read().await.clone()
    }

    pub fn is_connected(&self) -> bool {
        matches!(
            self.state.try_read().map(|s| s.clone()).unwrap_or(P2pConnectionState::Disconnected),
            P2pConnectionState::Connected
        )
    }

    pub async fn get_health(&self) -> ConnectionHealth {
        let discovery = self.discovery.read().await;
        let known = discovery.known_peers().len();
        let connected = discovery.connected_peers_count();
        ConnectionHealth {
            is_healthy: matches!(*self.state.read().await, P2pConnectionState::Connected),
            known_peers: known,
            connected_peers: connected,
        }
    }

    pub async fn identity_profile(&self) -> crate::p2p::identity::LocalIdentity {
        self.identity.read().await.profile().clone()
    }

    pub async fn set_nickname(&self, nickname: String) {
        self.identity.write().await.set_nickname(nickname);
    }

    pub async fn set_avatar_hash(&self, hash: String) {
        self.identity.write().await.set_avatar_hash(hash);
    }

    pub async fn discovered_peers(&self) -> Vec<PeerInfo> {
        self.discovery.read().await.discovered_peers()
    }

    pub async fn put_record(&self, key: String, value: Vec<u8>) -> anyhow::Result<()> {
        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::PutRecord { key, value })
                .await
                .map_err(|e| anyhow::anyhow!("Failed to send put_record command: {}", e))
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn get_record(&self, key: String) -> anyhow::Result<()> {
        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::GetRecord { key })
                .await
                .map_err(|e| anyhow::anyhow!("Failed to send get_record command: {}", e))
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn add_bootstrap(&self, address: String) -> anyhow::Result<()> {
        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::AddBootstrap { address })
                .await
                .map_err(|e| anyhow::anyhow!("Failed to send add_bootstrap command: {}", e))
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn subscribe_topic(&self, topic: String) -> anyhow::Result<()> {
        validate_topic_name(&topic).map_err(|e| anyhow::anyhow!(e))?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::SubscribeTopic { topic: topic.clone() })
                .await
                .map_err(|e| anyhow::anyhow!("发送订阅命令失败: {}", e))?;
            tracing::info!("Sent subscribe command for topic: {}", topic);
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn unsubscribe_topic(&self, topic: String) -> anyhow::Result<()> {
        validate_topic_name(&topic).map_err(|e| anyhow::anyhow!(e))?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::UnsubscribeTopic { topic: topic.clone() })
                .await
                .map_err(|e| anyhow::anyhow!("发送取消订阅命令失败: {}", e))?;
            tracing::info!("Sent unsubscribe command for topic: {}", topic);
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn publish_to_topic(
        &self,
        topic: String,
        data: serde_json::Value,
    ) -> anyhow::Result<()> {
        validate_topic_name(&topic).map_err(|e| anyhow::anyhow!(e))?;

        let message = P2pMessage {
            msg_type: "group-chat".to_string(),
            data,
            timestamp: chrono::Utc::now().timestamp_millis(),
            msg_id: uuid::Uuid::new_v4().to_string(),
        };

        let serialized = serde_json::to_vec(&message)
            .map_err(|e| anyhow::anyhow!("消息序列化失败: {}", e))?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::PublishMessage {
                topic: topic.clone(),
                data: serialized,
            })
            .await
            .map_err(|e| anyhow::anyhow!("发送发布命令失败: {}", e))?;
            tracing::info!("Sent publish command for topic: {}", topic);
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub fn subscribed_topics(&self) -> Vec<String> {
        match self.subscribed_topics.read() {
            Ok(set) => set.iter().cloned().collect(),
            Err(_) => Vec::new(),
        }
    }

    pub async fn broadcast_status(&self, status: serde_json::Value) -> anyhow::Result<()> {
        let serialized = serde_json::to_vec(&status)
            .map_err(|e| anyhow::anyhow!("状态消息序列化失败: {}", e))?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::BroadcastStatus { data: serialized })
                .await
                .map_err(|e| anyhow::anyhow!("发送状态广播命令失败: {}", e))?;
            tracing::info!("Sent broadcast status command");
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn broadcast_notification(&self, notification: serde_json::Value) -> anyhow::Result<()> {
        let serialized = serde_json::to_vec(&notification)
            .map_err(|e| anyhow::anyhow!("通知消息序列化失败: {}", e))?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::BroadcastNotification { data: serialized })
                .await
                .map_err(|e| anyhow::anyhow!("发送通知广播命令失败: {}", e))?;
            tracing::info!("Sent broadcast notification command");
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn send_friend_request(
        &self,
        target_peer_id: String,
        request_data: serde_json::Value,
    ) -> anyhow::Result<()> {
        let peer_id = target_peer_id
            .parse::<PeerId>()
            .map_err(|e| anyhow::anyhow!("无效的节点 ID '{}': {}", target_peer_id, e))?;

        let message = P2pMessage {
            msg_type: "friend-request".to_string(),
            data: request_data,
            timestamp: chrono::Utc::now().timestamp_millis(),
            msg_id: uuid::Uuid::new_v4().to_string(),
        };

        let serialized = serialize_message(&message)?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::SendDirectMessage {
                peer_id,
                data: serialized,
                msg_id: message.msg_id,
            })
            .await
            .map_err(|e| anyhow::anyhow!("发送好友请求命令失败: {}", e))?;
            tracing::info!("Sent friend request to {}", target_peer_id);
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn send_friend_approval(
        &self,
        target_peer_id: String,
        approval_data: serde_json::Value,
    ) -> anyhow::Result<()> {
        let peer_id = target_peer_id
            .parse::<PeerId>()
            .map_err(|e| anyhow::anyhow!("无效的节点 ID '{}': {}", target_peer_id, e))?;

        let message = P2pMessage {
            msg_type: "friend-approval".to_string(),
            data: approval_data,
            timestamp: chrono::Utc::now().timestamp_millis(),
            msg_id: uuid::Uuid::new_v4().to_string(),
        };

        let serialized = serialize_message(&message)?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            tx.send(SwarmCommand::SendDirectMessage {
                peer_id,
                data: serialized,
                msg_id: message.msg_id,
            })
            .await
            .map_err(|e| anyhow::anyhow!("发送好友审批命令失败: {}", e))?;
            tracing::info!("Sent friend approval to {}", target_peer_id);
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }

    pub async fn local_peer_id(&self) -> String {
        self.identity.read().await.peer_id().to_string()
    }

    pub async fn request_sync(
        &self,
        target_peer_id: String,
        last_message_timestamp: i64,
        room_ids: Vec<String>,
    ) -> anyhow::Result<()> {
        let my_peer_id = self.identity.read().await.peer_id().to_string();
        let sync_req = SyncRequest {
            last_message_timestamp,
            room_ids,
            requester_peer_id: my_peer_id,
        };
        let data = serde_json::to_value(&sync_req)
            .map_err(|e| anyhow::anyhow!("Failed to serialize sync request: {}", e))?;
        self.send_message_to_peer_with_type(data, target_peer_id.clone(), "sync-request".to_string())
            .await
    }

    pub async fn request_history_summary(
        &self,
        target_peer_id: String,
        since_timestamp: i64,
    ) -> anyhow::Result<()> {
        let my_peer_id = self.identity.read().await.peer_id().to_string();
        let req = HistorySummaryRequest {
            peer_id: my_peer_id,
            since_timestamp,
        };
        let data = serde_json::to_value(&req)
            .map_err(|e| anyhow::anyhow!("Failed to serialize history summary request: {}", e))?;
        self.send_message_to_peer_with_type(data, target_peer_id, "history-summary-request".to_string())
            .await
    }

    pub fn get_last_sync_timestamp(&self, peer_id: &str) -> Option<i64> {
        self.last_sync_timestamps
            .read()
            .ok()
            .and_then(|map| map.get(peer_id).copied())
    }

    pub fn set_last_sync_timestamp(&self, peer_id: &str, timestamp: i64) {
        if let Ok(mut map) = self.last_sync_timestamps.write() {
            map.insert(peer_id.to_string(), timestamp);
        }
    }

    async fn send_message_to_peer_with_type(
        &self,
        data: serde_json::Value,
        target_peer_id: String,
        msg_type: String,
    ) -> anyhow::Result<()> {
        let message = P2pMessage {
            msg_type,
            data: data.clone(),
            timestamp: chrono::Utc::now().timestamp_millis(),
            msg_id: uuid::Uuid::new_v4().to_string(),
        };

        let peer_id = target_peer_id
            .parse::<PeerId>()
            .map_err(|e| anyhow::anyhow!("Invalid peer ID '{}': {}", target_peer_id, e))?;

        let is_connected = {
            let discovery = self.discovery.read().await;
            discovery.connected_peer_ids().iter().any(|p| *p == peer_id)
        };

        if !is_connected {
            tracing::info!(
                "Peer {} not connected, cannot send sync message",
                target_peer_id
            );
            return Err(anyhow::anyhow!("节点 {} 未连接", target_peer_id));
        }

        let serialized = serialize_message(&message)?;

        let cmd_tx = self.cmd_tx.lock().await;
        if let Some(tx) = cmd_tx.as_ref() {
            if let Err(e) = tx
                .send(SwarmCommand::SendMessageToPeer {
                    peer_id,
                    data: serialized,
                    msg_id: message.msg_id,
                })
                .await
            {
                tracing::warn!("Failed to send sync command to swarm: {}", e);
            }
            Ok(())
        } else {
            Err(anyhow::anyhow!("P2P 节点未启动"))
        }
    }
}

fn build_swarm(
    keypair: libp2p::identity::Keypair,
) -> anyhow::Result<Swarm<P2pBehaviour>> {
    let swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            libp2p::tcp::Config::default(),
            libp2p::noise::Config::new,
            libp2p::yamux::Config::default,
        )?
        .with_dns()?
        .with_behaviour(|key| {
            let peer_id = key.public().to_peer_id();

            let mdns = libp2p::mdns::tokio::Behaviour::new(
                libp2p::mdns::Config::default(),
                peer_id,
            )
            .map_err(|e| anyhow::anyhow!("Failed to create mDNS behaviour: {}", e))?;

            let gossipsub = libp2p::gossipsub::Behaviour::new(
                libp2p::gossipsub::MessageAuthenticity::Signed(key.clone()),
                libp2p::gossipsub::Config::default(),
            )
            .map_err(|e| anyhow::anyhow!("Failed to create Gossipsub behaviour: {}", e))?;

            let kademlia = libp2p::kad::Behaviour::new(
                peer_id,
                libp2p::kad::store::MemoryStore::new(peer_id),
            );

            let identify = libp2p::identify::Behaviour::new(
                libp2p::identify::Config::new(
                    "/hula/identify/1.0.0".to_string(),
                    key.public(),
                )
                .with_push_listen_addr_updates(true),
            );

            let request_response = libp2p::request_response::Behaviour::with_codec(
                P2pMessageCodec,
                [(
                    P2pMessageProtocol,
                    libp2p::request_response::ProtocolSupport::Full,
                )],
                libp2p::request_response::Config::default()
                    .with_request_timeout(Duration::from_secs(30)),
            );

            Ok(P2pBehaviour {
                mdns,
                gossipsub,
                kademlia,
                identify,
                request_response,
            })
        })?
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();

    Ok(swarm)
}

fn msc_channel(capacity: usize) -> (mpsc::Sender<SwarmCommand>, mpsc::Receiver<SwarmCommand>) {
    mpsc::channel(capacity)
}

async fn run_event_loop(
    mut swarm: Swarm<P2pBehaviour>,
    mut cmd_rx: mpsc::Receiver<SwarmCommand>,
    app_handle: AppHandle,
    state: Arc<RwLock<P2pConnectionState>>,
    discovery: Arc<RwLock<DiscoveryService>>,
    identity: Arc<RwLock<IdentityManager>>,
    should_stop: Arc<AtomicBool>,
    is_running: Arc<AtomicBool>,
    pending_messages: Arc<Mutex<HashMap<String, PendingMessage>>>,
    offline_store: Arc<Mutex<OfflineMessageStore>>,
    subscribed_topics: Arc<std::sync::RwLock<HashSet<String>>>,
    last_sync_timestamps: Arc<std::sync::RwLock<HashMap<String, i64>>>,
) {
    is_running.store(true, Ordering::SeqCst);
    *state.write().await = P2pConnectionState::Connected;

    let _ = app_handle.emit(
        "p2p-connection-state-changed",
        P2pEvent::ConnectionStateChanged {
            state: P2pConnectionState::Connected,
            is_reconnection: false,
        },
    );

    loop {
        if should_stop.load(Ordering::SeqCst) {
            tracing::info!("P2P event loop received stop signal");
            break;
        }

        tokio::select! {
            event = swarm.select_next_some() => {
                handle_swarm_event(
                    event,
                    &app_handle,
                    &state,
                    &discovery,
                    &identity,
                    &mut swarm,
                    &pending_messages,
                    &offline_store,
                    &last_sync_timestamps,
                ).await;
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(cmd) => handle_swarm_command(cmd, &mut swarm, &discovery, &subscribed_topics).await,
                    None => {
                        tracing::info!("Command channel closed, stopping event loop");
                        break;
                    }
                }
            }
        }
    }

    is_running.store(false, Ordering::SeqCst);
    *state.write().await = P2pConnectionState::Disconnected;

    let _ = app_handle.emit(
        "p2p-connection-state-changed",
        P2pEvent::ConnectionStateChanged {
            state: P2pConnectionState::Disconnected,
            is_reconnection: false,
        },
    );

    tracing::info!("P2P event loop exited");
}

async fn handle_swarm_event(
    event: libp2p::swarm::SwarmEvent<P2pBehaviourEvent>,
    app_handle: &AppHandle,
    state: &Arc<RwLock<P2pConnectionState>>,
    discovery: &Arc<RwLock<DiscoveryService>>,
    identity: &Arc<RwLock<IdentityManager>>,
    swarm: &mut Swarm<P2pBehaviour>,
    pending_messages: &Arc<Mutex<HashMap<String, PendingMessage>>>,
    offline_store: &Arc<Mutex<OfflineMessageStore>>,
    last_sync_timestamps: &Arc<std::sync::RwLock<HashMap<String, i64>>>,
) {
    match event {
        libp2p::swarm::SwarmEvent::ConnectionEstablished {
            peer_id,
            endpoint: _,
            num_established,
            ..
        } => {
            tracing::info!(
                "Connection established with {} (total: {})",
                peer_id,
                num_established,
            );

            discovery.write().await.set_peer_connected(&peer_id, true);
            discovery.write().await.remove_reconnect_candidate(&peer_id);

            if num_established == NonZeroU32::new(1).unwrap() {
                let _ = swarm.behaviour_mut().kademlia.bootstrap();
                tracing::debug!("Bootstrapped Kademlia DHT after connection with {}", peer_id);
            }

            if matches!(*state.read().await, P2pConnectionState::Connecting | P2pConnectionState::Reconnecting) {
                *state.write().await = P2pConnectionState::Connected;
            }

            let _ = app_handle.emit(
                "p2p-connection-state-changed",
                P2pEvent::ConnectionStateChanged {
                    state: P2pConnectionState::Connected,
                    is_reconnection: false,
                },
            );
            let _ = app_handle.emit(
                "p2p-peer-discovered",
                P2pEvent::PeerDiscovered {
                    peer_id: peer_id.to_string(),
                    nickname: None,
                },
            );

            let offline_msgs = offline_store.lock().await.drain_for_peer(&peer_id.to_string());
            if !offline_msgs.is_empty() {
                tracing::info!(
                    "Sending {} offline messages to newly connected peer {}",
                    offline_msgs.len(),
                    peer_id,
                );
                for offline_msg in offline_msgs {
                    let p2p_msg = P2pMessage {
                        msg_type: "custom".to_string(),
                        data: offline_msg.data.clone(),
                        timestamp: chrono::Utc::now().timestamp_millis(),
                        msg_id: uuid::Uuid::new_v4().to_string(),
                    };
                    match serialize_message(&p2p_msg) {
                        Ok(serialized) => {
                            let _ = swarm
                                .behaviour_mut()
                                .request_response
                                .send_request(&peer_id, serialized);
                        }
                        Err(e) => {
                            tracing::warn!(
                                "Failed to serialize offline message for peer {}: {}",
                                peer_id,
                                e,
                            );
                        }
                    }
                }
            }

            if let Some(last_ts) = last_sync_timestamps.read().ok().and_then(|m| m.get(&peer_id.to_string()).copied()) {
                tracing::info!(
                    "Auto-syncing with peer {} since timestamp {}",
                    peer_id,
                    last_ts,
                );
                let sync_req = SyncRequest {
                    last_message_timestamp: last_ts,
                    room_ids: Vec::new(),
                    requester_peer_id: peer_id.to_string(),
                };
                let sync_msg = P2pMessage {
                    msg_type: "sync-request".to_string(),
                    data: serde_json::to_value(&sync_req).unwrap_or_default(),
                    timestamp: chrono::Utc::now().timestamp_millis(),
                    msg_id: uuid::Uuid::new_v4().to_string(),
                };
                match serialize_message(&sync_msg) {
                    Ok(serialized) => {
                        let _ = swarm
                            .behaviour_mut()
                            .request_response
                            .send_request(&peer_id, serialized);
                    }
                    Err(e) => {
                        tracing::warn!("Failed to serialize auto-sync request for peer {}: {}", peer_id, e);
                    }
                }
            }

            {
                let profile = identity.read().await.profile().clone();
                let profile_data = serde_json::json!({
                    "peerId": profile.peer_id,
                    "nickname": profile.nickname,
                    "avatarHash": profile.avatar_hash,
                });
                let profile_msg = P2pMessage {
                    msg_type: "profile-exchange".to_string(),
                    data: profile_data,
                    timestamp: chrono::Utc::now().timestamp_millis(),
                    msg_id: uuid::Uuid::new_v4().to_string(),
                };
                match serialize_message(&profile_msg) {
                    Ok(serialized) => {
                        let _ = swarm
                            .behaviour_mut()
                            .request_response
                            .send_request(&peer_id, serialized);
                        tracing::info!("Sent profile-exchange to peer {}", peer_id);
                    }
                    Err(e) => {
                        tracing::warn!("Failed to serialize profile-exchange for peer {}: {}", peer_id, e);
                    }
                }
            }
        }

        libp2p::swarm::SwarmEvent::ConnectionClosed {
            peer_id,
            endpoint,
            num_established,
            cause,
            ..
        } => {
            tracing::info!(
                "Connection closed with {} (remaining: {}, cause: {:?})",
                peer_id,
                num_established,
                cause,
            );

            discovery.write().await.set_peer_connected(&peer_id, false);

            if let Some(addr) = endpoint.get_remote_address().to_string().parse().ok() {
                discovery.write().await.add_reconnect_candidate(peer_id, addr);
            }

            if let Some(backoff) = discovery.write().await.get_reconnect_backoff(&peer_id) {
                tokio::spawn(async move {
                    tracing::info!(
                        "Will attempt reconnection to {} in {:?}",
                        peer_id,
                        backoff,
                    );
                    tokio::time::sleep(backoff).await;
                    tracing::info!("Attempting reconnection to {}", peer_id);
                });
            }

            if num_established == 0 {
                *state.write().await = P2pConnectionState::Reconnecting;

                let _ = app_handle.emit(
                    "p2p-connection-state-changed",
                    P2pEvent::ConnectionStateChanged {
                        state: P2pConnectionState::Reconnecting,
                        is_reconnection: true,
                    },
                );
            }
        }

        libp2p::swarm::SwarmEvent::Behaviour(P2pBehaviourEvent::Mdns(event)) => {
            match event {
                libp2p::mdns::Event::Discovered(peers) => {
                    let mut disc = discovery.write().await;
                    for (peer_id, _addr) in peers {
                        disc.add_discovered_peer(peer_id);
                        let _ = app_handle.emit(
                            "p2p-peer-discovered",
                            P2pEvent::PeerDiscovered {
                                peer_id: peer_id.to_string(),
                                nickname: None,
                            },
                        );

                        let status_msg = StatusMessage {
                            peer_id: peer_id.to_string(),
                            status: UserStatus::Online,
                            timestamp: chrono::Utc::now().timestamp_millis(),
                        };
                        if let Ok(data) = serde_json::to_vec(&status_msg) {
                            let topic = IdentTopic::new(TOPIC_STATUS);
                            if let Err(e) = swarm.behaviour_mut().gossipsub.publish(topic, data) {
                                tracing::warn!("Failed to broadcast online status for {}: {}", peer_id, e);
                            }
                        }
                    }
                }
                libp2p::mdns::Event::Expired(peers) => {
                    let mut disc = discovery.write().await;
                    for (peer_id, _addr) in peers {
                        disc.expire_peer(&peer_id);
                        let _ = app_handle.emit(
                            "p2p-peer-expired",
                            P2pEvent::PeerExpired {
                                peer_id: peer_id.to_string(),
                            },
                        );

                        let status_msg = StatusMessage {
                            peer_id: peer_id.to_string(),
                            status: UserStatus::Offline,
                            timestamp: chrono::Utc::now().timestamp_millis(),
                        };
                        if let Ok(data) = serde_json::to_vec(&status_msg) {
                            let topic = IdentTopic::new(TOPIC_STATUS);
                            if let Err(e) = swarm.behaviour_mut().gossipsub.publish(topic, data) {
                                tracing::warn!("Failed to broadcast offline status for {}: {}", peer_id, e);
                            }
                        }
                    }
                }
            }
        }

        libp2p::swarm::SwarmEvent::Behaviour(P2pBehaviourEvent::Gossipsub(event)) => {
            match event {
                libp2p::gossipsub::Event::Message {
                    propagation_source: peer_id,
                    message_id,
                    message,
                } => {
                    tracing::debug!(
                        "Gossipsub message from {}: {} bytes on topic {}",
                        peer_id,
                        message.data.len(),
                        message.topic,
                    );
                    let topic_str = message.topic.to_string();
                    match serde_json::from_slice::<serde_json::Value>(&message.data) {
                        Ok(value) => {
                            if topic_str == TOPIC_STATUS {
                                let _ = app_handle.emit(
                                    "p2p-user-status-change",
                                    value,
                                );
                            } else if topic_str == TOPIC_NOTIFY {
                                let _ = app_handle.emit(
                                    "p2p-notification",
                                    value,
                                );
                            } else {
                                let _ = app_handle.emit(
                                    "p2p-receive-message",
                                    P2pEvent::MessageReceived { message: value },
                                );
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                "Failed to deserialize gossipsub message {}: {}",
                                message_id,
                                e,
                            );
                        }
                    }
                }
                libp2p::gossipsub::Event::Subscribed { peer_id, topic } => {
                    tracing::debug!("Peer {} subscribed to topic {}", peer_id, topic);
                }
                libp2p::gossipsub::Event::Unsubscribed { peer_id, topic } => {
                    tracing::debug!("Peer {} unsubscribed from topic {}", peer_id, topic);
                }
                libp2p::gossipsub::Event::GossipsubNotSupported { peer_id } => {
                    tracing::debug!("Peer {} does not support gossipsub", peer_id);
                }
            }
        }

        libp2p::swarm::SwarmEvent::Behaviour(P2pBehaviourEvent::RequestResponse(event)) => {
            match event {
                libp2p::request_response::Event::Message { peer, message } => {
                    match message {
                        libp2p::request_response::Message::Request {
                            request_id,
                            request,
                            channel,
                        } => {
                            tracing::debug!(
                                "Request from {} (id: {}): {} bytes",
                                peer,
                                request_id,
                                request.len(),
                            );
                            match deserialize_message(&request) {
                                Ok(p2p_msg) => {
                                    if p2p_msg.msg_type == "ack" {
                                        tracing::debug!(
                                            "Received ACK message from {} for msg_id: {:?}",
                                            peer,
                                            p2p_msg.data.get("msgId"),
                                        );
                                    } else if p2p_msg.msg_type == "sync-request" {
                                        tracing::info!("Received sync-request from {}", peer);
                                        let sync_req: Result<SyncRequest, _> = serde_json::from_value(p2p_msg.data.clone());
                                        match sync_req {
                                            Ok(req) => {
                                                let entries = stub_query_messages_after(
                                                    &req.room_ids,
                                                    req.last_message_timestamp,
                                                );
                                                let my_peer_id = peer.to_string();
                                                let sync_resp = SyncResponse {
                                                    messages: entries,
                                                    responder_peer_id: my_peer_id,
                                                };
                                                let resp_msg = P2pMessage {
                                                    msg_type: "sync-response".to_string(),
                                                    data: serde_json::to_value(&sync_resp).unwrap_or_default(),
                                                    timestamp: chrono::Utc::now().timestamp_millis(),
                                                    msg_id: uuid::Uuid::new_v4().to_string(),
                                                };
                                                match serialize_message(&resp_msg) {
                                                    Ok(serialized) => {
                                                        if let Err(e) = swarm
                                                            .behaviour_mut()
                                                            .request_response
                                                            .send_response(channel, serialized)
                                                        {
                                                            tracing::warn!("Failed to send sync-response to {}: {:?}", peer, e);
                                                        }
                                                    }
                                                    Err(e) => {
                                                        tracing::warn!("Failed to serialize sync-response: {}", e);
                                                        let _ = swarm
                                                            .behaviour_mut()
                                                            .request_response
                                                            .send_response(channel, make_ack_response(&p2p_msg.msg_id));
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                tracing::warn!("Failed to parse sync-request from {}: {}", peer, e);
                                                let _ = swarm
                                                    .behaviour_mut()
                                                    .request_response
                                                    .send_response(channel, make_ack_response(&p2p_msg.msg_id));
                                            }
                                        }
                                        return;
                                    } else if p2p_msg.msg_type == "history-summary-request" {
                                        tracing::info!("Received history-summary-request from {}", peer);
                                        let hist_req: Result<HistorySummaryRequest, _> = serde_json::from_value(p2p_msg.data.clone());
                                        match hist_req {
                                            Ok(req) => {
                                                let summaries = stub_query_room_summaries(req.since_timestamp);
                                                let resp = HistorySummaryResponse {
                                                    summaries,
                                                    peer_id: peer.to_string(),
                                                };
                                                let resp_msg = P2pMessage {
                                                    msg_type: "history-summary-response".to_string(),
                                                    data: serde_json::to_value(&resp).unwrap_or_default(),
                                                    timestamp: chrono::Utc::now().timestamp_millis(),
                                                    msg_id: uuid::Uuid::new_v4().to_string(),
                                                };
                                                match serialize_message(&resp_msg) {
                                                    Ok(serialized) => {
                                                        if let Err(e) = swarm
                                                            .behaviour_mut()
                                                            .request_response
                                                            .send_response(channel, serialized)
                                                        {
                                                            tracing::warn!("Failed to send history-summary-response to {}: {:?}", peer, e);
                                                        }
                                                    }
                                                    Err(e) => {
                                                        tracing::warn!("Failed to serialize history-summary-response: {}", e);
                                                        let _ = swarm
                                                            .behaviour_mut()
                                                            .request_response
                                                            .send_response(channel, make_ack_response(&p2p_msg.msg_id));
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                tracing::warn!("Failed to parse history-summary-request from {}: {}", peer, e);
                                                let _ = swarm
                                                    .behaviour_mut()
                                                    .request_response
                                                    .send_response(channel, make_ack_response(&p2p_msg.msg_id));
                                            }
                                        }
                                        return;
                                    } else if p2p_msg.msg_type == "friend-request" {
                                        tracing::info!("Received friend-request from {}", peer);
                                        let _ = app_handle.emit(
                                            "p2p-friend-request",
                                            serde_json::json!({
                                                "fromPeerId": peer.to_string(),
                                                "data": p2p_msg.data,
                                                "timestamp": p2p_msg.timestamp,
                                            }),
                                        );
                                    } else if p2p_msg.msg_type == "friend-approval" {
                                        tracing::info!("Received friend-approval from {}", peer);
                                        let _ = app_handle.emit(
                                            "p2p-friend-approval",
                                            serde_json::json!({
                                                "fromPeerId": peer.to_string(),
                                                "data": p2p_msg.data,
                                                "timestamp": p2p_msg.timestamp,
                                            }),
                                        );
                                    } else if p2p_msg.msg_type == "profile-exchange" {
                                        tracing::info!("Received profile-exchange from {}", peer);
                                        let nickname = p2p_msg.data.get("nickname").and_then(|v| v.as_str()).map(|s| s.to_string());
                                        let avatar_hash = p2p_msg.data.get("avatarHash").and_then(|v| v.as_str()).map(|s| s.to_string());
                                        discovery.write().await.update_peer_profile(&peer, nickname.clone(), avatar_hash.clone());
                                        let updated_info = discovery.read().await.discovered_peers().into_iter().find(|p| p.peer_id == peer.to_string());
                                        let _ = app_handle.emit(
                                            "p2p-peer-info-updated",
                                            serde_json::json!({
                                                "peerId": peer.to_string(),
                                                "nickname": nickname,
                                                "avatarHash": avatar_hash,
                                                "info": updated_info,
                                            }),
                                        );
                                    } else {
                                        let emit_data = serde_json::json!({
                                            "type": "receiveMessage",
                                            "data": {
                                                "message": p2p_msg.data
                                            }
                                        });
                                        let _ = app_handle.emit(
                                            "p2p-receive-message",
                                            emit_data,
                                        );
                                    }

                                    if let Err(e) = swarm
                                        .behaviour_mut()
                                        .request_response
                                        .send_response(channel, make_ack_response(&p2p_msg.msg_id))
                                    {
                                        tracing::warn!(
                                            "Failed to send ACK response to {}: {:?}",
                                            peer,
                                            e,
                                        );
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        "Failed to deserialize request from {}: {}",
                                        peer,
                                        e,
                                    );
                                }
                            }
                        }
                        libp2p::request_response::Message::Response {
                            request_id: _,
                            response,
                        } => {
                            match deserialize_message(&response) {
                                Ok(ack_msg) => {
                                    if ack_msg.msg_type == "ack" {
                                        if let Some(msg_id) = ack_msg.data.get("msgId").and_then(|v| v.as_str()) {
                                            tracing::info!(
                                                "ACK received from {} for msgId: {}",
                                                peer,
                                                msg_id,
                                            );
                                            let mut pending = pending_messages.lock().await;
                                            pending.remove(msg_id);
                                        } else {
                                            tracing::debug!(
                                                "ACK response from {} without msgId field",
                                                peer,
                                            );
                                        }
                                    } else if ack_msg.msg_type == "sync-response" {
                                        tracing::info!("Received sync-response from {}", peer);
                                        let sync_resp: Result<SyncResponse, _> = serde_json::from_value(ack_msg.data.clone());
                                        match sync_resp {
                                            Ok(resp) => {
                                                let latest = resp.messages.iter().map(|e| e.latest_timestamp).max().unwrap_or(0);
                                                if latest > 0 {
                                                    if let Ok(mut map) = last_sync_timestamps.write() {
                                                        map.insert(peer.to_string(), latest);
                                                    }
                                                }
                                                let _ = app_handle.emit("p2p-sync-messages", &resp);
                                            }
                                            Err(e) => {
                                                tracing::warn!("Failed to parse sync-response from {}: {}", peer, e);
                                            }
                                        }
                                    } else if ack_msg.msg_type == "history-summary-response" {
                                        tracing::info!("Received history-summary-response from {}", peer);
                                        let hist_resp: Result<HistorySummaryResponse, _> = serde_json::from_value(ack_msg.data.clone());
                                        match hist_resp {
                                            Ok(resp) => {
                                                let _ = app_handle.emit("p2p-history-summary", &resp);
                                            }
                                            Err(e) => {
                                                tracing::warn!("Failed to parse history-summary-response from {}: {}", peer, e);
                                            }
                                        }
                                    } else {
                                        tracing::debug!(
                                            "Non-ACK response from {} (type: {})",
                                            peer,
                                            ack_msg.msg_type,
                                        );
                                    }
                                }
                                Err(_) => {
                                    let response_str = String::from_utf8_lossy(&response);
                                    if response_str == "ACK" {
                                        tracing::debug!(
                                            "Legacy ACK received from {}",
                                            peer,
                                        );
                                    } else {
                                        tracing::warn!(
                                            "Failed to deserialize response from {}: {} bytes",
                                            peer,
                                            response.len(),
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                libp2p::request_response::Event::OutboundFailure {
                    peer,
                    request_id,
                    error,
                } => {
                    tracing::warn!(
                        "Outbound request failure to {} (id: {}): {}",
                        peer,
                        request_id,
                        error,
                    );
                }
                libp2p::request_response::Event::InboundFailure {
                    peer,
                    request_id,
                    error,
                } => {
                    tracing::warn!(
                        "Inbound request failure from {} (id: {}): {}",
                        peer,
                        request_id,
                        error,
                    );
                }
                libp2p::request_response::Event::ResponseSent {
                    peer,
                    request_id,
                } => {
                    tracing::trace!("Response sent to {} (id: {})", peer, request_id);
                }
            }
        }

        libp2p::swarm::SwarmEvent::Behaviour(P2pBehaviourEvent::Identify(event)) => {
            match event {
                libp2p::identify::Event::Received {
                    peer_id,
                    info,
                    ..
                } => {
                    tracing::debug!(
                        "Identified peer {}: agent={}, protocols={:?}",
                        peer_id,
                        info.agent_version,
                        info.protocols,
                    );
                    for addr in info.listen_addrs {
                        swarm.add_peer_address(peer_id, addr.clone());
                    }
                }
                libp2p::identify::Event::Sent { peer_id, .. } => {
                    tracing::trace!("Sent identify info to {}", peer_id);
                }
                libp2p::identify::Event::Pushed { peer_id, .. } => {
                    tracing::trace!("Pushed identify info to {}", peer_id);
                }
                libp2p::identify::Event::Error { peer_id, error, .. } => {
                    tracing::warn!("Identify error with {}: {}", peer_id, error);
                }
            }
        }

        libp2p::swarm::SwarmEvent::Behaviour(P2pBehaviourEvent::Kademlia(event)) => {
            match event {
                libp2p::kad::Event::RoutingUpdated {
                    peer,
                    addresses,
                    ..
                } => {
                    tracing::debug!("Kademlia routing updated: {}", peer);
                    for addr in addresses.iter() {
                        swarm.add_peer_address(peer, addr.clone());
                    }
                }
                libp2p::kad::Event::OutboundQueryProgressed {
                    result,
                    step,
                    ..
                } => {
                    match result {
                        libp2p::kad::QueryResult::GetRecord(Ok(ok)) => {
                            match ok {
                                libp2p::kad::GetRecordOk::FoundRecord(peer_record) => {
                                    let key_str = String::from_utf8_lossy(peer_record.record.key.as_ref()).to_string();
                                    let value_str = String::from_utf8_lossy(&peer_record.record.value).to_string();
                                    tracing::info!("DHT record found: key={}", key_str);
                                    let _ = app_handle.emit(
                                        "p2p-dht-record-found",
                                        P2pEvent::DhtRecordFound {
                                            key: key_str,
                                            value: value_str,
                                        },
                                    );
                                }
                                libp2p::kad::GetRecordOk::FinishedWithNoAdditionalRecord { .. } => {
                                    tracing::debug!("Kademlia get record finished with no additional record");
                                }
                            }
                        }
                        libp2p::kad::QueryResult::GetRecord(Err(e)) => {
                            tracing::warn!("Kademlia get record failed: {:?}", e);
                        }
                        libp2p::kad::QueryResult::PutRecord(Ok(_)) => {
                            tracing::info!("Kademlia put record succeeded");
                        }
                        libp2p::kad::QueryResult::PutRecord(Err(e)) => {
                            tracing::warn!("Kademlia put record failed: {:?}", e);
                        }
                        libp2p::kad::QueryResult::Bootstrap(Ok(ok)) => {
                            tracing::info!("Kademlia bootstrap succeeded, remaining: {}", ok.num_remaining);
                            let _ = ok;
                        }
                        libp2p::kad::QueryResult::Bootstrap(Err(e)) => {
                            tracing::warn!("Kademlia bootstrap failed: {:?}", e);
                        }
                        _ => {
                            tracing::trace!("Unhandled Kademlia query result (step: {:?}): {:?}", step, result);
                        }
                    }
                }
                libp2p::kad::Event::InboundRequest { request } => {
                    tracing::trace!("Kademlia inbound request: {:?}", request);
                }
                libp2p::kad::Event::ModeChanged { new_mode } => {
                    tracing::info!("Kademlia mode changed to: {:?}", new_mode);
                }
                _ => {
                    tracing::trace!("Unhandled Kademlia event: {:?}", event);
                }
            }
        }

        libp2p::swarm::SwarmEvent::NewListenAddr { address, .. } => {
            tracing::info!("Listening on {}", address);
        }

        libp2p::swarm::SwarmEvent::ExpiredListenAddr { address, .. } => {
            tracing::info!("Expired listen address {}", address);
        }

        libp2p::swarm::SwarmEvent::ListenerClosed {
            addresses,
            reason,
            ..
        } => {
            tracing::warn!("Listener closed: {:?}, reason: {:?}", addresses, reason);
        }

        libp2p::swarm::SwarmEvent::ListenerError { error, .. } => {
            tracing::error!("Listener error: {}", error);
        }

        libp2p::swarm::SwarmEvent::Dialing {
            peer_id,
            ..
        } => {
            if let Some(peer_id) = peer_id {
                tracing::debug!("Dialing peer {}", peer_id);
            }
        }

        _ => {}
    }
}

async fn handle_swarm_command(
    cmd: SwarmCommand,
    swarm: &mut Swarm<P2pBehaviour>,
    discovery: &Arc<RwLock<DiscoveryService>>,
    subscribed_topics: &Arc<std::sync::RwLock<HashSet<String>>>,
) {
    match cmd {
        SwarmCommand::SendMessage { data, msg_id: _ } => {
            let connected_peers = discovery.read().await.connected_peer_ids();
            if connected_peers.is_empty() {
                tracing::warn!("No connected peers for broadcast");
                return;
            }
            for peer_id in connected_peers {
                let data_clone = data.clone();
                let request_id = swarm
                    .behaviour_mut()
                    .request_response
                    .send_request(&peer_id, data_clone);
                tracing::debug!("Broadcast sent to {} (id: {})", peer_id, request_id);
            }
        }
        SwarmCommand::SendMessageToPeer {
            peer_id,
            data,
            msg_id: _,
        } => {
            let request_id = swarm
                .behaviour_mut()
                .request_response
                .send_request(&peer_id, data);
            tracing::debug!("Sent request to {} (id: {})", peer_id, request_id);
        }
        SwarmCommand::PublishMessage { topic, data } => {
            let ident_topic = IdentTopic::new(&topic);
            match swarm.behaviour_mut().gossipsub.publish(ident_topic, data) {
                Ok(msg_id) => {
                    tracing::info!("Published message to topic {} (id: {})", topic, msg_id);
                }
                Err(e) => {
                    tracing::warn!("Failed to publish gossipsub message to topic {}: {}", topic, e);
                }
            }
        }
        SwarmCommand::SubscribeTopic { topic } => {
            let ident_topic = IdentTopic::new(&topic);
            match swarm.behaviour_mut().gossipsub.subscribe(&ident_topic) {
                Ok(was_new) => {
                    if was_new {
                        tracing::info!("Subscribed to new topic: {}", topic);
                        if let Ok(mut set) = subscribed_topics.write() {
                            set.insert(topic.clone());
                        }
                    } else {
                        tracing::debug!("Already subscribed to topic: {}", topic);
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to subscribe to topic {}: {}", topic, e);
                }
            }
        }
        SwarmCommand::UnsubscribeTopic { topic } => {
            let ident_topic = IdentTopic::new(&topic);
            match swarm.behaviour_mut().gossipsub.unsubscribe(&ident_topic) {
                Ok(was_subscribed) => {
                    if was_subscribed {
                        tracing::info!("Unsubscribed from topic: {}", topic);
                        if let Ok(mut set) = subscribed_topics.write() {
                            set.remove(&topic);
                        }
                    } else {
                        tracing::debug!("Was not subscribed to topic: {}", topic);
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to unsubscribe from topic {}: {}", topic, e);
                }
            }
        }
        SwarmCommand::Bootstrap => {
            if let Err(e) = swarm.behaviour_mut().kademlia.bootstrap() {
                tracing::warn!("Failed to bootstrap Kademlia DHT: {:?}", e);
            }
        }
        SwarmCommand::PutRecord { key, value } => {
            let record = libp2p::kad::Record::new(
                libp2p::kad::RecordKey::new(&key),
                value,
            );
            match swarm.behaviour_mut().kademlia.put_record(record, libp2p::kad::Quorum::One) {
                Ok(query_id) => {
                    tracing::debug!("Put record query started (id: {:?})", query_id);
                }
                Err(e) => {
                    tracing::warn!("Failed to put record: {:?}", e);
                }
            }
        }
        SwarmCommand::GetRecord { key } => {
            let query_id = swarm.behaviour_mut().kademlia.get_record(libp2p::kad::RecordKey::new(&key));
            tracing::debug!("Get record query started (id: {:?})", query_id);
        }
        SwarmCommand::AddBootstrap { address } => {
            if let Ok(addr) = address.parse::<libp2p::Multiaddr>() {
                if let Some(peer_id) = addr.iter().find_map(|p| match p {
                    libp2p::multiaddr::Protocol::P2p(peer_id) => Some(peer_id),
                    _ => None,
                }) {
                    swarm.add_peer_address(peer_id, addr);
                    let dial_opts = libp2p_swarm::dial_opts::DialOpts::peer_id(peer_id)
                        .addresses(vec![])
                        .extend_addresses_through_behaviour()
                        .build();
                    if let Err(e) = swarm.dial(dial_opts) {
                        tracing::warn!("Failed to dial bootstrap node {}: {:?}", address, e);
                    }
                    tracing::info!("Added and dialed bootstrap node: {}", address);
                } else {
                    tracing::warn!("Bootstrap address missing peer ID: {}", address);
                }
            } else {
                tracing::warn!("Invalid bootstrap address: {}", address);
            }
        }
        SwarmCommand::BroadcastStatus { data } => {
            let topic = IdentTopic::new(TOPIC_STATUS);
            match swarm.behaviour_mut().gossipsub.publish(topic, data) {
                Ok(msg_id) => {
                    tracing::info!("Published status message (id: {})", msg_id);
                }
                Err(e) => {
                    tracing::warn!("Failed to publish status message: {}", e);
                }
            }
        }
        SwarmCommand::BroadcastNotification { data } => {
            let topic = IdentTopic::new(TOPIC_NOTIFY);
            match swarm.behaviour_mut().gossipsub.publish(topic, data) {
                Ok(msg_id) => {
                    tracing::info!("Published notification message (id: {})", msg_id);
                }
                Err(e) => {
                    tracing::warn!("Failed to publish notification message: {}", e);
                }
            }
        }
        SwarmCommand::SendDirectMessage { peer_id, data, msg_id: _ } => {
            let request_id = swarm
                .behaviour_mut()
                .request_response
                .send_request(&peer_id, data);
            tracing::debug!("Sent direct message to {} (id: {})", peer_id, request_id);
        }
    }
}

async fn run_retry_task(
    app_handle: AppHandle,
    cmd_tx: Arc<Mutex<Option<mpsc::Sender<SwarmCommand>>>>,
    pending_messages: Arc<Mutex<HashMap<String, PendingMessage>>>,
    _discovery: Arc<RwLock<DiscoveryService>>,
    should_stop: Arc<AtomicBool>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(5));

    loop {
        interval.tick().await;

        if should_stop.load(Ordering::SeqCst) {
            tracing::info!("Retry task received stop signal");
            break;
        }

        let now = chrono::Utc::now().timestamp_millis();
        let mut to_retry: Vec<PendingMessage> = Vec::new();
        let mut to_fail: Vec<String> = Vec::new();

        {
            let mut pending = pending_messages.lock().await;
            for (_, msg) in pending.iter_mut() {
                let elapsed = now - msg.sent_at;
                if elapsed < 5000 {
                    continue;
                }

                if msg.retry_count >= 3 {
                    to_fail.push(msg.msg_id.clone());
                    continue;
                }

                msg.retry_count += 1;
                msg.sent_at = now;
                to_retry.push(msg.clone());
            }

            for msg_id in &to_fail {
                pending.remove(msg_id);
            }
        }

        for msg_id in to_fail {
            tracing::warn!("Message {} failed after 3 retries", msg_id);
            let _ = app_handle.emit(
                "p2p-message-failed",
                MessageFailedEvent {
                    msg_id,
                    reason: "timeout".to_string(),
                },
            );
        }

        if to_retry.is_empty() {
            continue;
        }

        let tx_guard = cmd_tx.lock().await;
        if let Some(tx) = tx_guard.as_ref() {
            for msg in to_retry {
                tracing::info!(
                    "Retrying message {} (attempt {})",
                    msg.msg_id,
                    msg.retry_count,
                );

                let p2p_msg = P2pMessage {
                    msg_type: "custom".to_string(),
                    data: msg.data.clone(),
                    timestamp: chrono::Utc::now().timestamp_millis(),
                    msg_id: msg.msg_id.clone(),
                };

                match serialize_message(&p2p_msg) {
                    Ok(serialized) => {
                        let cmd = match &msg.target_peer {
                            Some(peer_id_str) => {
                                match peer_id_str.parse::<PeerId>() {
                                    Ok(peer_id) => SwarmCommand::SendMessageToPeer {
                                        peer_id,
                                        data: serialized,
                                        msg_id: msg.msg_id.clone(),
                                    },
                                    Err(e) => {
                                        tracing::warn!(
                                            "Invalid peer ID '{}' for retry: {}",
                                            peer_id_str,
                                            e,
                                        );
                                        continue;
                                    }
                                }
                            }
                            None => SwarmCommand::SendMessage {
                                data: serialized,
                                msg_id: msg.msg_id.clone(),
                            },
                        };

                        if let Err(e) = tx.send(cmd).await {
                            tracing::warn!("Failed to send retry command: {}", e);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            "Failed to serialize message {} for retry: {}",
                            msg.msg_id,
                            e,
                        );
                    }
                }
            }
        }
    }

    tracing::info!("Retry task exited");
}

fn stub_query_messages_after(room_ids: &[String], _after_timestamp: i64) -> Vec<SyncMessageEntry> {
    room_ids
        .iter()
        .map(|room_id| SyncMessageEntry {
            room_id: room_id.clone(),
            messages: Vec::new(),
            latest_timestamp: 0,
        })
        .collect()
}

fn stub_query_room_summaries(_since_timestamp: i64) -> Vec<RoomSummary> {
    Vec::new()
}
