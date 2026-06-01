use crate::p2p::types::PeerInfo;
use libp2p::PeerId;
use std::collections::HashMap;
use std::time::Instant;

pub struct DiscoveryService {
    known_peers: HashMap<PeerId, PeerInfo>,
    reconnect_candidates: HashMap<PeerId, ReconnectInfo>,
}

#[allow(dead_code)]
struct ReconnectInfo {
    address: String,
    attempts: u32,
    next_attempt: Instant,
}

impl DiscoveryService {
    pub fn new() -> Self {
        tracing::info!("DiscoveryService created");
        Self {
            known_peers: HashMap::new(),
            reconnect_candidates: HashMap::new(),
        }
    }

    pub fn known_peers(&self) -> Vec<PeerInfo> {
        self.known_peers.values().cloned().collect()
    }

    pub fn connected_peers_count(&self) -> usize {
        self.known_peers.values().filter(|p| p.connected).count()
    }

    pub fn add_discovered_peer(&mut self, peer_id: PeerId) {
        let pid_str = peer_id.to_string();
        self.known_peers.entry(peer_id).or_insert_with(|| {
            tracing::info!("Discovered new peer: {}", pid_str);
            PeerInfo {
                peer_id: pid_str,
                nickname: None,
                avatar_hash: None,
                connected: false,
                last_seen: chrono::Utc::now().timestamp_millis(),
            }
        });
    }

    pub fn expire_peer(&mut self, peer_id: &PeerId) {
        if let Some(info) = self.known_peers.get_mut(peer_id) {
            info.connected = false;
            info.last_seen = chrono::Utc::now().timestamp_millis();
            tracing::info!("Peer expired from mDNS: {}", info.peer_id);
        }
    }

    pub fn set_peer_connected(&mut self, peer_id: &PeerId, connected: bool) {
        if let Some(info) = self.known_peers.get_mut(peer_id) {
            info.connected = connected;
            info.last_seen = chrono::Utc::now().timestamp_millis();
            tracing::debug!(
                "Peer {} connection status: {}",
                info.peer_id,
                connected
            );
        } else if connected {
            let pid_str = peer_id.to_string();
            tracing::info!("Connected to previously unknown peer: {}", pid_str);
            self.known_peers.insert(
                *peer_id,
                PeerInfo {
                    peer_id: pid_str,
                    nickname: None,
                    avatar_hash: None,
                    connected: true,
                    last_seen: chrono::Utc::now().timestamp_millis(),
                },
            );
        }
    }

    pub fn add_reconnect_candidate(&mut self, peer_id: PeerId, address: String) {
        self.reconnect_candidates.insert(
            peer_id,
            ReconnectInfo {
                address,
                attempts: 0,
                next_attempt: Instant::now(),
            },
        );
    }

    pub fn remove_reconnect_candidate(&mut self, peer_id: &PeerId) {
        self.reconnect_candidates.remove(peer_id);
    }

    pub fn get_reconnect_backoff(&mut self, peer_id: &PeerId) -> Option<std::time::Duration> {
        let info = self.reconnect_candidates.get_mut(peer_id)?;
        info.attempts += 1;
        let backoff = std::time::Duration::from_millis(
            500u64.saturating_mul(2u64.saturating_pow(info.attempts.saturating_sub(1))),
        )
        .min(std::time::Duration::from_secs(60));
        info.next_attempt = Instant::now() + backoff;
        Some(backoff)
    }

    pub fn discovered_peers(&self) -> Vec<PeerInfo> {
        self.known_peers.values().cloned().collect()
    }

    pub fn connected_peer_ids(&self) -> Vec<PeerId> {
        self.known_peers
            .iter()
            .filter(|(_, info)| info.connected)
            .map(|(id, _)| *id)
            .collect()
    }

    pub fn is_peer_known(&self, peer_id: &PeerId) -> bool {
        self.known_peers.contains_key(peer_id)
    }

    pub fn update_peer_profile(&mut self, peer_id: &PeerId, nickname: Option<String>, avatar_hash: Option<String>) {
        if let Some(info) = self.known_peers.get_mut(peer_id) {
            if nickname.is_some() {
                info.nickname = nickname;
            }
            if avatar_hash.is_some() {
                info.avatar_hash = avatar_hash;
            }
            tracing::info!(
                "Updated peer profile for {}: nickname={:?}, avatar_hash={:?}",
                info.peer_id,
                info.nickname,
                info.avatar_hash,
            );
        }
    }
}
