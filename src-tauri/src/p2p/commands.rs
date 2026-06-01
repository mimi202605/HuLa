use super::node::P2pNode;
use super::types::*;
use crate::p2p::identity::LocalIdentity;
use crate::p2p::types::PeerInfo;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, OnceLock};
use tauri::AppHandle;
use tokio::sync::RwLock;
use tracing::{error, info};

static GLOBAL_P2P_NODE: OnceLock<Arc<RwLock<Option<P2pNode>>>> = OnceLock::new();

pub fn get_p2p_node_container() -> &'static Arc<RwLock<Option<P2pNode>>> {
    GLOBAL_P2P_NODE.get_or_init(|| {
        info!("Creating global P2P node container");
        Arc::new(RwLock::new(None))
    })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitP2pParams {
    pub client_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendMessageParams {
    pub data: serde_json::Value,
    pub target_peer_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetProfileParams {
    pub nickname: Option<String>,
    pub avatar_hash: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SuccessResponse {
    pub success: bool,
    pub message: Option<String>,
}

impl SuccessResponse {
    pub fn new() -> Self {
        Self {
            success: true,
            message: None,
        }
    }
}

async fn ensure_node_created(app_handle: &AppHandle) -> Result<(), String> {
    let node_container = get_p2p_node_container();
    let mut node_guard = node_container.write().await;
    if node_guard.is_none() {
        let new_node = P2pNode::new(app_handle.clone());
        *node_guard = Some(new_node);
    }
    Ok(())
}

#[tauri::command]
pub async fn p2p_init(
    app_handle: AppHandle,
    params: InitP2pParams,
) -> Result<SuccessResponse, String> {
    info!("Received P2P initialization request, client_id: {}", params.client_id);

    let node_container = get_p2p_node_container();
    let node = {
        let mut node_guard = node_container.write().await;

        if let Some(existing_node) = node_guard.as_ref() {
            let state = existing_node.get_state().await;
            if matches!(state, P2pConnectionState::Connected | P2pConnectionState::Connecting) {
                info!("P2P already connected/connecting, skipping duplicate initialization");
                return Ok(SuccessResponse::new());
            }
            info!("Reusing existing P2P node instance");
            existing_node.clone()
        } else {
            info!("Creating new P2P node instance");
            let new_node = P2pNode::new(app_handle);
            *node_guard = Some(new_node.clone());
            new_node
        }
    };

    let config = P2pConfig {
        listen_port: 0,
        ..Default::default()
    };

    tokio::spawn(async move {
        match node.start(config).await {
            Ok(_) => {
                info!("P2P node started successfully");
            }
            Err(e) => {
                error!("P2P node start failed: {}", e);
            }
        }
    });

    Ok(SuccessResponse::new())
}

#[tauri::command]
pub async fn p2p_disconnect(_app_handle: AppHandle) -> Result<SuccessResponse, String> {
    info!("Received P2P disconnect request");

    let node_container = get_p2p_node_container();
    let mut node_guard = node_container.write().await;

    if let Some(node) = node_guard.take() {
        node.stop().await;
    }

    info!("P2P node disconnected");
    Ok(SuccessResponse::new())
}

#[tauri::command]
pub async fn p2p_send_message(
    _app_handle: AppHandle,
    params: SendMessageParams,
) -> Result<SuccessResponse, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        let result = match &params.target_peer_id {
            Some(peer_id) => node.send_message_to_peer(params.data, peer_id.clone()).await,
            None => node.send_message(params.data).await,
        };
        match result {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to send P2P message: {}", e);
                Err(format!("发送失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_get_state(_app_handle: AppHandle) -> Result<P2pConnectionState, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        Ok(node.get_state().await)
    } else {
        Ok(P2pConnectionState::Disconnected)
    }
}

#[tauri::command]
pub async fn p2p_get_health(_app_handle: AppHandle) -> Result<ConnectionHealth, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        Ok(node.get_health().await)
    } else {
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_is_connected(_app_handle: AppHandle) -> Result<bool, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        Ok(node.is_connected())
    } else {
        Ok(false)
    }
}

#[tauri::command]
pub async fn p2p_get_identity(app_handle: AppHandle) -> Result<LocalIdentity, String> {
    ensure_node_created(&app_handle).await?;

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        Ok(node.identity_profile().await)
    } else {
        Err("P2P 身份初始化失败".to_string())
    }
}

#[tauri::command]
pub async fn p2p_set_profile(
    app_handle: AppHandle,
    params: SetProfileParams,
) -> Result<SuccessResponse, String> {
    info!("Received P2P set profile request");

    ensure_node_created(&app_handle).await?;

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        if let Some(nickname) = params.nickname {
            node.set_nickname(nickname).await;
        }
        if let Some(avatar_hash) = params.avatar_hash {
            node.set_avatar_hash(avatar_hash).await;
        }
        info!("P2P profile updated successfully");
        Ok(SuccessResponse::new())
    } else {
        error!("P2P node not initialized, cannot update profile");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_get_discovered_peers(_app_handle: AppHandle) -> Result<Vec<PeerInfo>, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        Ok(node.discovered_peers().await)
    } else {
        Ok(Vec::new())
    }
}

#[tauri::command]
pub async fn p2p_subscribe_topic(
    _app_handle: AppHandle,
    topic: String,
) -> Result<SuccessResponse, String> {
    info!("Received P2P subscribe topic request: {}", topic);

    validate_topic_name(&topic).map_err(|e| {
        error!("Invalid topic name '{}': {}", topic, e);
        e
    })?;

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.subscribe_topic(topic).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to subscribe to topic: {}", e);
                Err(format!("订阅失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_unsubscribe_topic(
    _app_handle: AppHandle,
    topic: String,
) -> Result<SuccessResponse, String> {
    info!("Received P2P unsubscribe topic request: {}", topic);

    validate_topic_name(&topic).map_err(|e| {
        error!("Invalid topic name '{}': {}", topic, e);
        e
    })?;

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.unsubscribe_topic(topic).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to unsubscribe from topic: {}", e);
                Err(format!("取消订阅失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_publish_message(
    _app_handle: AppHandle,
    topic: String,
    data: serde_json::Value,
) -> Result<SuccessResponse, String> {
    info!("Received P2P publish message request for topic: {}", topic);

    validate_topic_name(&topic).map_err(|e| {
        error!("Invalid topic name '{}': {}", topic, e);
        e
    })?;

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.publish_to_topic(topic, data).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to publish message to topic: {}", e);
                Err(format!("发布失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_get_subscribed_topics(_app_handle: AppHandle) -> Result<Vec<String>, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        Ok(node.subscribed_topics())
    } else {
        Ok(Vec::new())
    }
}

#[tauri::command]
pub async fn p2p_dht_put(
    _app_handle: AppHandle,
    key: String,
    value: String,
) -> Result<SuccessResponse, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.put_record(key, value.into_bytes()).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to put DHT record: {}", e);
                Err(format!("DHT 存储失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_dht_get(
    _app_handle: AppHandle,
    key: String,
) -> Result<SuccessResponse, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.get_record(key).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to get DHT record: {}", e);
                Err(format!("DHT 查询失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_add_bootstrap(
    _app_handle: AppHandle,
    address: String,
) -> Result<SuccessResponse, String> {
    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.add_bootstrap(address).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to add bootstrap node: {}", e);
                Err(format!("添加引导节点失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_broadcast_status(
    _app_handle: AppHandle,
    status: serde_json::Value,
) -> Result<SuccessResponse, String> {
    info!("Received P2P broadcast status request");

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.broadcast_status(status).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to broadcast status: {}", e);
                Err(format!("广播状态失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_broadcast_notification(
    _app_handle: AppHandle,
    notification: serde_json::Value,
) -> Result<SuccessResponse, String> {
    info!("Received P2P broadcast notification request");

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.broadcast_notification(notification).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to broadcast notification: {}", e);
                Err(format!("广播通知失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendFriendRequestParams {
    pub target_peer_id: String,
    pub request_data: serde_json::Value,
}

#[tauri::command]
pub async fn p2p_send_friend_request(
    _app_handle: AppHandle,
    target_peer_id: String,
    request_data: serde_json::Value,
) -> Result<SuccessResponse, String> {
    info!("Received P2P send friend request to: {}", target_peer_id);

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.send_friend_request(target_peer_id, request_data).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to send friend request: {}", e);
                Err(format!("发送好友请求失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_send_friend_approval(
    _app_handle: AppHandle,
    target_peer_id: String,
    approval_data: serde_json::Value,
) -> Result<SuccessResponse, String> {
    info!("Received P2P send friend approval to: {}", target_peer_id);

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.send_friend_approval(target_peer_id, approval_data).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to send friend approval: {}", e);
                Err(format!("发送好友审批失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_request_sync(
    _app_handle: AppHandle,
    target_peer_id: String,
    last_message_timestamp: i64,
    room_ids: Vec<String>,
) -> Result<SuccessResponse, String> {
    info!("Received P2P request sync for peer: {}", target_peer_id);

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.request_sync(target_peer_id, last_message_timestamp, room_ids).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to request sync: {}", e);
                Err(format!("同步请求失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}

#[tauri::command]
pub async fn p2p_request_history_summary(
    _app_handle: AppHandle,
    target_peer_id: String,
    since_timestamp: i64,
) -> Result<SuccessResponse, String> {
    info!("Received P2P request history summary for peer: {}", target_peer_id);

    let node_container = get_p2p_node_container();
    let node_guard = node_container.read().await;

    if let Some(node) = node_guard.as_ref() {
        match node.request_history_summary(target_peer_id, since_timestamp).await {
            Ok(_) => Ok(SuccessResponse::new()),
            Err(e) => {
                error!("Failed to request history summary: {}", e);
                Err(format!("历史摘要请求失败: {}", e))
            }
        }
    } else {
        error!("P2P node not initialized");
        Err("P2P 未初始化".to_string())
    }
}
