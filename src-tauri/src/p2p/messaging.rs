use async_trait::async_trait;
use futures::io::{AsyncReadExt, AsyncWriteExt};
use libp2p::request_response;
use std::io;

use crate::p2p::types::{OfflineMessage, P2pMessage};

const PROTOCOL_NAME: &str = "/hula/p2p-message/1.0.0";

#[derive(Debug, Clone, Default)]
pub struct P2pMessageProtocol;

impl AsRef<str> for P2pMessageProtocol {
    fn as_ref(&self) -> &str {
        PROTOCOL_NAME
    }
}

#[derive(Debug, Clone, Default)]
pub struct P2pMessageCodec;

#[async_trait]
impl request_response::Codec for P2pMessageCodec {
    type Protocol = P2pMessageProtocol;
    type Request = Vec<u8>;
    type Response = Vec<u8>;

    async fn read_request<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Request>
    where
        T: futures::io::AsyncRead + Unpin + Send,
    {
        read_length_prefixed(io).await
    }

    async fn read_response<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: futures::io::AsyncRead + Unpin + Send,
    {
        read_length_prefixed(io).await
    }

    async fn write_request<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
        req: Self::Request,
    ) -> io::Result<()>
    where
        T: futures::io::AsyncWrite + Unpin + Send,
    {
        write_length_prefixed(io, &req).await
    }

    async fn write_response<T>(
        &mut self,
        _protocol: &Self::Protocol,
        io: &mut T,
        res: Self::Response,
    ) -> io::Result<()>
    where
        T: futures::io::AsyncWrite + Unpin + Send,
    {
        write_length_prefixed(io, &res).await
    }
}

async fn read_length_prefixed<T>(io: &mut T) -> io::Result<Vec<u8>>
where
    T: futures::io::AsyncRead + Unpin + Send,
{
    let mut len_buf = [0u8; 4];
    io.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > 10 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Message too large: {} bytes", len),
        ));
    }
    let mut data = vec![0u8; len];
    io.read_exact(&mut data).await?;
    Ok(data)
}

async fn write_length_prefixed<T>(io: &mut T, data: &[u8]) -> io::Result<()>
where
    T: futures::io::AsyncWrite + Unpin + Send,
{
    let len = data.len() as u32;
    io.write_all(&len.to_be_bytes()).await?;
    io.write_all(data).await?;
    io.close().await?;
    Ok(())
}

pub fn serialize_message(msg: &P2pMessage) -> anyhow::Result<Vec<u8>> {
    Ok(serde_json::to_vec(msg)?)
}

pub fn deserialize_message(data: &[u8]) -> anyhow::Result<P2pMessage> {
    Ok(serde_json::from_slice(data)?)
}

pub fn make_ack_response(original_msg_id: &str) -> Vec<u8> {
    let ack = P2pMessage {
        msg_type: "ack".to_string(),
        data: serde_json::json!({ "msgId": original_msg_id }),
        timestamp: chrono::Utc::now().timestamp_millis(),
        msg_id: uuid::Uuid::new_v4().to_string(),
    };
    serde_json::to_vec(&ack).unwrap_or_else(|_| b"ACK".to_vec())
}

pub struct OfflineMessageStore {
    messages: Vec<OfflineMessage>,
}

impl OfflineMessageStore {
    pub fn new() -> Self {
        Self {
            messages: Vec::new(),
        }
    }

    pub fn store(&mut self, target_peer_id: &str, data: &serde_json::Value) {
        tracing::info!(
            "Storing offline message for peer {} (queue size: {})",
            target_peer_id,
            self.messages.len() + 1,
        );
        self.messages.push(OfflineMessage {
            target_peer_id: target_peer_id.to_string(),
            data: data.clone(),
            created_at: chrono::Utc::now().timestamp_millis(),
        });
    }

    pub fn drain_for_peer(&mut self, peer_id: &str) -> Vec<OfflineMessage> {
        let (matching, remaining): (Vec<_>, Vec<_>) = self
            .messages
            .drain(..)
            .partition(|msg| msg.target_peer_id == peer_id);
        self.messages = remaining;
        if !matching.is_empty() {
            tracing::info!(
                "Drained {} offline messages for peer {}",
                matching.len(),
                peer_id,
            );
        }
        matching
    }
}
