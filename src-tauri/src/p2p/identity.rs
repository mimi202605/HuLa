use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use libp2p::identity::Keypair;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalIdentity {
    pub peer_id: String,
    pub nickname: Option<String>,
    pub avatar_hash: Option<String>,
    pub created_at: i64,
}

pub struct IdentityManager {
    keypair: Keypair,
    profile: LocalIdentity,
}

impl IdentityManager {
    pub fn generate() -> Result<Self> {
        let keypair = Keypair::generate_ed25519();
        let peer_id = keypair.public().to_peer_id().to_string();
        let created_at = chrono::Utc::now().timestamp();

        tracing::info!("Generated new P2P identity: {}", peer_id);

        Ok(Self {
            keypair,
            profile: LocalIdentity {
                peer_id,
                nickname: None,
                avatar_hash: None,
                created_at,
            },
        })
    }

    pub fn load_or_create(data_dir: &Path) -> Result<Self> {
        let key_file = data_dir.join("p2p_identity.json");

        if key_file.exists() {
            match std::fs::read_to_string(&key_file) {
                Ok(content) => {
                    if let Ok(saved) = serde_json::from_str::<SavedIdentity>(&content) {
                        let keypair_bytes = BASE64
                            .decode(&saved.keypair_base64)
                            .map_err(|e| anyhow::anyhow!("Failed to decode keypair base64: {}", e))?;
                        match Keypair::from_protobuf_encoding(&keypair_bytes) {
                            Ok(keypair) => {
                                let peer_id = keypair.public().to_peer_id().to_string();
                                tracing::info!("Loaded existing P2P identity: {}", peer_id);
                                return Ok(Self {
                                    keypair,
                                    profile: LocalIdentity {
                                        peer_id,
                                        nickname: saved.nickname,
                                        avatar_hash: saved.avatar_hash,
                                        created_at: saved.created_at,
                                    },
                                });
                            }
                            Err(e) => {
                                tracing::warn!(
                                    "Failed to deserialize keypair from protobuf: {}, generating new one",
                                    e
                                );
                            }
                        }
                    }
                    tracing::warn!("Failed to parse saved identity, generating new one");
                }
                Err(e) => {
                    tracing::warn!("Failed to read identity file: {}, generating new one", e);
                }
            }
        }

        let manager = Self::generate()?;
        manager.save(data_dir)?;
        Ok(manager)
    }

    pub fn save(&self, data_dir: &Path) -> Result<()> {
        let keypair_bytes = self
            .keypair
            .to_protobuf_encoding()
            .map_err(|e| anyhow::anyhow!("Failed to serialize keypair to protobuf: {}", e))?;
        let keypair_base64 = BASE64.encode(&keypair_bytes);

        let saved = SavedIdentity {
            keypair_base64,
            nickname: self.profile.nickname.clone(),
            avatar_hash: self.profile.avatar_hash.clone(),
            created_at: self.profile.created_at,
        };
        let json = serde_json::to_string_pretty(&saved)?;
        std::fs::create_dir_all(data_dir)?;
        std::fs::write(data_dir.join("p2p_identity.json"), json)?;
        tracing::info!("P2P identity saved to {:?}", data_dir);
        Ok(())
    }

    pub fn keypair(&self) -> &Keypair {
        &self.keypair
    }

    pub fn create_keypair(&self) -> Result<Keypair> {
        let bytes = self
            .keypair
            .to_protobuf_encoding()
            .map_err(|e| anyhow::anyhow!("Failed to serialize keypair: {}", e))?;
        Keypair::from_protobuf_encoding(&bytes)
            .map_err(|e| anyhow::anyhow!("Failed to reconstruct keypair: {}", e))
    }

    pub fn peer_id(&self) -> String {
        self.profile.peer_id.clone()
    }

    pub fn profile(&self) -> &LocalIdentity {
        &self.profile
    }

    pub fn set_nickname(&mut self, nickname: String) {
        self.profile.nickname = Some(nickname);
    }

    pub fn set_avatar_hash(&mut self, hash: String) {
        self.profile.avatar_hash = Some(hash);
    }
}

#[derive(Serialize, Deserialize)]
struct SavedIdentity {
    keypair_base64: String,
    nickname: Option<String>,
    avatar_hash: Option<String>,
    created_at: i64,
}
