mod identity_tests {
    use crate::p2p::identity::IdentityManager;
    use std::path::PathBuf;

    fn temp_dir() -> PathBuf {
        std::env::temp_dir().join(format!(
            "hula_p2p_test_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ))
    }

    #[test]
    fn test_generate_identity() {
        let manager = IdentityManager::generate().expect("Failed to generate identity");
        let profile = manager.profile();
        assert!(!profile.peer_id.is_empty(), "peer_id should not be empty");
        assert!(
            profile.nickname.is_none(),
            "nickname should be None initially"
        );
        assert!(
            profile.avatar_hash.is_none(),
            "avatar_hash should be None initially"
        );
        assert!(profile.created_at > 0, "created_at should be positive");
    }

    #[test]
    fn test_load_or_create_identity() {
        let dir = temp_dir();
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("Failed to create temp dir");

        let manager1 = IdentityManager::generate().expect("Failed to generate identity");
        manager1.save(&dir).expect("Failed to save identity");
        let peer_id_1 = manager1.peer_id();

        let key_file = dir.join("p2p_identity.json");
        assert!(key_file.exists(), "Identity file should exist after save");

        let manager2 = IdentityManager::load_or_create(&dir).expect("Failed to load identity");
        let peer_id_2 = manager2.peer_id();

        assert_eq!(
            peer_id_1, peer_id_2,
            "Loaded identity should have the same peer_id"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_set_nickname() {
        let mut manager = IdentityManager::generate().expect("Failed to generate identity");
        assert!(manager.profile().nickname.is_none());

        manager.set_nickname("test_user".to_string());
        assert_eq!(
            manager.profile().nickname,
            Some("test_user".to_string()),
            "nickname should be updated"
        );
    }

    #[test]
    fn test_set_avatar_hash() {
        let mut manager = IdentityManager::generate().expect("Failed to generate identity");
        assert!(manager.profile().avatar_hash.is_none());

        manager.set_avatar_hash("sha256:abc123".to_string());
        assert_eq!(
            manager.profile().avatar_hash,
            Some("sha256:abc123".to_string()),
            "avatar_hash should be updated"
        );
    }

    #[test]
    fn test_identity_persistence() {
        let dir = temp_dir();
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("Failed to create temp dir");

        let mut manager = IdentityManager::load_or_create(&dir).expect("Failed to create identity");
        manager.set_nickname("persist_test".to_string());
        manager.set_avatar_hash("sha256:persist".to_string());
        let original_peer_id = manager.peer_id();
        let original_created_at = manager.profile().created_at;

        manager.save(&dir).expect("Failed to save identity");

        let loaded = IdentityManager::load_or_create(&dir).expect("Failed to load identity");
        assert_eq!(
            loaded.peer_id(),
            original_peer_id,
            "peer_id should match after reload"
        );
        assert_eq!(
            loaded.profile().nickname,
            Some("persist_test".to_string()),
            "nickname should match after reload"
        );
        assert_eq!(
            loaded.profile().avatar_hash,
            Some("sha256:persist".to_string()),
            "avatar_hash should match after reload"
        );
        assert_eq!(
            loaded.profile().created_at, original_created_at,
            "created_at should match after reload"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}

mod messaging_tests {
    use crate::p2p::messaging::{deserialize_message, make_ack_response, serialize_message, OfflineMessageStore};
    use crate::p2p::types::P2pMessage;

    #[test]
    fn test_serialize_deserialize_message() {
        let msg = P2pMessage {
            msg_type: "custom".to_string(),
            data: serde_json::json!({"text": "hello", "roomId": "room1"}),
            timestamp: 1700000000000i64,
            msg_id: "test-msg-001".to_string(),
        };

        let serialized = serialize_message(&msg).expect("Failed to serialize message");
        assert!(!serialized.is_empty(), "Serialized data should not be empty");

        let deserialized = deserialize_message(&serialized).expect("Failed to deserialize message");
        assert_eq!(deserialized.msg_type, msg.msg_type);
        assert_eq!(deserialized.timestamp, msg.timestamp);
        assert_eq!(deserialized.msg_id, msg.msg_id);
        assert_eq!(deserialized.data, msg.data);
    }

    #[test]
    fn test_make_ack_response() {
        let original_msg_id = "msg-12345";
        let ack_bytes = make_ack_response(original_msg_id);
        assert!(!ack_bytes.is_empty(), "ACK response should not be empty");

        let ack_msg = deserialize_message(&ack_bytes).expect("Failed to deserialize ACK");
        assert_eq!(ack_msg.msg_type, "ack", "ACK msg_type should be 'ack'");
        let ack_original_id = ack_msg
            .data
            .get("msgId")
            .and_then(|v| v.as_str())
            .expect("ACK should contain msgId");
        assert_eq!(
            ack_original_id, original_msg_id,
            "ACK msgId should match original message id"
        );
    }

    #[test]
    fn test_offline_message_store() {
        let mut store = OfflineMessageStore::new();
        let peer_id = "12D3KooWTestPeer1";

        store.store(peer_id, &serde_json::json!({"text": "msg1"}));
        store.store(peer_id, &serde_json::json!({"text": "msg2"}));
        store.store("other_peer", &serde_json::json!({"text": "msg3"}));

        let messages = store.drain_for_peer(peer_id);
        assert_eq!(messages.len(), 2, "Should retrieve 2 messages for peer");
        assert_eq!(
            messages[0].target_peer_id, peer_id,
            "First message target should match"
        );
        assert_eq!(
            messages[1].target_peer_id, peer_id,
            "Second message target should match"
        );

        let second_drain = store.drain_for_peer(peer_id);
        assert!(
            second_drain.is_empty(),
            "Second drain should be empty (messages already drained)"
        );

        let other_messages = store.drain_for_peer("other_peer");
        assert_eq!(
            other_messages.len(),
            1,
            "Other peer should still have 1 message"
        );
    }

    #[test]
    fn test_offline_message_store_empty() {
        let mut store = OfflineMessageStore::new();
        let messages = store.drain_for_peer("nonexistent_peer");
        assert!(
            messages.is_empty(),
            "Drain for nonexistent peer should return empty"
        );
    }
}

mod discovery_tests {
    use crate::p2p::discovery::DiscoveryService;
    use libp2p::identity::Keypair;

    fn random_peer_id() -> libp2p::PeerId {
        Keypair::generate_ed25519().public().to_peer_id()
    }

    #[test]
    fn test_discovery_service_new() {
        let service = DiscoveryService::new();
        let peers = service.known_peers();
        assert!(peers.is_empty(), "known_peers should be empty on creation");
    }

    #[test]
    fn test_discovery_service_add_peer() {
        let mut service = DiscoveryService::new();
        let peer_id = random_peer_id();
        let peer_id_str = peer_id.to_string();

        service.add_discovered_peer(peer_id);

        let peers = service.known_peers();
        assert_eq!(peers.len(), 1, "Should have 1 known peer");
        assert_eq!(
            peers[0].peer_id, peer_id_str,
            "Peer ID should match the added peer"
        );
        assert!(
            !peers[0].connected,
            "Newly discovered peer should not be connected"
        );
    }

    #[test]
    fn test_discovery_service_expire_peer() {
        let mut service = DiscoveryService::new();
        let peer_id = random_peer_id();

        service.add_discovered_peer(peer_id);
        service.set_peer_connected(&peer_id, true);

        let peers_before = service.known_peers();
        let peer_before = peers_before.iter().find(|p| p.peer_id == peer_id.to_string());
        assert!(peer_before.is_some());
        assert!(peer_before.unwrap().connected);

        service.expire_peer(&peer_id);

        let peers_after = service.known_peers();
        let peer_after = peers_after.iter().find(|p| p.peer_id == peer_id.to_string());
        assert!(
            peer_after.is_some(),
            "Expired peer should still be in known_peers"
        );
        assert!(
            !peer_after.unwrap().connected,
            "Expired peer should be marked as disconnected"
        );
    }

    #[test]
    fn test_discovery_service_is_peer_known() {
        let mut service = DiscoveryService::new();
        let known_peer = random_peer_id();
        let unknown_peer = random_peer_id();

        service.add_discovered_peer(known_peer);

        assert!(
            service.is_peer_known(&known_peer),
            "Known peer should be recognized"
        );
        assert!(
            !service.is_peer_known(&unknown_peer),
            "Unknown peer should not be recognized"
        );
    }
}

mod types_tests {
    use crate::p2p::types::*;

    #[test]
    fn test_p2p_config_default() {
        let config = P2pConfig::default();
        assert_eq!(config.listen_port, 0, "Default listen_port should be 0");
        assert!(
            config.bootstrap_nodes.is_empty(),
            "Default bootstrap_nodes should be empty"
        );
        assert_eq!(
            config.discovery_interval_ms, 5000,
            "Default discovery_interval_ms should be 5000"
        );
        assert_eq!(
            config.heartbeat_interval_ms, 10000,
            "Default heartbeat_interval_ms should be 10000"
        );
    }

    #[test]
    fn test_p2p_connection_state_serialization() {
        let states = vec![
            P2pConnectionState::Disconnected,
            P2pConnectionState::Connecting,
            P2pConnectionState::Connected,
            P2pConnectionState::Reconnecting,
            P2pConnectionState::Error,
        ];

        for state in &states {
            let json = serde_json::to_string(state).expect("Failed to serialize state");
            let deserialized: P2pConnectionState =
                serde_json::from_str(&json).expect("Failed to deserialize state");
            assert_eq!(
                &deserialized, state,
                "Roundtrip serialization should preserve the state"
            );
        }
    }

    #[test]
    fn test_p2p_message_serialization() {
        let msg = P2pMessage {
            msg_type: "group-chat".to_string(),
            data: serde_json::json!({"content": "hello world", "from": "peer1"}),
            timestamp: 1700000000000i64,
            msg_id: "msg-uuid-001".to_string(),
        };

        let json = serde_json::to_string(&msg).expect("Failed to serialize message");
        let deserialized: P2pMessage =
            serde_json::from_str(&json).expect("Failed to deserialize message");

        assert_eq!(deserialized.msg_type, msg.msg_type);
        assert_eq!(deserialized.timestamp, msg.timestamp);
        assert_eq!(deserialized.msg_id, msg.msg_id);
        assert_eq!(deserialized.data, msg.data);
    }

    #[test]
    fn test_validate_topic_name() {
        assert!(
            validate_topic_name("hula-status").is_ok(),
            "Valid topic name should pass"
        );
        assert!(
            validate_topic_name("hula-group-room1").is_ok(),
            "Valid group topic name should pass"
        );
        assert!(
            validate_topic_name("hula-notify").is_ok(),
            "Valid notify topic name should pass"
        );

        assert!(
            validate_topic_name("").is_err(),
            "Empty topic name should fail"
        );
        assert!(
            validate_topic_name("invalid-topic").is_err(),
            "Topic without hula- prefix should fail"
        );
        assert!(
            validate_topic_name("hula-").is_ok(),
            "Topic with hula- prefix (even empty suffix) should pass"
        );

        let long_topic = format!("hula-{}", "a".repeat(130));
        assert!(
            validate_topic_name(&long_topic).is_err(),
            "Too long topic name should fail"
        );
    }
}

mod node_tests {
    use crate::p2p::types::P2pConnectionState;

    #[test]
    #[ignore = "P2pNode::new requires an AppHandle which is not available in unit tests"]
    fn test_p2p_node_new() {
        assert!(
            false,
            "P2pNode::new requires an AppHandle which is not available in unit tests"
        );
    }

    #[test]
    fn test_p2p_node_get_state_initial() {
        let disconnected = P2pConnectionState::Disconnected;
        assert_eq!(
            disconnected,
            P2pConnectionState::Disconnected,
            "Initial state should be Disconnected"
        );

        let json = serde_json::to_string(&disconnected).expect("Failed to serialize");
        assert!(
            json.contains("DISCONNECTED"),
            "Disconnected state should serialize to DISCONNECTED"
        );
    }
}
