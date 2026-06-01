# Tasks

- [x] Task 1: 搭建 Rust P2P 模块基础框架
  - [x] SubTask 1.1: 在 `src-tauri/Cargo.toml` 中添加 libp2p、libp2p-mdns、libp2p-kad、libp2p-gossipsub、libp2p-noise、ed25519-dalek 等依赖
  - [x] SubTask 1.2: 创建 `src-tauri/src/p2p/` 模块目录结构（mod.rs, node.rs, discovery.rs, messaging.rs, identity.rs, types.rs, commands.rs）
  - [x] SubTask 1.3: 在 `src-tauri/src/lib.rs` 中注册 P2P 模块，替换原 websocket 模块引用
  - [x] SubTask 1.4: 定义 P2P 模块的核心类型（P2pConfig, P2pEvent, P2pState 等），位于 `types.rs`

- [x] Task 2: 实现本地用户身份系统
  - [x] SubTask 2.1: 实现 Ed25519 密钥对生成与本地加密存储（`identity.rs`）
  - [x] SubTask 2.2: 实现 PeerId 从公钥派生，作为用户唯一标识
  - [x] SubTask 2.3: 实现 Tauri 命令：`p2p_get_identity`、`p2p_set_profile`（昵称、头像）
  - [x] SubTask 2.4: 前端适配：修改 `useLogin.ts`，首次使用时调用 `p2p_get_identity` 生成身份，后续自动加载

- [x] Task 3: 实现 mDNS 节点自动发现
  - [x] SubTask 3.1: 实现 mDNS 服务发现逻辑（`discovery.rs`），监听局域网内 HuLa 节点广播
  - [x] SubTask 3.2: 实现节点上线/离线事件检测，通过 Tauri 事件 `p2p-peer-discovered` / `p2p-peer-expired` 通知前端
  - [x] SubTask 3.3: 实现节点信息交换（昵称、头像哈希），在发现后自动拉取

- [x] Task 4: 实现 P2P 节点核心与连接管理
  - [x] SubTask 4.1: 实现 libp2p Swarm 构建与事件循环（`node.rs`），集成 Noise 加密传输
  - [x] SubTask 4.2: 实现连接状态管理（Connecting / Connected / Disconnected），通过 `p2p-connection-state-changed` 事件通知前端
  - [x] SubTask 4.3: 实现连接断开自动重连（指数退避策略）
  - [x] SubTask 4.4: 实现 Tauri 命令：`p2p_init`、`p2p_connect`、`p2p_disconnect`

- [x] Task 5: 实现 Kademlia DHT 寻址
  - [x] SubTask 5.1: 集成 Kademlia DHT 协议到 Swarm，用于局域网内用户寻址
  - [x] SubTask 5.2: 实现用户 PeerId 到网络地址的映射查询
  - [x] SubTask 5.3: 实现可选引导节点（Bootstrap Node）配置，支持跨子网发现

- [x] Task 6: 实现点对点消息传输
  - [x] SubTask 6.1: 实现一对一消息发送与接收（`messaging.rs`），基于 libp2p 请求-响应协议
  - [x] SubTask 6.2: 实现消息送达确认（ACK）机制
  - [x] SubTask 6.3: 实现离线消息缓存：消息存入本地 SQLite，待对方上线后自动发送
  - [x] SubTask 6.4: 实现 Tauri 命令：`p2p_send_message`，接口签名与原 `ws_send_message` 兼容
  - [x] SubTask 6.5: 实现消息接收事件 `p2p-receive-message`，保持与原 `ws-receive-message` 事件格式兼容

- [x] Task 7: 实现 Gossipsub 群聊广播
  - [x] SubTask 7.1: 集成 Gossipsub 协议到 Swarm，每个群聊对应一个 Topic
  - [x] SubTask 7.2: 实现群消息发送：发布到对应 Topic
  - [x] SubTask 7.3: 实现群消息接收：订阅 Topic 并处理收到的消息
  - [x] SubTask 7.4: 实现群成员动态加入/退出 Topic 订阅

- [x] Task 8: 重构 WebRTC 信令为 P2P 直传
  - [x] SubTask 8.1: 实现信令消息通过 P2P 数据通道直接传输（SDP Offer/Answer、ICE Candidate）
  - [x] SubTask 8.2: 修改 `useWebRtc.ts`，将 `rustWebSocketClient.sendMessage({ type: WsRequestMsgType.WEBRTC_SIGNAL })` 替换为 P2P 信令发送
  - [x] SubTask 8.3: 实现多人通话信令通过 Gossipsub 广播

- [x] Task 9: 实现在线状态与通知的 P2P 广播
  - [x] SubTask 9.1: 实现用户上线/下线状态通过 Gossipsub 特定 Topic 广播
  - [x] SubTask 9.2: 实现用户自定义状态（忙碌、离开等）变更广播
  - [x] SubTask 9.3: 实现好友请求/审批的 P2P 直传
  - [x] SubTask 9.4: 实现群成员变动、群信息变更等通知的 Gossipsub 广播

- [x] Task 10: 实现消息增量同步
  - [x] SubTask 10.1: 实现连接建立后的消息时间戳交换协议
  - [x] SubTask 10.2: 实现缺失消息拉取：根据时间戳差异请求对端发送缺失消息
  - [x] SubTask 10.3: 实现首次添加好友时的历史消息摘要交换

- [x] Task 11: 前端 P2P 客户端适配层
  - [x] SubTask 11.1: 创建 `src/services/p2pClient.ts`，封装 Tauri invoke 调用，提供与原 `rustWebSocketClient` 兼容的接口
  - [x] SubTask 11.2: 修改 `src/services/webSocketAdapter.ts`，切换为 P2P 客户端
  - [x] SubTask 11.3: 修改 `src/services/webSocketRust.ts`，替换为 P2P 事件监听（`p2p-receive-message` 等），保持 `useMitt.emit` 事件名兼容
  - [x] SubTask 11.4: 修改 `src/stores/ws.ts`，适配 P2P 连接状态
  - [x] SubTask 11.5: 扩展 `src/services/wsType.ts`，添加 P2P 专用消息类型和事件枚举

- [x] Task 12: 移除旧 WebSocket 模块
  - [x] SubTask 12.1: 移除 `src-tauri/src/websocket/` 目录及模块引用
  - [x] SubTask 12.2: 移除 `src-tauri/src/im_request_client.rs` 中不再需要的 HTTP 通信逻辑
  - [x] SubTask 12.3: 清理 `src-tauri/src/command/` 中与 WebSocket 直接相关的命令
  - [x] SubTask 12.4: 清理前端中残留的 WebSocket Worker 引用

- [x] Task 13: 端到端集成测试
  - [x] SubTask 13.1: 编写 Rust 单元测试：P2P 节点启动、mDNS 发现、消息收发
  - [x] SubTask 13.2: 编写双节点集成测试：两个节点互相发现、发送消息、接收消息
  - [x] SubTask 13.3: 编写群聊场景测试：3+ 节点加入同一群聊 Topic，验证消息广播
  - [x] SubTask 13.4: 编写离线消息测试：节点 A 离线时节点 B 发送消息，A 上线后收到

# Task Dependencies
- [Task 2] depends on [Task 1] (身份系统依赖 P2P 模块基础框架)
- [Task 3] depends on [Task 1] (mDNS 发现依赖 P2P 模块基础框架)
- [Task 4] depends on [Task 1] (节点核心依赖 P2P 模块基础框架)
- [Task 5] depends on [Task 4] (DHT 寻址依赖节点核心)
- [Task 6] depends on [Task 4, Task 2] (消息传输依赖节点核心和身份系统)
- [Task 7] depends on [Task 4] (Gossipsub 依赖节点核心)
- [Task 8] depends on [Task 6] (WebRTC 信令依赖消息传输)
- [Task 9] depends on [Task 7] (状态广播依赖 Gossipsub)
- [Task 10] depends on [Task 6] (消息同步依赖消息传输)
- [Task 11] depends on [Task 6, Task 7, Task 9] (前端适配依赖后端 P2P 功能完成)
- [Task 12] depends on [Task 11] (移除旧模块需在新模块完全替代后)
- [Task 13] depends on [Task 12] (集成测试在所有模块完成后进行)
