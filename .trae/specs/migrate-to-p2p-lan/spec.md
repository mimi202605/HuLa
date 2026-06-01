# 局域网点对点通信架构迁移 Spec

## Why
当前 HuLa 的所有客户端通信（聊天消息、在线状态、信令等）完全依赖中心化 WebSocket 服务器，一旦服务器不可用，局域网内的用户也无法互相通信。将通信架构改为基于分布式点对点（P2P）技术，专注于局域网场景，可以让用户在无需特定服务器的情况下直接通信，提升可用性、降低延迟、消除单点故障。

## What Changes
- **BREAKING**: 移除对中心化 WebSocket 服务器的硬依赖，所有消息收发改为 P2P 直连或局域网多播
- **BREAKING**: 重构 Rust 后端 `websocket` 模块为 `p2p` 模块，实现基于 mDNS 服务发现 + libp2p 的 P2P 通信层
- **BREAKING**: 前端 `webSocketRust.ts` / `webSocketAdapter.ts` 替换为 `p2pClient.ts`，提供与上层兼容的消息收发接口
- 新增局域网节点自动发现机制（mDNS/DNS-SD）
- 新增分布式哈希表（Kademlia DHT）用于局域网内用户寻址
- 新增 Gossipsub 协议用于群聊消息广播
- 重构 WebRTC 信令交换，从服务器中转改为 P2P 直传
- 新增本地用户身份系统（基于 Ed25519 密钥对），替代服务器 Token 认证
- 新增消息离线缓存与同步机制（基于本地 SQLite + 对端同步）
- 保留可选的"引导节点"（Bootstrap Node）模式，用于跨子网或首次发现

## Impact
- Affected specs: 消息收发、在线状态、好友系统、群聊、视频通话信令、登录认证、朋友圈
- Affected code:
  - `src-tauri/src/websocket/` — 整个模块需重写为 P2P 模块
  - `src/services/webSocketRust.ts` — 替换为 P2P 客户端
  - `src/services/webSocketAdapter.ts` — 替换为 P2P 适配器
  - `src/hooks/useWebRtc.ts` — 信令交换改为 P2P 直传
  - `src/stores/ws.ts` — 重构为 P2P 连接状态管理
  - `src/hooks/useLogin.ts` — 改为本地身份认证
  - `src-tauri/src/im_request_client.rs` — 移除或重构 HTTP 请求客户端
  - `src-tauri/src/command/` — 多个命令需适配 P2P 接口
  - `src/services/wsType.ts` — 消息类型需扩展 P2P 专用类型
  - `src-tauri/Cargo.toml` — 新增 libp2p 等依赖

## ADDED Requirements

### Requirement: P2P 通信层（Rust 后端）
系统 SHALL 在 Rust 后端基于 libp2p 实现完整的 P2P 通信层，替代现有 WebSocket 客户端模块。

#### Scenario: 节点启动与发现
- **WHEN** 用户启动应用并加入局域网
- **THEN** 系统通过 mDNS 自动发现局域网内的其他 HuLa 节点，并通过 Kademlia DHT 注册自身地址

#### Scenario: 节点间直连建立
- **WHEN** 发现目标节点后
- **THEN** 系统使用 Noise 协议加密建立点对点连接，连接状态通过 Tauri 事件通知前端

#### Scenario: 连接断开与重连
- **WHEN** P2P 连接因网络波动断开
- **THEN** 系统自动尝试重连，采用指数退避策略，并在重连成功后同步离线期间的消息

### Requirement: 局域网节点自动发现
系统 SHALL 提供 mDNS/DNS-SD 服务发现机制，使局域网内的 HuLa 节点无需手动配置即可互相发现。

#### Scenario: 自动发现同网段节点
- **WHEN** 应用启动且处于局域网环境
- **THEN** 在 5 秒内发现同子网内已在线的 HuLa 节点，并通过 Tauri 事件推送节点列表到前端

#### Scenario: 节点离线感知
- **WHEN** 某节点从局域网消失
- **THEN** 在 15 秒内检测到节点离线，并通知前端更新在线状态

### Requirement: 本地用户身份认证
系统 SHALL 基于公钥密码学（Ed25519）实现本地用户身份系统，替代服务器 Token 认证。

#### Scenario: 首次使用生成身份
- **WHEN** 用户首次启动应用
- **THEN** 系统自动生成 Ed25519 密钥对，公钥作为用户唯一标识（PeerId），私钥加密存储在本地

#### Scenario: 身份验证
- **WHEN** 两个节点建立 P2P 连接
- **THEN** 通过 Noise 协议握手自动完成双向身份验证，无需额外登录流程

#### Scenario: 好友认证
- **WHEN** 用户添加好友
- **THEN** 系统交换公钥指纹，用户确认后建立信任关系

### Requirement: 点对点消息传输
系统 SHALL 支持节点间直接传输聊天消息，无需服务器中转。

#### Scenario: 一对一消息发送
- **WHEN** 用户向另一在线用户发送消息
- **THEN** 消息通过已建立的 P2P 连接直接传输，延迟低于 50ms（局域网内）

#### Scenario: 消息送达确认
- **WHEN** 接收方成功收到消息
- **THEN** 发送方收到送达回执（ACK），超时未收到则标记为发送失败

#### Scenario: 离线消息缓存
- **WHEN** 目标节点不在线
- **THEN** 消息缓存在本地 SQLite 数据库，待对方上线后自动发送

### Requirement: 群聊消息广播（Gossipsub）
系统 SHALL 基于 Gossipsub 协议实现群聊消息的高效广播。

#### Scenario: 群消息发送
- **WHEN** 用户在群聊中发送消息
- **THEN** 消息通过 Gossipsub 协议广播到群内所有在线节点

#### Scenario: 群成员动态加入
- **WHEN** 新节点加入群聊主题（Topic）
- **THEN** Gossipsub 网格自动调整，新成员开始接收群消息

### Requirement: WebRTC 信令 P2P 直传
系统 SHALL 将 WebRTC 信令交换从服务器中转改为通过 P2P 连接直接传输。

#### Scenario: 通话信令交换
- **WHEN** 用户发起音视频通话
- **THEN** SDP Offer/Answer 和 ICE Candidate 通过已建立的 P2P 数据通道直接传输给对方，无需服务器中转

#### Scenario: 多人通话信令
- **WHEN** 发起多人视频通话
- **THEN** 信令通过 Gossipsub 广播到群内所有参与者

### Requirement: 前端 P2P 客户端适配
系统 SHALL 在前端提供与现有消息接口兼容的 P2P 客户端，最小化上层代码改动。

#### Scenario: 消息收发接口兼容
- **WHEN** 上层组件（如 `useMessageSender`、`useMessage`）调用消息发送接口
- **THEN** P2P 客户端提供与原 `rustWebSocketClient.sendMessage()` 相同的接口签名，内部路由到 P2P 层

#### Scenario: 事件监听兼容
- **WHEN** 前端监听消息事件（如 `ws-receive-message`、`ws-online` 等）
- **THEN** P2P 客户端通过 Tauri 事件系统发出相同名称的事件，保持事件协议兼容

### Requirement: 可选引导节点
系统 SHALL 支持可选的引导节点（Bootstrap Node）模式，用于跨子网发现和首次连接。

#### Scenario: 跨子网通信
- **WHEN** 目标节点不在同一子网
- **THEN** 用户可配置引导节点地址，通过中继发现并连接目标节点

#### Scenario: 纯局域网模式
- **WHEN** 用户未配置引导节点
- **THEN** 系统仅使用 mDNS 发现同子网节点，功能完全可用

## MODIFIED Requirements

### Requirement: 登录流程
原登录流程依赖服务器返回二维码和 Token。现改为：
- 首次使用：自动生成本地密钥对，设置用户昵称和头像
- 后续使用：自动加载本地身份，无需登录
- 好友添加：通过交换 PeerId 或二维码（含公钥指纹）建立联系

### Requirement: 在线状态推送
原在线状态通过服务器 WebSocket 推送。现改为：
- 节点上线：通过 mDNS 广播 Presence 消息
- 节点下线：通过心跳超时检测 + 离线广播通知
- 状态变更：通过 Gossipsub 特定 Topic 广播

### Requirement: 消息同步
原消息同步依赖服务器 API。现改为：
- 增量同步：连接建立后与对端交换消息时间戳，拉取缺失消息
- 完整同步：首次添加好友时，双方交换历史消息摘要

## REMOVED Requirements

### Requirement: 服务器 WebSocket 连接
**Reason**: 通信架构从中心化服务器改为 P2P，不再需要 WebSocket 服务器连接
**Migration**: `src-tauri/src/websocket/` 模块整体替换为 `src-tauri/src/p2p/` 模块

### Requirement: 服务器 Token 认证
**Reason**: 改用本地 Ed25519 密钥对认证，无需服务器颁发的 Token
**Migration**: 移除 Token 相关的存储、刷新、过期检测逻辑

### Requirement: HTTP IM 请求客户端
**Reason**: 大部分 API 调用（消息同步、联系人获取等）改为 P2P 直连获取
**Migration**: 保留部分可选的 HTTP 接口用于引导节点配置，移除核心通信依赖
