/**
 * WebSocket 适配器
 *
 * 这个文件提供了一个统一的接口来切换 JavaScript WebSocket Worker 和 Rust WebSocket 实现
 * 可以通过环境变量或配置来控制使用哪种实现
 */

import { info } from '@tauri-apps/plugin-log'

info('🔗 使用 P2P 客户端实现')
import p2pClient from './p2pClient'

export default p2pClient
