import { invoke } from '@tauri-apps/api/core'
import { listen, type UnlistenFn } from '@tauri-apps/api/event'
import { error, info, warn } from '@tauri-apps/plugin-log'
import { useMitt } from '@/hooks/useMitt'
import { WsResponseMessageType } from '@/services/wsType'
import { useContactStore } from '@/stores/contacts'

class ListenerController {
  private listeners: Set<UnlistenFn> = new Set()
  private isAborted = false

  add(unlisten: UnlistenFn): void {
    if (this.isAborted) {
      unlisten()
      return
    }
    this.listeners.add(unlisten)
  }

  async abort(): Promise<void> {
    if (this.isAborted) return

    this.isAborted = true
    const cleanupPromises: Promise<void>[] = []

    for (const unlisten of this.listeners) {
      cleanupPromises.push(
        Promise.resolve()
          .then(() => unlisten())
          .catch((err) => {
            error(`[P2pClient][ListenerController] 清理监听器失败: ${err}`)
          })
      )
    }

    try {
      await Promise.race([
        Promise.all(cleanupPromises),
        new Promise((_, reject) => setTimeout(() => reject(new Error('清理超时')), 5000))
      ])
    } catch (err) {
      warn(`[P2pClient][ListenerController] 部分监听器清理可能未完成: ${err}`)
    }

    this.listeners.clear()
    info(`[P2pClient][ListenerController] 已清理所有监听器`)
  }

  get size(): number {
    return this.listeners.size
  }

  get aborted(): boolean {
    return this.isAborted
  }
}

type P2pMessagePayload = {
  type: string
  data?: any
}

class P2pClient {
  private listenerController: ListenerController = new ListenerController()

  constructor() {
    info('[P2pClient] P2P 客户端初始化')
  }

  async initConnect(): Promise<void> {
    try {
      const clientId = localStorage.getItem('clientId')

      const params = {
        clientId: clientId || ''
      }

      info(`[P2pClient] 初始化连接参数: ${JSON.stringify(params)}`)

      await invoke('p2p_init', { params })

      info('[P2pClient] P2P 连接初始化成功')
    } catch (err) {
      error(`[P2pClient] 连接初始化失败: ${err}`)
      throw err
    }
  }

  async disconnect(): Promise<void> {
    try {
      await invoke('p2p_disconnect')
      info('[P2pClient] P2P 连接已断开')
    } catch (err) {
      error(`[P2pClient] 断开连接失败: ${err}`)
    }
  }

  async sendMessage(data: any): Promise<void> {
    try {
      await invoke('p2p_send_message', {
        params: { data }
      })
    } catch (err: any) {
      error(`[P2pClient] 发送消息失败: ${err}`)
      throw err
    }
  }

  async getState(): Promise<string> {
    try {
      const state = await invoke<string>('p2p_get_state')
      return state
    } catch (err) {
      error(`[P2pClient] 获取连接状态失败: ${err}`)
      return 'ERROR'
    }
  }

  async forceReconnect(): Promise<void> {
    try {
      await invoke('p2p_force_reconnect')
      info('[P2pClient] 强制重连成功')
    } catch (err) {
      error(`[P2pClient] 强制重连失败: ${err}`)
      throw err
    }
  }

  async isConnected(): Promise<boolean> {
    try {
      const connected = await invoke<boolean>('p2p_is_connected')
      return connected
    } catch (err) {
      error(`[P2pClient] 检查连接状态失败: ${err}`)
      return false
    }
  }

  private routeMessage(payload: P2pMessagePayload): void {
    const { type, data } = payload
    switch (type) {
      case 'receiveMessage':
        useMitt.emit(WsResponseMessageType.RECEIVE_MESSAGE, data)
        break
      case 'msgRecall':
        useMitt.emit(WsResponseMessageType.MSG_RECALL, data)
        break
      case 'msgMarkItem':
        useMitt.emit(WsResponseMessageType.MSG_MARK_ITEM, data)
        break
      case 'online':
        useMitt.emit(WsResponseMessageType.ONLINE, data)
        break
      case 'offline':
        useMitt.emit(WsResponseMessageType.OFFLINE, data)
        break
      case 'userStateChange':
        useMitt.emit(WsResponseMessageType.USER_STATE_CHANGE, data)
        break
      case 'newApply':
        useMitt.emit(WsResponseMessageType.REQUEST_NEW_FRIEND, data)
        break
      case 'requestApprovalFriend':
        useMitt.emit(WsResponseMessageType.REQUEST_APPROVAL_FRIEND, data)
        break
      case 'memberChange':
        useMitt.emit(WsResponseMessageType.WS_MEMBER_CHANGE, data)
        break
      case 'roomInfoChange':
        useMitt.emit(WsResponseMessageType.ROOM_INFO_CHANGE, data)
        break
      case 'myRoomInfoChange':
        useMitt.emit(WsResponseMessageType.MY_ROOM_INFO_CHANGE, data)
        break
      case 'roomGroupNoticeMsg':
        useMitt.emit(WsResponseMessageType.ROOM_GROUP_NOTICE_MSG, data)
        break
      case 'roomEditGroupNoticeMsg':
        useMitt.emit(WsResponseMessageType.ROOM_EDIT_GROUP_NOTICE_MSG, data)
        break
      case 'roomDissolution':
        useMitt.emit(WsResponseMessageType.ROOM_DISSOLUTION, data)
        break
      case 'VideoCallRequest':
        useMitt.emit(WsResponseMessageType.VideoCallRequest, data)
        break
      case 'CallAccepted':
        useMitt.emit(WsResponseMessageType.CallAccepted, data)
        break
      case 'CallRejected':
        useMitt.emit(WsResponseMessageType.CallRejected, data)
        break
      case 'RoomClosed':
        useMitt.emit(WsResponseMessageType.RoomClosed, data)
        break
      case 'WEBRTC_SIGNAL':
        useMitt.emit(WsResponseMessageType.WEBRTC_SIGNAL, data)
        break
      case 'tokenExpired':
        useMitt.emit(WsResponseMessageType.TOKEN_EXPIRED, data)
        break
      case 'invalidUser':
        useMitt.emit(WsResponseMessageType.INVALID_USER, data)
        break
      case 'feedSendMsg':
        useMitt.emit(WsResponseMessageType.FEED_SEND_MSG, data)
        break
      case 'feedNotify':
        useMitt.emit(WsResponseMessageType.FEED_NOTIFY, data)
        break
      case 'notifyEvent':
        useMitt.emit(WsResponseMessageType.NOTIFY_EVENT, data)
        break
      case 'groupSetAdmin':
        useMitt.emit(WsResponseMessageType.GROUP_SET_ADMIN_SUCCESS, data)
        break
      case 'deleteFriend': {
        const contactStore = useContactStore()
        contactStore.deleteContact(data)
        break
      }
      default:
        info(`[P2pClient] 未处理的消息类型: ${type}`)
    }
  }

  public async setupBusinessMessageListeners(): Promise<void> {
    const oldListenerCount = this.listenerController.size
    await this.listenerController.abort()
    this.listenerController = new ListenerController()
    info(`[P2pClient] 已清理 ${oldListenerCount} 个旧监听器，开始设置新的业务监听器`)

    this.listenerController.add(
      await listen('p2p-receive-message', (event: any) => {
        const payload = event.payload as P2pMessagePayload
        if (payload && payload.type) {
          this.routeMessage(payload)
        } else {
          info(`[P2pClient] 收到消息: ${JSON.stringify(payload)}`)
          useMitt.emit(WsResponseMessageType.RECEIVE_MESSAGE, payload)
        }
      })
    )

    this.listenerController.add(
      await listen('p2p-peer-discovered', (event: any) => {
        info(`[P2pClient] 发现新节点: ${JSON.stringify(event.payload)}`)
        useMitt.emit('p2p:peer-discovered', event.payload)
      })
    )

    this.listenerController.add(
      await listen('p2p-peer-expired', (event: any) => {
        info(`[P2pClient] 节点离线: ${JSON.stringify(event.payload)}`)
        useMitt.emit('p2p:peer-expired', event.payload)
      })
    )

    this.listenerController.add(
      await listen('p2p-user-status-change', (event: any) => {
        info(`[P2pClient] 用户状态改变: ${JSON.stringify(event.payload)}`)
        useMitt.emit(WsResponseMessageType.USER_STATE_CHANGE, event.payload)
      })
    )

    this.listenerController.add(
      await listen('p2p-notification', (event: any) => {
        const payload = event.payload as P2pMessagePayload
        if (payload && payload.type) {
          this.routeMessage(payload)
        } else {
          info(`[P2pClient] 收到通知: ${JSON.stringify(payload)}`)
          useMitt.emit(WsResponseMessageType.NOTIFY_EVENT, payload)
        }
      })
    )

    this.listenerController.add(
      await listen('p2p-friend-request', (event: any) => {
        info(`[P2pClient] 收到好友申请: ${JSON.stringify(event.payload)}`)
        useMitt.emit(WsResponseMessageType.REQUEST_NEW_FRIEND, event.payload)
      })
    )

    this.listenerController.add(
      await listen('p2p-friend-approval', (event: any) => {
        info(`[P2pClient] 好友申请已通过: ${JSON.stringify(event.payload)}`)
        useMitt.emit(WsResponseMessageType.REQUEST_APPROVAL_FRIEND, event.payload)
      })
    )

    this.listenerController.add(
      await listen('p2p-connection-state-changed', (event: any) => {
        info(`[P2pClient] 连接状态改变: ${JSON.stringify(event.payload)}`)
        useMitt.emit('p2p:connection-state-changed', event.payload)
      })
    )

    this.listenerController.add(
      await listen('p2p-message-failed', (event: any) => {
        error(`[P2pClient] 消息发送失败: ${JSON.stringify(event.payload)}`)
      })
    )

    info(`[P2pClient] 业务监听器设置完成，共 ${this.listenerController.size} 个监听器`)
  }
}

info('[P2pClient] 创建 P2pClient 实例')
const p2pClient = new P2pClient()

export default p2pClient
