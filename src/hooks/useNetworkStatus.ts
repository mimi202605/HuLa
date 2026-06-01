/**
 * 网络状态监测钩子
 */
import { createSharedComposable, tryOnScopeDispose } from '@vueuse/core'
import { listen, type UnlistenFn } from '@tauri-apps/api/event'
import p2pClient from '@/services/p2pClient'

enum ConnectionState {
  DISCONNECTED = 'DISCONNECTED',
  CONNECTING = 'CONNECTING',
  CONNECTED = 'CONNECTED',
  RECONNECTING = 'RECONNECTING',
  ERROR = 'ERROR'
}

const useSharedNetworkStatus = createSharedComposable(() => {
  const browserOnline = ref(typeof navigator !== 'undefined' ? navigator.onLine : true)
  const wsState = ref<ConnectionState | null>(null)
  const wsStatus = computed<'unknown' | 'connected' | 'connecting' | 'disconnected' | 'error'>(() => {
    switch (wsState.value) {
      case ConnectionState.CONNECTED:
        return 'connected'
      case ConnectionState.CONNECTING:
      case ConnectionState.RECONNECTING:
        return 'connecting'
      case ConnectionState.DISCONNECTED:
        return 'disconnected'
      case ConnectionState.ERROR:
        return 'error'
      default:
        return 'unknown'
    }
  })
  const wsOnline = computed<boolean | null>(() => {
    if (wsState.value === null) return null
    return wsState.value === ConnectionState.CONNECTED
  })
  const isWsConnecting = computed(() => wsStatus.value === 'connecting')
  const isOnline = computed(() => {
    if (!browserOnline.value) return false
    if (wsOnline.value === null) return true
    return wsOnline.value
  })
  const isListening = ref(false)
  let wsUnlisten: UnlistenFn | null = null

  const handleOnline = () => {
    browserOnline.value = true
  }

  const handleOffline = () => {
    browserOnline.value = false
  }

  const isTauriContext = () => {
    if (typeof window === 'undefined') return false
    return Boolean((window as Window & { __TAURI_INTERNALS__?: unknown }).__TAURI_INTERNALS__)
  }

  const resolveWsState = (state: unknown): ConnectionState | null => {
    if (!state) return null
    const normalized = String(state).toUpperCase()
    switch (normalized) {
      case ConnectionState.CONNECTED:
        return ConnectionState.CONNECTED
      case ConnectionState.CONNECTING:
        return ConnectionState.CONNECTING
      case ConnectionState.RECONNECTING:
        return ConnectionState.RECONNECTING
      case ConnectionState.DISCONNECTED:
        return ConnectionState.DISCONNECTED
      case ConnectionState.ERROR:
        return ConnectionState.ERROR
      default:
        return null
    }
  }

  const updateWsState = (state: unknown) => {
    const resolved = resolveWsState(state)
    if (!resolved) return
    wsState.value = resolved
  }

  const initWsListener = async () => {
    if (!isTauriContext() || wsUnlisten) return
    try {
      wsUnlisten = await listen('p2p-connection-state-changed', (event) => {
        const payload = event.payload as { state?: string }
        if (!payload) return
        updateWsState(payload.state)
      })
    } catch (error) {
      console.warn('[Network] p2p-connection-state-changed 监听失败:', error)
    }
  }

  const initWsState = async () => {
    if (!isTauriContext()) return
    try {
      const state = await p2pClient.getState()
      updateWsState(state)
    } catch (error) {
      console.warn('[Network] P2P 状态获取失败:', error)
    }
  }

  const initNetworkListener = () => {
    if (isListening.value || typeof window === 'undefined') return
    window.addEventListener('online', handleOnline)
    window.addEventListener('offline', handleOffline)
    isListening.value = true
    void initWsListener()
    void initWsState()
  }

  const cleanupNetworkListener = () => {
    if (!isListening.value || typeof window === 'undefined') return
    window.removeEventListener('online', handleOnline)
    window.removeEventListener('offline', handleOffline)
    isListening.value = false
    if (wsUnlisten) {
      wsUnlisten()
      wsUnlisten = null
    }
  }

  initNetworkListener()

  tryOnScopeDispose(() => {
    cleanupNetworkListener()
  })

  return {
    isOnline,
    browserOnline,
    wsOnline,
    wsStatus,
    wsState,
    isWsConnecting,
    initNetworkListener,
    cleanupNetworkListener
  }
})

export const useNetworkStatus = () => useSharedNetworkStatus()
