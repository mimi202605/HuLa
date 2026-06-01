import { defineStore } from 'pinia'
import type { P2pDiscoveredPeer, P2pLocalIdentity, P2pConnectionState } from '@/services/wsType'

export enum LoginStatus {
  Init,
  Waiting,
  Success
}

export const useWsLoginStore = defineStore('wsLogin', () => {
  const loginQrCode = ref<string>()
  const loginStatus = ref(LoginStatus.Init)

  const peerId = ref<string>('')
  const discoveredPeers = ref<P2pDiscoveredPeer[]>([])
  const connectionState = ref<P2pConnectionState>('DISCONNECTED')
  const p2pIdentity = ref<P2pLocalIdentity | null>(null)

  function resetLoginState() {
    loginQrCode.value = undefined
    loginStatus.value = LoginStatus.Init
  }

  function updateConnectionState(state: P2pConnectionState) {
    connectionState.value = state
  }

  function addDiscoveredPeer(peer: P2pDiscoveredPeer) {
    const idx = discoveredPeers.value.findIndex((p) => p.peerId === peer.peerId)
    if (idx >= 0) {
      discoveredPeers.value[idx] = peer
    } else {
      discoveredPeers.value.push(peer)
    }
  }

  function removeDiscoveredPeer(peerId: string) {
    discoveredPeers.value = discoveredPeers.value.filter((p) => p.peerId !== peerId)
  }

  function setP2pIdentity(identity: P2pLocalIdentity | null) {
    p2pIdentity.value = identity
    if (identity) {
      peerId.value = identity.peerId
    }
  }

  function resetP2pState() {
    peerId.value = ''
    discoveredPeers.value = []
    connectionState.value = 'DISCONNECTED'
    p2pIdentity.value = null
  }

  return {
    loginQrCode,
    loginStatus,
    resetLoginState,
    peerId,
    discoveredPeers,
    connectionState,
    p2pIdentity,
    updateConnectionState,
    addDiscoveredPeer,
    removeDiscoveredPeer,
    setP2pIdentity,
    resetP2pState
  }
})
