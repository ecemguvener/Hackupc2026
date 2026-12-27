import crypto from 'node:crypto'
import Corestore from 'corestore'
import Hyperswarm from 'hyperswarm'
import { WebSocketServer } from 'ws'

const BROWSER_HOST = process.env.HOST || '127.0.0.1'
const BROWSER_PORT = Number(process.env.BROWSER_PORT || 8081)
const MAX_RELAY_PAYLOAD = 1024 * 1024

function isAllowedRelayRequest(req) {
  const allowedOrigins = (process.env.ALLOWED_ORIGINS || '')
    .split(',')
    .map((o) => o.trim())
    .filter(Boolean)
  const origin = req.headers.origin
  if (allowedOrigins.length > 0 && origin && !allowedOrigins.includes(origin)) {
    return false
  }
  const expectedToken = process.env.BRIDGE_AUTH_TOKEN || ''
  if (expectedToken) {
    const auth = req.headers.authorization || ''
    if (!auth.startsWith('Bearer ')) return false
    const a = Buffer.from(auth.slice(7).trim(), 'utf8')
    const b = Buffer.from(expectedToken, 'utf8')
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return false
  }
  return true
}

export async function createSwarmManager({ storagePath = './storage-core' } = {}) {
  const store = new Corestore(storagePath)
  const core = store.get({ name: 'incident-log' })
  await core.ready()

  // Native P2P peers (other Node processes / future bare worklets)
  const swarm = new Hyperswarm()
  swarm.join(core.discoveryKey, { server: true, client: true })
  swarm.on('connection', (socket) => {
    console.log('[swarm] Native peer connected')
    const stream = core.replicate(true, { live: true })
    socket.pipe(stream).pipe(socket)
    socket.on('error', () => {})
  })
  await swarm.flush()
  console.log('[swarm] Announced to DHT, key:', core.key.toString('hex'))

  // Browser replication relay — hypercore-protocol over WebSocket
  const wss = new WebSocketServer({ host: BROWSER_HOST, port: BROWSER_PORT, maxPayload: MAX_RELAY_PAYLOAD })
  wss.on('connection', (ws, req) => {
    if (!isAllowedRelayRequest(req)) {
      ws.close(1008, 'Unauthorized')
      return
    }
    console.log('[swarm] Browser client connected')
    ws.binaryType = 'arraybuffer'
    const stream = core.replicate(true, { live: true })

    ws.on('message', (data) => {
      stream.write(Buffer.isBuffer(data) ? data : Buffer.from(data))
    })
    ws.on('close', () => stream.destroy())
    ws.on('error', () => stream.destroy())

    stream.on('data', (chunk) => {
      if (ws.readyState === 1) ws.send(chunk)
    })
    stream.on('error', () => {})
  })
  console.log(`[swarm] Browser relay on :${BROWSER_PORT}`)

  async function appendEntry(event) {
    await core.append(JSON.stringify(event))
  }

  async function close() {
    await swarm.destroy()
    wss.close()
    await store.close()
  }

  return { core, appendEntry, close }
}
