import crypto from 'node:crypto'
import { WebSocketServer } from 'ws'

const PHONE_HOST = process.env.HOST || '127.0.0.1'
const PHONE_PORT = Number(process.env.PHONE_PORT || 8080)
const MAX_PAYLOAD = 64 * 1024

function tokenMatches(supplied, expected) {
  const a = Buffer.from(String(supplied || ''), 'utf8')
  const b = Buffer.from(String(expected || ''), 'utf8')
  return a.length === b.length && crypto.timingSafeEqual(a, b)
}

function isAllowedRequest(req) {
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
    if (!auth.startsWith('Bearer ') || !tokenMatches(auth.slice(7).trim(), expectedToken)) {
      return false
    }
  }
  return true
}

export function startRPCBridge({ onEvent } = {}) {
  const wss = new WebSocketServer({ host: PHONE_HOST, port: PHONE_PORT, maxPayload: MAX_PAYLOAD })
  console.log(`[bridge] Phone bridge on ${PHONE_HOST}:${PHONE_PORT}`)

  wss.on('connection', (socket, req) => {
    if (!isAllowedRequest(req)) {
      socket.close(1008, 'Unauthorized')
      return
    }
    const tag = req.headers['x-client'] || 'unknown'
    console.log(`[bridge] Connected: ${tag}`)

    socket.on('message', async (data) => {
      let event
      try { event = JSON.parse(data.toString()) } catch { return }
      if (!event || typeof event !== 'object' || Array.isArray(event) || typeof event.event_type !== 'string') {
        return
      }

      console.log('[bridge]', event.event_type, event)
      if (onEvent) await onEvent(event)

      // Broadcast to all other connected clients (receiver dashboards)
      for (const client of wss.clients) {
        if (client !== socket && client.readyState === 1) {
          client.send(data.toString())
        }
      }
    })

    socket.on('close', () => console.log('[bridge] Disconnected'))
    socket.on('error', () => {})
  })

  return wss
}
