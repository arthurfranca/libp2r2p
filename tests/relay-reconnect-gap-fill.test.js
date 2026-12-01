import assert from 'node:assert/strict'
import { test } from 'node:test'
import { RelayPool } from '../relay/index.js'

const A = 'wss://a.example'
const flush = async () => { for (let n = 0; n < 5; n++) await new Promise(resolve => setImmediate(resolve)) }
const disconnected = () => Object.assign(new Error('socket disconnected'), { category: 'transport' })

function makeEvent (id, createdAt) {
  return { id, kind: 3560, pubkey: 'a'.repeat(64), created_at: createdAt, tags: [], content: '' }
}

function createRelayFixture (t, { stored = [], relayMaxLimit = 200 } = {}) {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1_700_000_000_000 })
  const subscriptions = []
  const pool = new RelayPool({
    _isOnline: async () => true,
    _onOnline: () => () => {},
    _createRelay: url => ({
      ws: { readyState: 1 },
      async connect () {},
      async close () { this.ws.readyState = 3 },
      subscribe (filters, handlers) {
        const filter = filters[0]
        const sub = {
          url,
          filter,
          handlers,
          closed: false,
          close (error) {
            if (this.closed) return
            this.closed = true
            handlers.onclose?.(error)
          }
        }
        subscriptions.push(sub)
        if (filter.limit === 0) {
          queueMicrotask(() => { if (!sub.closed) handlers.oneose?.() })
        } else {
          // Simulate NIP-01 relay: filter by since/until, newest-first capped by min(filter.limit, relayMaxLimit).
          queueMicrotask(() => {
            if (sub.closed) return
            const matching = stored
              .filter(ev => (filter.since == null || ev.created_at >= filter.since) &&
                (filter.until == null || ev.created_at <= filter.until))
              .sort((a, b) => b.created_at - a.created_at || b.id.localeCompare(a.id))
            const cap = filter.limit != null ? Math.min(filter.limit, relayMaxLimit) : relayMaxLimit
            for (const ev of matching.slice(0, cap)) {
              if (sub.closed) return
              handlers.onevent?.(ev)
            }
            if (!sub.closed) handlers.oneose?.()
          })
        }
        return sub
      }
    })
  })
  const readers = []
  t.after(async () => {
    for (const reader of readers) { await reader.stream.return(); await reader.done }
    await pool.disconnectAll()
  })
  return {
    pool,
    subscriptions,
    live: () => subscriptions.findLast(sub => sub.filter.limit === 0),
    gaps: () => subscriptions.filter(sub => sub.filter.limit !== 0),
    read (method, filter, options = {}) {
      const stream = pool[method](filter, [A], {
        timeout: null,
        timeoutAfterFirstEose: null,
        timeoutForReconnectGap: null,
        ...options
      })
      const items = []
      const done = (async () => { for await (const item of stream) items.push(item) })()
      done.catch(() => {})
      const reader = { stream, items, done }
      readers.push(reader)
      return reader
    },
    async advance (ms) { await flush(); t.mock.timers.tick(ms); await flush() }
  }
}

for (const method of ['getLiveEventsGenerator', 'getEventsFeedGenerator']) {
  test(`${method} with limit:0 strips limit on reconnect gap fill and recovers missed events`, async t => {
    const stored = []
    const f = createRelayFixture(t, { stored })
    const startSec = Math.floor(Date.now() / 1000)
    const reader = f.read(method, { kinds: [3560], authors: ['a'.repeat(64)], since: startSec, limit: 0 })
    await flush()

    const initialLive = f.live()
    assert.equal(initialLive.filter.limit, 0)
    initialLive.handlers.onevent(makeEvent('live-before', startSec))
    await flush()

    // Disconnect and publish events while disconnected.
    initialLive.close(disconnected())
    await flush()
    const missedAt = Math.floor(Date.now() / 1000) + 10
    stored.push(makeEvent('missed-1', missedAt), makeEvent('missed-2', missedAt + 1))

    // Let reconnect + gap-fill run.
    await f.advance(15000)
    await flush()

    const gapSubs = f.gaps()
    assert.equal(gapSubs.length, 1)
    assert.equal(gapSubs[0].filter.limit, 100)
    assert.notEqual(gapSubs[0].filter.limit, 0)

    const receivedIds = reader.items.filter(item => item.type === 'event').map(item => item.event.id)
    assert.deepEqual(receivedIds, ['live-before', 'missed-1', 'missed-2'])
  })
}

test('reconnect gap fill bisects saturated ranges to recover >200 events despite relay max limit', async t => {
  const stored = []
  const f = createRelayFixture(t, { stored, relayMaxLimit: 200 })
  const startSec = Math.floor(Date.now() / 1000)
  const reader = f.read('getLiveEventsGenerator', { kinds: [3560], since: startSec, limit: 0 })
  await flush()

  const initialLive = f.live()
  initialLive.handlers.onevent(makeEvent('initial', startSec))
  await flush()

  initialLive.close(disconnected())
  await flush()

  // Add 230 events across 230 distinct seconds while disconnected.
  const expectedIds = []
  for (let i = 1; i <= 230; i++) {
    const id = `ev-${String(i).padStart(3, '0')}`
    stored.push(makeEvent(id, startSec + i))
    expectedIds.push(id)
  }

  // Allow reconnect (after 250s offline gap) and multi-page temporal bisection to settle.
  await f.advance(250_000)
  for (let i = 0; i < 6; i++) await flush()

  assert.ok(f.gaps().length > 1, 'expected saturated reconnect gap to bisect into multiple pages')
  for (const sub of f.gaps()) {
    assert.equal(sub.filter.limit, 100)
  }

  const receivedIds = reader.items.filter(item => item.type === 'event').map(item => item.event.id)
  assert.equal(receivedIds[0], 'initial')
  assert.deepEqual(receivedIds.slice(1), expectedIds)
})

test('reconnect gap fill expands single-second leaf limit up to 512 without looping', async t => {
  const stored = []
  const f = createRelayFixture(t, { stored, relayMaxLimit: 600 })
  const startSec = Math.floor(Date.now() / 1000)
  const reader = f.read('getLiveEventsGenerator', { kinds: [3560], since: startSec, limit: 0 })
  await flush()

  const initialLive = f.live()
  initialLive.handlers.onevent(makeEvent('initial', startSec))
  await flush()

  initialLive.close(disconnected())
  await flush()

  // 150 events in the exact same second (>100 page limit, <200 expanded limit).
  const burstSec = startSec + 5
  for (let i = 0; i < 150; i++) {
    stored.push(makeEvent(`burst-${String(i).padStart(3, '0')}`, burstSec))
  }

  await f.advance(10_000)
  for (let i = 0; i < 10; i++) await flush()

  const receivedIds = reader.items.filter(item => item.type === 'event').map(item => item.event.id)
  assert.equal(receivedIds.length, 151)
  assert.ok(f.gaps().some(sub => sub.filter.since === burstSec && sub.filter.until === burstSec && sub.filter.limit === 200))
})
