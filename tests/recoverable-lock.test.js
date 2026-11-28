import test from 'node:test'
import assert from 'node:assert/strict'
import { IDBFactory } from 'fake-indexeddb'
import { withRecoverableLock, readRecoverableLockLease } from '../helpers/recoverable-lock.js'
import { maintainPrivateMessengerStorage } from '../private-messenger/services/storage-maintenance.js'
import { PrivateMessenger } from '../private-messenger/index.js'

function createFakeStorage () {
  const values = new Map()
  return {
    getItem: key => values.has(key) ? values.get(key) : null,
    setItem: (key, value) => { values.set(key, String(value)) },
    removeItem: key => { values.delete(key) }
  }
}

function createFakeLocks () {
  const held = new Map()
  const waiters = new Map()

  function queueOf (name) {
    let list = waiters.get(name)
    if (!list) {
      list = []
      waiters.set(name, list)
    }
    return list
  }

  function grant (name, callback) {
    const token = Symbol(name)
    held.set(name, token)
    const release = () => {
      if (held.get(name) !== token) return
      held.delete(name)
      const list = queueOf(name)
      while (list.length) {
        const next = list.shift()
        if (next.aborted) continue
        next.grant()
        break
      }
    }
    return Promise.resolve().then(() => callback({ name })).finally(release)
  }

  return {
    held,
    request (name, optionsOrCallback, maybeCallback) {
      const hasOptions = typeof optionsOrCallback === 'object' && optionsOrCallback !== null
      const options = hasOptions ? optionsOrCallback : {}
      const callback = hasOptions ? maybeCallback : optionsOrCallback

      if (options.steal) {
        held.delete(name)
        return grant(name, callback)
      }
      if (!held.has(name)) {
        return grant(name, callback)
      }
      if (options.ifAvailable) {
        return Promise.resolve().then(() => callback(null))
      }
      return new Promise((resolve, reject) => {
        const signal = options.signal
        if (signal?.aborted) {
          reject(signal.reason || Object.assign(new Error('Aborted'), { name: 'AbortError' }))
          return
        }
        const entry = {
          aborted: false,
          grant () {
            signal?.removeEventListener('abort', onAbort)
            grant(name, callback).then(resolve, reject)
          }
        }
        const onAbort = () => {
          entry.aborted = true
          reject(signal.reason || Object.assign(new Error('Aborted'), { name: 'AbortError' }))
        }
        signal?.addEventListener('abort', onAbort, { once: true })
        queueOf(name).push(entry)
      })
    }
  }
}

test('withRecoverableLock steals after lease expires even when waiter arrived beforehand', async () => {
  const locks = createFakeLocks()
  const storage = createFakeStorage()
  let now = 1_000
  let holderContext
  let releaseFrozenHolder

  // Tab A acquires lock and freezes (its heartbeat timer never fires).
  const holder = withRecoverableLock({
    name: 'test-lock',
    storageKey: 'test:lock',
    locks,
    storage,
    now: () => now,
    setTimer: () => ({ id: 'frozen' }),
    clearTimer: () => {},
    leaseMs: 1_000,
    heartbeatMs: 300,
    replicaId: 'tab-a',
    work: async ctx => {
      holderContext = ctx
      await new Promise(resolve => { releaseFrozenHolder = resolve })
      return 'tab-a'
    }
  })

  await new Promise(resolve => setImmediate(resolve))
  assert.equal(readRecoverableLockLease('test:lock', storage)?.instanceId, 'tab-a')

  // Tab B arrives BEFORE leaseUntil (t = 1200 < 2000).
  now = 1_200
  const timers = []
  const waiter = withRecoverableLock({
    name: 'test-lock',
    storageKey: 'test:lock',
    locks,
    storage,
    now: () => now,
    setTimer: (fn, ms) => {
      const entry = { fn, ms, cleared: false }
      timers.push(entry)
      return entry
    },
    clearTimer: entry => { if (entry) entry.cleared = true },
    leaseMs: 1_000,
    heartbeatMs: 300,
    replicaId: 'tab-b',
    work: async ctx => {
      ctx.assertLeader()
      return 'tab-b'
    }
  })

  await new Promise(resolve => setImmediate(resolve))
  assert.equal(timers.length, 1)
  assert.equal(timers[0].ms, 800)

  // Lease expires and waiter timer fires -> Tab B steals and succeeds.
  now = 2_000
  timers[0].fn()
  assert.equal(await waiter, 'tab-b')

  // When frozen Tab A thaws later, its assertLeader fails cleanly.
  assert.throws(() => holderContext.assertLeader(), { code: 'LOCK_AUTHORITY_LOST' })
  releaseFrozenHolder()
  await holder
})

test('withRecoverableLock does not steal while an active holder renews its heartbeat', async () => {
  const locks = createFakeLocks()
  const storage = createFakeStorage()
  let now = 5_000
  const holderTimers = []
  const waiterTimers = []
  let releaseHolder

  const holder = withRecoverableLock({
    name: 'live-lock',
    storageKey: 'live:lock',
    locks,
    storage,
    now: () => now,
    setTimer: (fn, ms) => {
      const entry = { fn, ms, cleared: false }
      holderTimers.push(entry)
      return entry
    },
    clearTimer: entry => { if (entry) entry.cleared = true },
    leaseMs: 1_000,
    heartbeatMs: 300,
    replicaId: 'tab-a',
    work: async ctx => {
      await new Promise(resolve => { releaseHolder = resolve })
      ctx.assertLeader()
      return 'tab-a'
    }
  })

  await new Promise(resolve => setImmediate(resolve))
  let waiterStarted = false
  const waiter = withRecoverableLock({
    name: 'live-lock',
    storageKey: 'live:lock',
    locks,
    storage,
    now: () => now,
    setTimer: (fn, ms) => {
      const entry = { fn, ms, cleared: false }
      waiterTimers.push(entry)
      return entry
    },
    clearTimer: entry => { if (entry) entry.cleared = true },
    leaseMs: 1_000,
    heartbeatMs: 300,
    replicaId: 'tab-b',
    work: async () => {
      waiterStarted = true
      return 'tab-b'
    }
  })

  await new Promise(resolve => setImmediate(resolve))
  // Tab A renews before expiry.
  now = 5_400
  holderTimers[0].fn()
  // Even if Tab B's first wait expires at 6_000, leaseUntil is now 6_400 -> no steal.
  now = 6_000
  waiterTimers[0].fn()
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(waiterStarted, false)
  assert.equal(readRecoverableLockLease('live:lock', storage)?.instanceId, 'tab-a')

  releaseHolder()
  assert.equal(await holder, 'tab-a')
  assert.equal(await waiter, 'tab-b')
  assert.equal(waiterStarted, true)
})

test('withRecoverableLock skips active lock in ifAvailableOnly mode but steals expired lock', async () => {
  const locks = createFakeLocks()
  const storage = createFakeStorage()
  let now = 10_000
  let releaseHolder

  const holder = withRecoverableLock({
    name: 'maint-lock',
    storageKey: 'maint:lock',
    locks,
    storage,
    now: () => now,
    setTimer: () => ({}),
    clearTimer: () => {},
    leaseMs: 1_000,
    heartbeatMs: 300,
    replicaId: 'tab-a',
    work: async () => {
      await new Promise(resolve => { releaseHolder = resolve })
    }
  })
  await new Promise(resolve => setImmediate(resolve))

  const skipped = await withRecoverableLock({
    name: 'maint-lock',
    storageKey: 'maint:lock',
    locks,
    storage,
    now: () => now,
    leaseMs: 1_000,
    replicaId: 'tab-b',
    ifAvailableOnly: true,
    skippedValue: 'SKIPPED',
    work: async () => 'RAN'
  })
  assert.equal(skipped, 'SKIPPED')

  now = 11_001
  const stolen = await withRecoverableLock({
    name: 'maint-lock',
    storageKey: 'maint:lock',
    locks,
    storage,
    now: () => now,
    leaseMs: 1_000,
    replicaId: 'tab-b',
    ifAvailableOnly: true,
    skippedValue: 'SKIPPED',
    work: async () => 'STOLEN'
  })
  assert.equal(stolen, 'STOLEN')
  releaseHolder()
  await holder
})

test('maintainPrivateMessengerStorage bounds onblocked deleteDatabase and schedules retry', async () => {
  const originalNow = Date.now
  const inner = new IDBFactory()
  const userPubkey = 'blocked-timeout-user'
  let now = 50_000
  Date.now = () => now

  const blockedDbName = `libp2r2p:private-messenger:${userPubkey}:state:idb`
  const indexedDB = {
    open: (name, version) => version === undefined ? inner.open(name) : inner.open(name, version),
    deleteDatabase (name) {
      if (name === blockedDbName) {
        const req = {}
        queueMicrotask(() => req.onblocked?.())
        return req
      }
      return inner.deleteDatabase(name)
    }
  }

  try {
    const messenger = await new PrivateMessenger({
      _privateMessage: { watch: async () => () => {}, unwatch: () => {} },
      _indexedDB: indexedDB
    }).init({
      userSigner: { getPublicKey: () => userPubkey, withSharedKey: () => ({}) },
      channels: [{ signer: { getPublicKey: () => `${userPubkey}-ch`, withSharedKey: () => ({}) }, relays: ['wss://relay.example'] }]
    })
    await messenger.close()

    now += 61 * 24 * 60 * 60 * 1000
    const processed = await maintainPrivateMessengerStorage({
      indexedDB,
      now,
      blockedTimeoutMs: 30
    })
    assert.equal(processed, 1)
  } finally {
    Date.now = originalNow
  }
})
