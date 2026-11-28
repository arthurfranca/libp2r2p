import test from 'node:test'
import assert from 'node:assert/strict'
import { IDBFactory } from 'fake-indexeddb'
import { generateKeypair } from '../key/index.js'
import NsecSigner from './helpers/test-signer.js'
import * as privateChannel from '../private-channel/index.js'
import { isRouterSeedable, makeRouterEvent } from '../private-channel/helpers/event.js'
import * as privateMessage from '../private-message/index.js'
import {
  PrivateMessenger,
  SEEDER_PRESENCE_CODE,
  MISSING_MESSAGES_ASK_CODE,
  MISSING_MESSAGES_REPLY_CODE,
  createMissingMessageReplyPacker
} from '../private-messenger/index.js'
import { FILE_CHUNKS_REQUEST_CODE, FILE_CHUNKS_REPLY_CODE } from '../private-messenger/file/index.js'

function makeSigner () {
  const { seckey, pubkey } = generateKeypair()
  return new NsecSigner(seckey, pubkey)
}

function createMemoryStorage () {
  const store = new Map()
  return {
    get length () { return store.size },
    key: index => [...store.keys()][index] ?? null,
    getItem: key => store.has(key) ? store.get(key) : null,
    setItem: (key, value) => { store.set(key, String(value)) },
    removeItem: key => { store.delete(key) }
  }
}

test('isRouterSeedable interprets absence, bare ns, explicit 1/0 and rejects invalid seedable option', () => {
  const pubkey = 'a'.repeat(64)
  const senderPubkey = 'b'.repeat(64)

  const seedableDefault = makeRouterEvent({ pubkey, senderPubkey, chunkIndex: 0, chunkTotal: 1, content: '' })
  assert.equal(isRouterSeedable(seedableDefault), true)
  assert.equal(seedableDefault.tags.some(tag => tag[0] === 'ns'), false)

  const notSeedable = makeRouterEvent({ pubkey, senderPubkey, chunkIndex: 0, chunkTotal: 1, seedable: false, content: '' })
  assert.equal(isRouterSeedable(notSeedable), false)
  assert.deepEqual(notSeedable.tags.find(tag => tag[0] === 'ns'), ['ns'])

  assert.equal(isRouterSeedable({ tags: [['ns', '1']] }), false)
  assert.equal(isRouterSeedable({ tags: [['ns', '0']] }), true)
  assert.equal(isRouterSeedable({ tags: [['ns', '0'], ['ns']] }), false)
  assert.equal(isRouterSeedable(null), true)

  assert.throws(
    () => makeRouterEvent({ pubkey, senderPubkey, chunkIndex: 0, chunkTotal: 1, seedable: 'no', content: '' }),
    err => err.name === 'ValidationError' && err.code === 'INVALID_SEEDABLE'
  )
})

test('private-channel seedable:false tags router ns, skips sender onPreparedSeed and skips seeder/watchtower onSeedEvent', async () => {
  const alice = makeSigner()
  const bob = makeSigner()
  const channel = makeSigner()
  const channelPubkey = await channel.getPublicKey()
  const bobPubkey = await bob.getPublicKey()

  const preparedSeeds = []
  const outers = await privateChannel.wrapEvent({
    senderSigner: alice,
    privateChannelSigner: channel,
    receivers: [bobPubkey],
    seedable: false,
    temporaryStorageArea: createMemoryStorage(),
    _getIykcProofs: async () => new Map(),
    onPreparedSeed: seed => preparedSeeds.push(seed),
    event: { kind: privateMessage.TELL_KIND, created_at: 1000, tags: [['h', 'ephemeral_code']], content: '{"ok":true}' }
  })
  assert.equal(preparedSeeds.length, 0)
  assert.equal(outers.length, 1)

  const getEvents = async () => ({
    result: outers.map(event => ({ event, relay: 'wss://relay.example' })),
    errors: [],
    relays: [{ relay: 'wss://relay.example', status: 'eose' }]
  })

  // Seeder receives event but must not call onSeedEvent.
  const seederEvents = []
  const seederSeeds = []
  await privateChannel.fetch({
    receiverSigner: bob,
    receiverPubkey: bobPubkey,
    privateChannelSigner: channel,
    privateChannelPubkey: channelPubkey,
    relays: ['wss://relay.example'],
    mode: 'seeder',
    receivedChunkIndexedDB: new IDBFactory(),
    onEvent: (event, _outer, meta) => seederEvents.push({ event, router: meta.router }),
    onSeedEvent: seed => seederSeeds.push(seed),
    onError: err => { throw err },
    _getEvents: getEvents
  })
  assert.equal(seederEvents.length, 1)
  assert.equal(isRouterSeedable(seederEvents[0].router), false)
  assert.equal(seederSeeds.length, 0)

  // Watchtower (no receiverSigner) must also skip onSeedEvent.
  const watchtowerSeeds = []
  await privateChannel.fetch({
    privateChannelSigner: channel,
    privateChannelPubkey: channelPubkey,
    relays: ['wss://relay.example'],
    mode: 'watchtower',
    receivedChunkIndexedDB: new IDBFactory(),
    onSeedEvent: seed => watchtowerSeeds.push(seed),
    _getEvents: getEvents
  })
  assert.equal(watchtowerSeeds.length, 0)
})

test('private-messenger skips seeding for ephemeral protocol codes, legacy peers without ns tag, and resolveInboundSeedable', async () => {
  const user = makeSigner()
  const peer = makeSigner()
  const channel = makeSigner()
  const userPubkey = await user.getPublicKey()
  const peerPubkey = await peer.getPublicKey()
  const channelPubkey = await channel.getPublicKey()

  const publishedCalls = []
  const storedSeeds = []
  const errors = []

  const messenger = await new PrivateMessenger({
    _indexedDB: new IDBFactory(),
    useContentKeys: false,
    _privateChannel: {
      ...privateChannel,
      fetch: async () => [],
      fetchHistory: async () => ({ events: [], complete: true })
    },
    _privateMessage: {
      watch: async () => () => {},
      unwatch: () => {},
      yell: async options => { publishedCalls.push({ op: 'yell', options }); return { yell: { id: 'y1', kind: privateMessage.TELL_KIND }, delivery: { reports: [{ success: true }] } } },
      ask: async options => { publishedCalls.push({ op: 'ask', options }); return { question: { id: 'a1', kind: privateMessage.ASK_KIND, pubkey: userPubkey, created_at: 1000, tags: [], content: '' }, delivery: { reports: [{ success: true }] } } },
      reply: async options => { publishedCalls.push({ op: 'reply', options }); return { reply: { id: 'r1', kind: privateMessage.REPLY_KIND }, delivery: { reports: [{ success: true }] } } }
    },
    seedStorage: {
      put: async row => storedSeeds.push(row),
      putMany: async rows => storedSeeds.push(...rows),
      has: async () => false,
      hasMany: async rows => rows.map(() => false),
      iterate: async function * () {},
      prune: async () => {},
      close: async () => {}
    },
    resolveInboundSeedable: ({ code }) => {
      if (code === 'custom_ephemeral_code') return false
      if (code === 'broken_resolver_code') throw new Error('RESOLVER_BOOM')
      return true
    },
    onError: err => errors.push(err)
  }).init({
    userSigner: user,
    channels: [{ signer: channel, relays: ['wss://relay.example'], mode: 'seeder', seeders: [peerPubkey] }]
  })

  try {
    // Outgoing seederPresence, missingMessages_ask, missingMessages_reply all disable seedable & onPreparedSeed.
    await messenger.publishSeederPresence(channelPubkey)
    await messenger.askSeedersForMissingRange(channelPubkey, 100, 200)
    const packer = createMissingMessageReplyPacker({
      messenger,
      channelPubkey,
      question: { id: 'q1', pubkey: peerPubkey },
      sendEmptyReply: true
    })
    await packer.finalize()
    await messenger.yell({ channelPubkey, receiverPubkeys: [peerPubkey], code: 'app_control', seedable: false, payload: {} })

    assert.ok(publishedCalls.length >= 4)
    for (const call of publishedCalls) {
      assert.equal(call.options.seedable, false, `expected seedable:false for ${call.options.code}`)
      assert.equal(call.options.onPreparedSeed, undefined, `expected no onPreparedSeed for ${call.options.code}`)
    }

    // Receiver-side defensive inference for legacy routers WITHOUT ['ns'] tag.
    const makeSeed = code => ({
      recordType: 'routerRow_v1',
      channelPubkey,
      router: { kind: 26300, pubkey: '1'.repeat(64), created_at: 1000, tags: [['f', peerPubkey], ['c', '0', '1']] },
      jsonl: `["payload"]\n${JSON.stringify([userPubkey, 'cipher'])}\n`,
      event: { kind: privateMessage.TELL_KIND, pubkey: peerPubkey, created_at: 1000, tags: [['h', code]], content: '{}' }
    })

    for (const code of [
      SEEDER_PRESENCE_CODE,
      MISSING_MESSAGES_ASK_CODE,
      MISSING_MESSAGES_REPLY_CODE,
      FILE_CHUNKS_REQUEST_CODE,
      FILE_CHUNKS_REPLY_CODE,
      'custom_ephemeral_code'
    ]) {
      await messenger.enqueueSeed(channelPubkey, makeSeed(code))
    }
    assert.equal(storedSeeds.length, 0)

    // Normal message and fail-open resolver error still store seeds.
    await messenger.enqueueSeed(channelPubkey, makeSeed('normal_sync_push'))
    await messenger.enqueueSeed(channelPubkey, makeSeed('broken_resolver_code'))
    assert.equal(storedSeeds.length, 2)
    assert.equal(errors.length, 1)
    assert.match(errors[0].message, /RESOLVER_BOOM/)
  } finally {
    await messenger.close()
  }
})

test('nextMessage({ priorities }) supports concurrent independent priority lanes', async () => {
  const user = makeSigner()
  const channel = makeSigner()
  const userPubkey = await user.getPublicKey()
  const channelPubkey = await channel.getPublicKey()

  const messenger = await new PrivateMessenger({
    _indexedDB: new IDBFactory(),
    _privateChannel: {
      ...privateChannel,
      fetch: async () => [],
      fetchHistory: async () => ({ events: [], complete: true })
    },
    _privateMessage: { watch: async () => () => {}, unwatch: () => {} },
    resolveInboundPriority: message => message?.payload?.code === 'bg_ask' ? 'lower' : null
  }).init({
    userSigner: user,
    channels: [{ signer: channel, relays: ['wss://relay.example'] }]
  })

  try {
    assert.throws(() => messenger.nextMessage({ priorities: [] }), { code: 'INVALID_DELIVERY_PRIORITIES' })
    assert.throws(() => messenger.nextMessage({ priorities: ['urgent'] }), { code: 'INVALID_DELIVERY_PRIORITIES' })

    const mkRumor = (id, code) => ({
      event: { id, kind: privateMessage.TELL_KIND, pubkey: userPubkey, created_at: 1000, tags: [['h', code]], content: '{}' },
      outer: { id: `outer-${id}`, created_at: 1000 },
      payload: { code, payload: {} },
      senderPubkey: userPubkey,
      provenance: 'direct'
    })

    await messenger.enqueueRumor('ask', channelPubkey, mkRumor('ask-1', 'bg_ask'))

    // Fast lane sees nothing while only a lower-priority item is queued.
    assert.equal(await messenger.nextMessage({ priorities: ['normal'] }), null)

    // Background lane reserves the lower-priority item and holds it open.
    const bgDelivery = await messenger.nextMessage({ priorities: ['lower', 'lowest'] })
    assert.equal(bgDelivery?.message?.event?.id, 'ask-1')

    // A normal-priority push arrives while bg_ask is still held.
    await messenger.enqueueRumor('yell', channelPubkey, mkRumor('push-1', 'fast_push'))

    // Fast lane immediately reserves and ACKs push-1 without waiting for bgDelivery!
    const fastDelivery = await messenger.nextMessage({ priorities: ['normal'] })
    assert.equal(fastDelivery?.message?.event?.id, 'push-1')
    assert.equal(await fastDelivery.ack(), true)

    assert.equal(await bgDelivery.ack(), true)
  } finally {
    await messenger.close()
  }
})
