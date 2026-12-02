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
  ROUTER_SEED_RECORD_TYPE,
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

test('private-channel publish ignores recoveryRelays when seedable is false', async () => {
  const alice = makeSigner()
  const bob = makeSigner()
  const channel = makeSigner()
  const bobPubkey = await bob.getPublicKey()

  const publishedTo = []
  const fakePublish = async (_event, relays) => {
    publishedTo.push([...relays])
    return { success: true, reports: relays.map(relay => ({ relay, success: true })) }
  }

  await privateChannel.publish({
    senderSigner: alice,
    privateChannelSigner: channel,
    receivers: [bobPubkey],
    seedable: false,
    relays: ['wss://primary.example'],
    recoveryRelays: ['wss://mirror.example'],
    temporaryStorageArea: createMemoryStorage(),
    _getIykcProofs: async () => new Map(),
    _publish: fakePublish,
    event: { kind: privateMessage.TELL_KIND, created_at: 1000, tags: [['h', 'ephemeral_code']], content: '{}' }
  })
  assert.deepEqual(publishedTo, [['wss://primary.example']])

  publishedTo.length = 0
  await privateChannel.publish({
    senderSigner: alice,
    privateChannelSigner: channel,
    receivers: [bobPubkey],
    seedable: true,
    relays: ['wss://primary.example'],
    recoveryRelays: ['wss://mirror.example'],
    temporaryStorageArea: createMemoryStorage(),
    _getIykcProofs: async () => new Map(),
    _publish: fakePublish,
    event: { kind: privateMessage.TELL_KIND, created_at: 1001, tags: [['h', 'normal_code']], content: '{}' }
  })
  assert.deepEqual(publishedTo, [['wss://primary.example', 'wss://mirror.example']])
})

test('private-messenger skips recoveryMirrorRelays on explicit-relay channels and on seedable:false sends', async () => {
  const user = makeSigner()
  const peer = makeSigner()
  const seeder = makeSigner()
  const explicitChannel = makeSigner()
  const nip65Channel = makeSigner()
  const userPubkey = await user.getPublicKey()
  const peerPubkey = await peer.getPublicKey()
  const seederPubkey = await seeder.getPublicKey()
  const explicitPubkey = await explicitChannel.getPublicKey()
  const nip65Pubkey = await nip65Channel.getPublicKey()

  const relayLookups = []
  const publishedCalls = []
  const makeReport = () => ({ delivery: { reports: [{ success: true }] } })

  const messenger = await new PrivateMessenger({
    _indexedDB: new IDBFactory(),
    useContentKeys: false,
    fallbackRelays: [],
    _getRelaysByPubkey: async pubkeys => {
      relayLookups.push([...pubkeys])
      return {
        [userPubkey]: { read: ['wss://user.example'], write: ['wss://user.example'] },
        [peerPubkey]: { read: ['wss://peer.example'], write: ['wss://peer.example'] },
        [seederPubkey]: { read: ['wss://seeder-mirror.example'], write: ['wss://seeder-mirror.example'] }
      }
    },
    _privateChannel: {
      ...privateChannel,
      fetch: async () => [],
      fetchHistory: async () => ({ events: [], complete: true })
    },
    _privateMessage: {
      watch: async () => () => {},
      unwatch: () => {},
      yell: async options => { publishedCalls.push({ op: 'yell', options }); return { yell: { id: 'y1', kind: privateMessage.TELL_KIND }, ...makeReport() } },
      ask: async options => { publishedCalls.push({ op: 'ask', options }); return { question: { id: 'a1', kind: privateMessage.ASK_KIND, pubkey: userPubkey, created_at: 1000, tags: [], content: '' }, ...makeReport() } },
      broadcastRumor: async options => { publishedCalls.push({ op: 'broadcastRumor', options }); return { rumor: { id: 'b1', kind: 1 }, ...makeReport() } }
    }
  }).init({
    userSigner: user,
    channels: [
      { signer: explicitChannel, relays: ['wss://channel-only.example'], mode: 'seeder', seeders: [seederPubkey] },
      { signer: nip65Channel, mode: 'seeder', seeders: [seederPubkey] }
    ]
  })

  try {
    relayLookups.length = 0
    publishedCalls.length = 0

    // Explicit-relay channel never mirrors to seeder NIP-65 relays even when seedable:true.
    await messenger.broadcastRumor({
      channelPubkey: explicitPubkey,
      receiverPubkeys: [peerPubkey],
      rumor: { kind: 1, content: 'explicit-seedable', tags: [] }
    })
    const explicitBroadcasts = publishedCalls.filter(call => call.op === 'broadcastRumor')
    assert.equal(explicitBroadcasts.length, 1)
    assert.deepEqual(explicitBroadcasts[0].options.relays, ['wss://channel-only.example'])
    assert.deepEqual(explicitBroadcasts[0].options.recoveryRelays, [])
    // Any background seederPresence on explicit-relay channel must also have no recoveryRelays.
    for (const call of publishedCalls) {
      assert.deepEqual(call.options.recoveryRelays, [], `unexpected recoveryRelays for ${call.op}`)
    }

    // NIP-65 channel skips recoveryMirrorRelays when seedable:false (including seederPresence).
    relayLookups.length = 0
    publishedCalls.length = 0
    await messenger.ask({
      channelPubkey: nip65Pubkey,
      receiverPubkey: peerPubkey,
      code: 'ephemeral_ask',
      seedable: false,
      payload: {}
    })
    await messenger.yell({
      channelPubkey: nip65Pubkey,
      receiverPubkeys: [peerPubkey],
      code: 'ephemeral_yell',
      seedable: false,
      payload: {}
    })
    await messenger.publishSeederPresence(nip65Pubkey)

    const ephemeralCalls = publishedCalls.filter(call =>
      ['ephemeral_ask', 'ephemeral_yell', SEEDER_PRESENCE_CODE].includes(call.options.code)
    )
    assert.ok(ephemeralCalls.length >= 3)
    for (const call of ephemeralCalls) {
      assert.deepEqual(call.options.recoveryRelays, [], `expected no recoveryRelays for ${call.options.code}`)
    }
    // Neither ephemeral_ask nor ephemeral_yell triggered a seeder lookup before publishSeederPresence.
    assert.equal(
      relayLookups.some(list => list.length === 1 && list[0] === seederPubkey),
      false
    )

    // NIP-65 channel still mirrors seedable:true sends to seeder NIP-65 read relays.
    publishedCalls.length = 0
    await messenger.broadcastRumor({
      channelPubkey: nip65Pubkey,
      receiverPubkeys: [peerPubkey],
      rumor: { kind: 1, content: 'nip65-seedable', tags: [] }
    })
    const nip65Broadcasts = publishedCalls.filter(call => call.op === 'broadcastRumor')
    assert.equal(nip65Broadcasts.length, 1)
    assert.deepEqual(nip65Broadcasts[0].options.recoveryRelays, ['wss://seeder-mirror.example'])
  } finally {
    await messenger.close()
  }
})

test('unified inbound dispatch filters internal protocol controls across recovery, seed replies, deferred decryption and direct enqueue', async () => {
  const user = makeSigner()
  const peer = makeSigner()
  const channel = makeSigner()
  const userPubkey = await user.getPublicKey()
  const peerPubkey = await peer.getPublicKey()
  const channelPubkey = await channel.getPublicKey()

  let unwrapIndex = 0
  const seedReplayEvents = [
    {
      id: 'seed-presence',
      kind: privateMessage.TELL_KIND,
      pubkey: peerPubkey,
      created_at: 1001,
      tags: [['h', SEEDER_PRESENCE_CODE]],
      content: JSON.stringify({ code: SEEDER_PRESENCE_CODE, payload: { mode: 'seeder' } })
    },
    {
      id: 'seed-ask',
      kind: privateMessage.ASK_KIND,
      pubkey: peerPubkey,
      created_at: 1002,
      tags: [['h', MISSING_MESSAGES_ASK_CODE]],
      content: JSON.stringify({ code: MISSING_MESSAGES_ASK_CODE, payload: { since: 100, until: 200 } })
    },
    {
      id: 'seed-nested-reply',
      kind: privateMessage.REPLY_KIND,
      pubkey: peerPubkey,
      created_at: 1003,
      tags: [['h', MISSING_MESSAGES_REPLY_CODE]],
      content: JSON.stringify({ code: MISSING_MESSAGES_REPLY_CODE, payload: { index: 0, isLast: true, jsonl: '' } })
    },
    {
      id: 'seed-real-yell',
      kind: privateMessage.TELL_KIND,
      pubkey: peerPubkey,
      created_at: 1004,
      tags: [['h', 'app_sync_push']],
      content: JSON.stringify({ code: 'app_sync_push', payload: { ok: true } })
    }
  ]

  let recoveryEventsToEmit = []

  const messenger = await new PrivateMessenger({
    _indexedDB: new IDBFactory(),
    useContentKeys: false,
    _privateChannel: {
      ...privateChannel,
      fetch: async () => [],
      fetchHistory: async options => {
        for (const item of recoveryEventsToEmit) {
          await options.onEvent(item.event, item.outer, item.meta)
        }
        return { events: [], complete: true }
      },
      unwrapEvent: async () => {
        const next = seedReplayEvents[unwrapIndex++]
        return next || null
      }
    },
    _privateMessage: {
      watch: async () => () => {},
      unwatch: () => {}
    }
  }).init({
    userSigner: user,
    channels: [{ signer: channel, relays: ['wss://relay.example'], mode: 'client', seeders: [peerPubkey] }]
  })

  try {
    // 1. Offline recovery path: seederPresence_8mj8 updates seeder presence without enqueuing;
    //    missingMessages_ask_8mj8 & missingMessages_reply_8mj8 do not leak into the inbox;
    //    real app yell IS enqueued.
    recoveryEventsToEmit = [
      {
        event: {
          id: 'rec-presence',
          kind: privateMessage.TELL_KIND,
          pubkey: peerPubkey,
          created_at: 2001,
          tags: [['h', SEEDER_PRESENCE_CODE]],
          content: JSON.stringify({ code: SEEDER_PRESENCE_CODE, payload: { mode: 'seeder' } })
        },
        outer: { id: 'outer-rec-presence', created_at: 2001 },
        meta: { senderPubkey: peerPubkey }
      },
      {
        event: {
          id: 'rec-ask',
          kind: privateMessage.ASK_KIND,
          pubkey: peerPubkey,
          created_at: 2002,
          tags: [['h', MISSING_MESSAGES_ASK_CODE]],
          content: JSON.stringify({ code: MISSING_MESSAGES_ASK_CODE, payload: { since: 100, until: 200 } })
        },
        outer: { id: 'outer-rec-ask', created_at: 2002 },
        meta: { senderPubkey: peerPubkey }
      },
      {
        event: {
          id: 'rec-reply',
          kind: privateMessage.REPLY_KIND,
          pubkey: peerPubkey,
          created_at: 2003,
          tags: [['h', MISSING_MESSAGES_REPLY_CODE]],
          content: JSON.stringify({ code: MISSING_MESSAGES_REPLY_CODE, payload: { index: 0, isLast: true, jsonl: '' } })
        },
        outer: { id: 'outer-rec-reply', created_at: 2003 },
        meta: { senderPubkey: peerPubkey }
      },
      {
        event: {
          id: 'rec-real-yell',
          kind: privateMessage.TELL_KIND,
          pubkey: peerPubkey,
          created_at: 2004,
          tags: [['h', 'app_sync_push']],
          content: JSON.stringify({ code: 'app_sync_push', payload: { from: 'recovery' } })
        },
        outer: { id: 'outer-rec-real', created_at: 2004 },
        meta: { senderPubkey: peerPubkey }
      }
    ]

    const fetchOpts = messenger.recoveryFetchOptions({
      channelPubkey,
      channel: messenger.channels.get(channelPubkey),
      relays: ['wss://relay.example'],
      since: 0,
      until: 9999
    })
    for (const item of recoveryEventsToEmit) {
      await fetchOpts.onEvent(item.event, item.outer, item.meta)
    }

    const recDelivery = await messenger.nextMessage()
    assert.equal(recDelivery?.message?.event?.id, 'rec-real-yell')
    await recDelivery.ack()
    assert.equal(await messenger.nextMessage(), null)

    // 2. Seed-reply path (legacy seeds containing control messages): only real app yell enters inbox.
    const makeRouterRow = index => JSON.stringify({
      recordType: ROUTER_SEED_RECORD_TYPE,
      router: {
        kind: 26300,
        pubkey: '1'.repeat(64),
        created_at: 1001 + index,
        tags: [['f', peerPubkey], ['c', '0', '1']],
        content: Buffer.from(`["payload"]\n${JSON.stringify([userPubkey, 'cipher'])}\n`).toString('base64')
      }
    })
    const jsonl = seedReplayEvents.map((_, index) => makeRouterRow(index)).join('\n') + '\n'
    await messenger.consumeMissingMessagesReply(channelPubkey, {
      event: { id: 'reply-wrapper', kind: privateMessage.REPLY_KIND, pubkey: peerPubkey, created_at: 2100, tags: [['q', 'q1']], content: '' },
      outer: { id: 'outer-reply-wrapper', created_at: 2100 },
      senderPubkey: peerPubkey,
      meta: { channelPubkey },
      payload: { code: MISSING_MESSAGES_REPLY_CODE, payload: { index: 0, isLast: true, jsonl } }
    })

    const seedDelivery = await messenger.nextMessage()
    assert.equal(seedDelivery?.message?.event?.id, 'seed-real-yell')
    await seedDelivery.ack()
    assert.equal(await messenger.nextMessage(), null)

    // 3. Deferred decryption path: dispatchInboundRumor({ source: 'deferred' }) drops controls and delivers real yells.
    await messenger.dispatchInboundRumor('yell', channelPubkey, {
      event: {
        id: 'def-presence',
        kind: privateMessage.TELL_KIND,
        pubkey: peerPubkey,
        created_at: 3001,
        tags: [['h', SEEDER_PRESENCE_CODE]],
        content: JSON.stringify({ code: SEEDER_PRESENCE_CODE, payload: {} })
      },
      outer: { id: 'outer-def-presence', created_at: 3001 },
      meta: { senderPubkey: peerPubkey },
      payload: { code: SEEDER_PRESENCE_CODE, payload: {} }
    }, { source: 'deferred' })
    await messenger.dispatchInboundRumor('ask', channelPubkey, {
      event: {
        id: 'def-ask',
        kind: privateMessage.ASK_KIND,
        pubkey: peerPubkey,
        created_at: 3002,
        tags: [['h', MISSING_MESSAGES_ASK_CODE]],
        content: JSON.stringify({ code: MISSING_MESSAGES_ASK_CODE, payload: {} })
      },
      outer: { id: 'outer-def-ask', created_at: 3002 },
      meta: { senderPubkey: peerPubkey },
      payload: { code: MISSING_MESSAGES_ASK_CODE, payload: {} }
    }, { source: 'deferred' })
    await messenger.dispatchInboundRumor('yell', channelPubkey, {
      event: {
        id: 'def-real-yell',
        kind: privateMessage.TELL_KIND,
        pubkey: peerPubkey,
        created_at: 3003,
        tags: [['h', 'app_sync_push']],
        content: JSON.stringify({ code: 'app_sync_push', payload: { from: 'deferred' } })
      },
      outer: { id: 'outer-def-real', created_at: 3003 },
      meta: { senderPubkey: peerPubkey },
      payload: { code: 'app_sync_push', payload: { from: 'deferred' } }
    }, { source: 'deferred' })

    const defDelivery = await messenger.nextMessage()
    assert.equal(defDelivery?.message?.event?.id, 'def-real-yell')
    await defDelivery.ack()
    assert.equal(await messenger.nextMessage(), null)

    // 4. Defensive enqueueRumor guard blocks direct seederPresence_8mj8 yell admission.
    await messenger.enqueueRumor('yell', channelPubkey, {
      event: {
        id: 'direct-presence',
        kind: privateMessage.TELL_KIND,
        pubkey: peerPubkey,
        created_at: 4001,
        tags: [['h', SEEDER_PRESENCE_CODE]],
        content: JSON.stringify({ code: SEEDER_PRESENCE_CODE, payload: {} })
      },
      outer: { id: 'outer-direct-presence', created_at: 4001 },
      senderPubkey: peerPubkey,
      payload: { code: SEEDER_PRESENCE_CODE, payload: {} }
    })
    assert.equal(await messenger.nextMessage(), null)
  } finally {
    await messenger.close()
  }
})
