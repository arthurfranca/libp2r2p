import { afterEach, test } from 'node:test'
import assert from 'node:assert/strict'
import { IDBFactory, IDBKeyRange } from 'fake-indexeddb'
import { finalizeEvent, getEventHash } from '../event/index.js'
import { generateSecretKey, getPublicKey } from '../key/index.js'
import NsecSigner, { deriveSharedKey } from './helpers/test-signer.js'
import { deriveDoubleDhConversationKey } from '../double-dh/index.js'
import {
  EXPIRATION_SECONDS,
  eventFromNymCarriers,
  fetch,
  fetchHistory,
  getJsonlChunkByteSize,
  getNymCarrierChunkSize,
  MAX_EVENT_BYTES,
  NYM_CARRIER_KIND,
  PRIVATE_BROADCAST_KIND,
  publish,
  publishNymEvent,
  ROUTER_KIND,
  subscribe,
  unwrapEvent,
  wrapEvent,
  wrapEvents,
  wrapNymEvent
} from '../private-channel/index.js'
import { createReceivedChunkStore, DEFAULT_RECEIVED_CHUNK_MAX_BYTES } from '../private-channel/services/received-chunks.js'
import { isValidContentKeyProof, makeContentKeyEvent, parseContentKeyEvent } from '../content-key/event/index.js'
import { writeChunksFromPreparedRows } from '../private-channel/helpers/chunks.js'
import { TEMPORARY_STORAGE_KEYS_KEY } from '../temporary-storage/index.js'
import { bytesToBase64, base64ToBytes } from '../base64/index.js'
import { bytesToHex, hexToBytes } from '../base16/index.js'
import { relayPool } from '../relay/index.js'

const originalEventsFeedGenerator = relayPool.getEventsFeedGenerator
const originalLiveEventsGenerator = relayPool.getLiveEventsGenerator
let mockedSubscribeMany = null

// Adapts the old callback fixture style to the async-generator RelayPool API.
// Resolving onevent waits until private-channel has consumed that event.
function createMockEventsGenerator (subscribeMany) {
  return (filter, relays, { signal } = {}) => {
    const pending = []
    let wake = Promise.withResolvers()
    let current = null
    let closed = false
    // eslint-disable-next-line prefer-const
    let subscription

    const close = () => {
      if (closed) return
      closed = true
      current?.resolve()
      current = null
      for (const entry of pending.splice(0)) entry.resolve()
      subscription?.close?.()
      wake.resolve()
    }
    const handlers = {
      onevent: event => new Promise(resolve => {
        if (closed) return resolve()
        pending.push({ event, resolve })
        wake.resolve()
        wake = Promise.withResolvers()
      })
    }
    subscription = subscribeMany(relays, filter, handlers)
    signal?.addEventListener('abort', close, { once: true })

    return {
      async next () {
        current?.resolve()
        current = null
        // eslint-disable-next-line no-unmodified-loop-condition
        while (!closed && pending.length === 0) await wake.promise
        if (closed) return { done: true }
        current = pending.shift()
        return { value: { type: 'event', event: current.event, relay: relays[0] }, done: false }
      },
      async return () {
        close()
        return { done: true }
      },
      [Symbol.asyncIterator] () { return this }
    }
  }
}

const pool = {
  get subscribeMany () {
    return mockedSubscribeMany
  },
  set subscribeMany (subscribeMany) {
    mockedSubscribeMany = subscribeMany
    relayPool.getEventsFeedGenerator = subscribeMany
      ? createMockEventsGenerator(subscribeMany)
      : originalEventsFeedGenerator
    relayPool.getLiveEventsGenerator = subscribeMany
      ? createMockEventsGenerator(subscribeMany)
      : originalLiveEventsGenerator
  }
}

if (!globalThis.localStorage) {
  const data = new Map()
  globalThis.localStorage = {
    clear: () => data.clear(),
    getItem: key => data.has(String(key)) ? data.get(String(key)) : null,
    key: index => [...data.keys()][index] || null,
    removeItem: key => { data.delete(String(key)) },
    setItem: (key, value) => { data.set(String(key), String(value)) },
    get length () { return data.size }
  }
}

if (!globalThis.sessionStorage) {
  const data = new Map()
  globalThis.sessionStorage = {
    clear: () => data.clear(),
    getItem: key => data.has(String(key)) ? data.get(String(key)) : null,
    key: index => [...data.keys()][index] || null,
    removeItem: key => { data.delete(String(key)) },
    setItem: (key, value) => { data.set(String(key), String(value)) },
    get length () { return data.size }
  }
}

if (!globalThis.crypto) globalThis.crypto = crypto
if (!globalThis.btoa) globalThis.btoa = s => Buffer.from(s, 'binary').toString('base64')
if (!globalThis.atob) globalThis.atob = s => Buffer.from(s, 'base64').toString('binary')
globalThis.indexedDB = new IDBFactory()
globalThis.IDBKeyRange = IDBKeyRange

afterEach(() => {
  pool.subscribeMany = null
  NsecSigner.releaseAll()
  globalThis.localStorage.clear()
  globalThis.sessionStorage.clear()
  globalThis.indexedDB = new IDBFactory()
})

function signer () {
  return NsecSigner.getOrCreate(bytesToHex(generateSecretKey()))
}

const encoder = new TextEncoder()
const decoder = new TextDecoder()

function textToBase64 (text) {
  return bytesToBase64(encoder.encode(text))
}

async function nip44v3EncryptText (signer, peerPubkey, kind, plaintext) {
  return signer.nip44v3Encrypt(peerPubkey, kind, '', textToBase64(plaintext))
}

async function nip44v3DecryptText (signer, peerPubkey, kind, ciphertext) {
  return decoder.decode(base64ToBytes(await signer.nip44v3Decrypt(peerPubkey, kind, '', ciphertext)))
}

async function decryptPrivateBroadcast (signer, peerPubkey, ciphertext) {
  return JSON.parse(await nip44v3DecryptText(signer, peerPubkey, PRIVATE_BROADCAST_KIND, ciphertext))
}

async function encryptPrivateBroadcast (signer, peerPubkey, value) {
  return nip44v3EncryptText(signer, peerPubkey, PRIVATE_BROADCAST_KIND, JSON.stringify(value))
}

async function signerWithInternalContentKey (identitySigner, contentSigner) {
  const identityPubkey = await identitySigner.getPublicKey()
  NsecSigner.setContentSigners(identitySigner, [contentSigner])
  return {
    getPublicKey: () => identityPubkey,
    signEvent: event => identitySigner.signEvent(event),
    nip44Encrypt: (peerPubkey, plaintext) => identitySigner.nip44Encrypt(peerPubkey, plaintext),
    nip44Decrypt: (peerPubkey, ciphertext) => identitySigner.nip44Decrypt(peerPubkey, ciphertext),
    nip44v3Encrypt: (peerPubkey, kind, scope, plaintextB64) => identitySigner.nip44v3Encrypt(peerPubkey, kind, scope, plaintextB64),
    nip44v3Decrypt: (peerPubkey, kind, scope, ciphertext) => identitySigner.nip44v3Decrypt(peerPubkey, kind, scope, ciphertext),
    nip44EncryptDoubleDH: (...params) => identitySigner.nip44EncryptDoubleDH(...params),
    nip44DecryptDoubleDH: (...params) => identitySigner.nip44DecryptDoubleDH(...params)
  }
}

function eventFixture (content = 'hello') {
  return { kind: 1, created_at: 1, tags: [], content }
}

function unwrappedFixture (event, pubkey) {
  const unwrapped = { ...event, pubkey }
  return { ...unwrapped, id: getEventHash(unwrapped) }
}

async function noContentKeys () {
  return {}
}

function routerJsonlRows (router) {
  return routerJsonlLines(router).map(line => JSON.parse(line))
}

function routerJsonlLines (router) {
  return new TextDecoder()
    .decode(Buffer.from(router.content, 'base64'))
    .trim()
    .split('\n')
}

function routerRecipientRows (router) {
  return routerJsonlRows(router).filter(row => row.length !== 1)
}

test('shared-key signer derives matching deniable key from either side', async () => {
  const alice = signer()
  const bob = signer()
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const aliceShared = alice.withSharedKey(bobPubkey)
  const bobShared = bob.withSharedKey(alicePubkey)

  assert.equal(await aliceShared.getPublicKey(), await bobShared.getPublicKey())
  const sharedPubkey = await aliceShared.getPublicKey()
  const ciphertext = await aliceShared.nip44Encrypt(sharedPubkey, 'secret')
  assert.equal(await bobShared.nip44Decrypt(sharedPubkey, ciphertext), 'secret')

  const syncShared = alice.withSharedKey(bobPubkey, 'trusted-signer-sync-v1')
  assert.notEqual(await syncShared.getPublicKey(), sharedPubkey)
})

test('shared-key derivation matches the 48-byte reduction vector', async () => {
  const aliceSecret = hexToBytes('0000000000000000000000000000000000000000000000000000000000000001')
  const bobSecret = hexToBytes('0000000000000000000000000000000000000000000000000000000000000002')
  const alicePubkey = getPublicKey(aliceSecret)
  const bobPubkey = getPublicKey(bobSecret)

  const aliceShared = await deriveSharedKey(aliceSecret, bobPubkey, 'trusted-signer-sync-v1')
  const bobShared = await deriveSharedKey(bobSecret, alicePubkey, 'trusted-signer-sync-v1')

  assert.equal(bytesToHex(aliceShared), '10228022a480c7db02f2d68796e30f029dd77853dca392174e623ea9fc275de0')
  assert.equal(bytesToHex(bobShared), bytesToHex(aliceShared))
})

test('double-DH signer round-trips every content-key mode', async () => {
  const alice = signer()
  const bob = signer()
  const aliceContent = signer()
  const bobContent = signer()
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const aliceContentPubkey = await aliceContent.getPublicKey()
  const bobContentPubkey = await bobContent.getPublicKey()

  const cases = [
    { mode: 'identity' },
    { mode: 'sender-content', aliceContent },
    { mode: 'receiver-content', bobContent },
    { mode: 'both-content', aliceContent, bobContent }
  ]

  for (const c of cases) {
    NsecSigner.setContentSigners(alice, c.aliceContent ? [aliceContent] : [])
    NsecSigner.setContentSigners(bob, c.bobContent ? [bobContent] : [])
    const encrypted = await alice.nip44EncryptDoubleDH(
      bobPubkey,
      ROUTER_KIND,
      '',
      textToBase64(c.mode),
      c.bobContent ? bobContentPubkey : ''
    )
    const decrypted = await bob.nip44DecryptDoubleDH(
      alicePubkey,
      ROUTER_KIND,
      '',
      encrypted[0],
      encrypted[1],
      c.bobContent ? bobContentPubkey : ''
    )

    assert.equal(encrypted[1], c.aliceContent ? aliceContentPubkey : '')
    assert.equal(decoder.decode(base64ToBytes(decrypted)), c.mode)
    if (c.mode === 'both-content') {
      await assert.rejects(
        () => bob.nip44DecryptDoubleDH(alicePubkey, ROUTER_KIND + 1, '', encrypted[0], aliceContentPubkey, bobContentPubkey),
        /kind mismatch/
      )
    }
  }
})

test('double-DH conversation key matches the fixed salt vector', () => {
  const aliceSecret = hexToBytes('0000000000000000000000000000000000000000000000000000000000000001')
  const bobSecret = hexToBytes('0000000000000000000000000000000000000000000000000000000000000002')
  const aliceContentSecret = hexToBytes('0000000000000000000000000000000000000000000000000000000000000003')
  const bobContentSecret = hexToBytes('0000000000000000000000000000000000000000000000000000000000000004')
  const alicePubkey = getPublicKey(aliceSecret)
  const bobPubkey = getPublicKey(bobSecret)
  const aliceContentPubkey = getPublicKey(aliceContentSecret)
  const bobContentPubkey = getPublicKey(bobContentSecret)
  const { mode, conversationKey } = deriveDoubleDhConversationKey({
    role: 'sender',
    identitySecretKey: aliceSecret,
    identityPubkey: alicePubkey,
    contentSecretKey: aliceContentSecret,
    contentPubkey: aliceContentPubkey,
    peerIdentityPubkey: bobPubkey,
    peerContentPubkey: bobContentPubkey,
    kind: ROUTER_KIND,
    scope: '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'
  })

  assert.equal(mode, 'both-content')
  assert.equal(bytesToHex(conversationKey), '995fec3e81d662f029fc4218bb3cf52305957c849c7b8356bd5d71852f4629b0')
})

test('double-DH conversation key is pair-oriented, not direction-oriented', () => {
  const aliceSecret = generateSecretKey()
  const bobSecret = generateSecretKey()
  const aliceContentSecret = generateSecretKey()
  const bobContentSecret = generateSecretKey()
  const alicePubkey = getPublicKey(aliceSecret)
  const bobPubkey = getPublicKey(bobSecret)
  const aliceContentPubkey = getPublicKey(aliceContentSecret)
  const bobContentPubkey = getPublicKey(bobContentSecret)
  const aliceToBob = deriveDoubleDhConversationKey({
    role: 'sender',
    identitySecretKey: aliceSecret,
    identityPubkey: alicePubkey,
    contentSecretKey: aliceContentSecret,
    contentPubkey: aliceContentPubkey,
    peerIdentityPubkey: bobPubkey,
    peerContentPubkey: bobContentPubkey,
    kind: ROUTER_KIND,
    scope: ''
  })
  const bobReceiving = deriveDoubleDhConversationKey({
    role: 'receiver',
    identitySecretKey: bobSecret,
    identityPubkey: bobPubkey,
    contentSecretKey: bobContentSecret,
    contentPubkey: bobContentPubkey,
    peerIdentityPubkey: alicePubkey,
    peerContentPubkey: aliceContentPubkey,
    kind: ROUTER_KIND,
    scope: ''
  })
  const bobToAlice = deriveDoubleDhConversationKey({
    role: 'sender',
    identitySecretKey: bobSecret,
    identityPubkey: bobPubkey,
    contentSecretKey: bobContentSecret,
    contentPubkey: bobContentPubkey,
    peerIdentityPubkey: alicePubkey,
    peerContentPubkey: aliceContentPubkey,
    kind: ROUTER_KIND,
    scope: ''
  })
  const aliceToBobInChannel = deriveDoubleDhConversationKey({
    role: 'sender',
    identitySecretKey: aliceSecret,
    identityPubkey: alicePubkey,
    contentSecretKey: aliceContentSecret,
    contentPubkey: aliceContentPubkey,
    peerIdentityPubkey: bobPubkey,
    peerContentPubkey: bobContentPubkey,
    kind: ROUTER_KIND,
    scope: '1'.repeat(64)
  })
  const bobReceivingInChannel = deriveDoubleDhConversationKey({
    role: 'receiver',
    identitySecretKey: bobSecret,
    identityPubkey: bobPubkey,
    contentSecretKey: bobContentSecret,
    contentPubkey: bobContentPubkey,
    peerIdentityPubkey: alicePubkey,
    peerContentPubkey: aliceContentPubkey,
    kind: ROUTER_KIND,
    scope: '1'.repeat(64)
  })
  const aliceToBobInOtherChannel = deriveDoubleDhConversationKey({
    role: 'sender',
    identitySecretKey: aliceSecret,
    identityPubkey: alicePubkey,
    contentSecretKey: aliceContentSecret,
    contentPubkey: aliceContentPubkey,
    peerIdentityPubkey: bobPubkey,
    peerContentPubkey: bobContentPubkey,
    kind: ROUTER_KIND,
    scope: '2'.repeat(64)
  })
  const aliceToBobInOtherKind = deriveDoubleDhConversationKey({
    role: 'sender',
    identitySecretKey: aliceSecret,
    identityPubkey: alicePubkey,
    contentSecretKey: aliceContentSecret,
    contentPubkey: aliceContentPubkey,
    peerIdentityPubkey: bobPubkey,
    peerContentPubkey: bobContentPubkey,
    kind: ROUTER_KIND + 1,
    scope: '1'.repeat(64)
  })

  assert.equal(bytesToHex(aliceToBob.conversationKey), bytesToHex(bobReceiving.conversationKey))
  assert.equal(bytesToHex(aliceToBob.conversationKey), bytesToHex(bobToAlice.conversationKey))
  assert.equal(bytesToHex(aliceToBobInChannel.conversationKey), bytesToHex(bobReceivingInChannel.conversationKey))
  assert.notEqual(bytesToHex(aliceToBob.conversationKey), bytesToHex(aliceToBobInChannel.conversationKey))
  assert.notEqual(bytesToHex(aliceToBobInChannel.conversationKey), bytesToHex(aliceToBobInOtherChannel.conversationKey))
  assert.notEqual(bytesToHex(aliceToBobInChannel.conversationKey), bytesToHex(aliceToBobInOtherKind.conversationKey))
})

test('double-DH self-encryption with a content key requires both secrets', async () => {
  const alice = signer()
  const aliceContent = signer()
  const wrongIdentity = signer()
  const alicePubkey = await alice.getPublicKey()
  const aliceContentPubkey = await aliceContent.getPublicKey()
  NsecSigner.setContentSigners(alice, [aliceContent])

  const encrypted = await alice.nip44EncryptDoubleDH(alicePubkey, ROUTER_KIND, '', textToBase64('note to self'), aliceContentPubkey)

  assert.equal(encrypted[1], aliceContentPubkey)
  assert.equal(decoder.decode(base64ToBytes(await alice.nip44DecryptDoubleDH(
    alicePubkey,
    ROUTER_KIND,
    '',
    encrypted[0],
    aliceContentPubkey,
    aliceContentPubkey
  ))), 'note to self')

  await assert.rejects(
    () => alice.nip44DecryptDoubleDH(alicePubkey, ROUTER_KIND, '', encrypted[0], aliceContentPubkey, ''),
    /RECEIVER_CONTENT_KEY_REQUIRED/
  )

  NsecSigner.setContentSigners(wrongIdentity, [aliceContent])
  await assert.rejects(
    () => wrongIdentity.nip44DecryptDoubleDH(alicePubkey, ROUTER_KIND, '', encrypted[0], aliceContentPubkey, aliceContentPubkey),
    /invalid MAC/
  )
})

test('wrapEvent creates private broadcast events under relay event size limit', async () => {
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const before = Math.floor(Date.now() / 1000)
  const wrapped = await wrapEvent({ senderSigner: alice, receivers: [bobPubkey], event: eventFixture('hello bob'), _getIykcProofs: noContentKeys })

  assert.equal(wrapped.length, 1)
  assert.equal(wrapped[0].kind, PRIVATE_BROADCAST_KIND)
  assert.equal(wrapped[0].pubkey, await alice.getPublicKey())
  assert.equal(wrapped[0].tags.some(tag => tag[0] === 's'), false)
  assert.ok(Number(wrapped[0].tags[0][1]) >= before + EXPIRATION_SECONDS)
  assert.ok(new TextEncoder().encode(JSON.stringify(wrapped[0])).length <= MAX_EVENT_BYTES)
  assert.equal(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
})

test('private broadcast wrappers share and normalize one deletion pubkey per logical message', async () => {
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const deletionPubkey = 'A'.repeat(64)
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [bobPubkey],
    deletionPubkey,
    event: eventFixture('deletable'),
    _getIykcProofs: noContentKeys
  })

  assert.deepEqual(wrapped.tags.find(tag => tag[0] === 's'), ['s', deletionPubkey.toLowerCase()])
  assert.ok(Number(wrapped.tags.find(tag => tag[0] === 'expiration')?.[1]) > 0)
  assert.deepEqual(
    await unwrapEvent({ receiverSigner: bob, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }),
    unwrappedFixture(eventFixture('deletable'), await alice.getPublicKey())
  )

  for (const invalidDeletionPubkey of ['', 'not-a-pubkey']) {
    await assert.rejects(
      () => wrapEvent({
        senderSigner: alice,
        receivers: [bobPubkey],
        deletionPubkey: invalidDeletionPubkey,
        event: eventFixture('invalid'),
        _getIykcProofs: noContentKeys
      }),
      /INVALID_DELETION_PUBKEY/
    )
  }
})

test('publish splits relay-targeted routers by receiver subset with separate router pubkeys', async () => {
  const alice = signer()
  const bob = signer()
  const carol = signer()
  const dave = signer()
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const carolPubkey = await carol.getPublicKey()
  const davePubkey = await dave.getPublicKey()
  const event = eventFixture('split publish')
  const published = []
  const temporaryWrites = []
  const temporaryStorageArea = {
    getItem: key => globalThis.localStorage.getItem(key),
    removeItem: key => globalThis.localStorage.removeItem(key),
    setItem: (key, value) => {
      temporaryWrites.push(key)
      globalThis.localStorage.setItem(key, value)
    }
  }

  const reports = await publish({
    senderSigner: alice,
    receivers: [bobPubkey, carolPubkey, davePubkey],
    relayToReceivers: new Map([
      ['wss://one.example', [bobPubkey, carolPubkey]],
      ['wss://two.example', [carolPubkey, bobPubkey]],
      ['wss://three.example', [carolPubkey, davePubkey]]
    ]),
    recoveryRelays: ['wss://seed.example', 'wss://one.example'],
    deletionPubkey: 'd'.repeat(64),
    event,
    useBulkPacing: true,
    temporaryStorageArea,
    _getIykcProofs: noContentKeys,
    _publish: async (outer, relays, options) => {
      published.push({ outer, relays, options })
      return { success: true }
    }
  })

  assert.equal(published.length, 2)
  assert.ok(published.every(({ options }) => options.useBulkPacing === true))
  assert.deepEqual(published.map(({ outer }) => outer.tags.find(tag => tag[0] === 's')), [
    ['s', 'd'.repeat(64)],
    ['s', 'd'.repeat(64)]
  ])
  assert.deepEqual(reports, [
    {
      success: true,
      outerEventId: published[0].outer.id,
      receiverPubkeys: [bobPubkey, carolPubkey]
    },
    {
      success: true,
      outerEventId: published[1].outer.id,
      receiverPubkeys: [carolPubkey, davePubkey]
    }
  ])
  assert.deepEqual(published[0].relays, ['wss://one.example', 'wss://two.example', 'wss://seed.example'])
  assert.deepEqual(published[1].relays, ['wss://three.example', 'wss://seed.example', 'wss://one.example'])

  const routers = []
  for (const { outer } of published) {
    routers.push(await decryptPrivateBroadcast(alice, alicePubkey, outer.content))
  }
  assert.deepEqual(routers.map(router => router.tags.some(tag => tag[0] === 'id')), [false, false])
  assert.notEqual(routers[0].pubkey, routers[1].pubkey)
  assert.deepEqual(
    routerRecipientRows(routers[0]).map(row => row[0]).sort(),
    [bobPubkey, carolPubkey].sort()
  )
  assert.deepEqual(
    routerRecipientRows(routers[1]).map(row => row[0]),
    [carolPubkey, davePubkey]
  )
  const firstLines = routerJsonlLines(routers[0])
  const secondLines = routerJsonlLines(routers[1])
  assert.equal(firstLines[0], secondLines[0])
  assert.equal(
    firstLines.find(line => JSON.parse(line)[0] === carolPubkey),
    secondLines.find(line => JSON.parse(line)[0] === carolPubkey)
  )
  assert.ok(temporaryWrites.includes(TEMPORARY_STORAGE_KEYS_KEY))
  assert.equal(globalThis.localStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
  assert.equal(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
})

test('fixed-relay publication reports the shared receiver coverage', async () => {
  const alice = signer()
  const bob = signer()
  const carol = signer()
  const bobPubkey = await bob.getPublicKey()
  const carolPubkey = await carol.getPublicKey()
  let outerEventId

  const reports = await publish({
    senderSigner: alice,
    receivers: [bobPubkey, carolPubkey],
    relays: ['wss://fixed.example'],
    event: eventFixture('fixed coverage'),
    _getIykcProofs: noContentKeys,
    _publish: async outer => {
      outerEventId = outer.id
      return { success: true, total: 1 }
    }
  })

  assert.deepEqual(reports, [{
    success: true,
    total: 1,
    outerEventId,
    receiverPubkeys: [bobPubkey, carolPubkey]
  }])
})

test('prepared publications replay only failed peers with exact grouped envelopes', async () => {
  const alice = signer()
  const bob = signer()
  const carol = signer()
  const dave = signer()
  const bobPubkey = await bob.getPublicKey()
  const carolPubkey = await carol.getPublicKey()
  const davePubkey = await dave.getPublicKey()
  const event = eventFixture('x'.repeat(getJsonlChunkByteSize() * 2))
  const prepared = new Map()
  const initial = []

  await publish({
    senderSigner: alice,
    receivers: [bobPubkey, carolPubkey, davePubkey],
    relayToReceivers: new Map([
      ['wss://one.example', [bobPubkey, carolPubkey]],
      ['wss://two.example', [carolPubkey, davePubkey]]
    ]),
    event,
    _getIykcProofs: noContentKeys,
    onPreparedSeed: seed => {
      const key = seed.publication.receiverPubkeys.slice().sort().join(',')
      prepared.set(key, structuredClone(seed.publication))
    },
    _publish: async (outer, relays) => {
      initial.push({ outer, relays })
      return { success: true }
    }
  })

  const shared = prepared.get([bobPubkey, carolPubkey].sort().join(','))
  assert.ok(shared)
  const replayed = []
  const noCrypto = new Proxy(alice, {
    get (target, key) {
      if (['signEvent', 'nip44v3Encrypt', 'nip44EncryptDoubleDH'].includes(key)) {
        return () => assert.fail('Prepared replay must not recreate cryptography')
      }
      const value = Reflect.get(target, key, target)
      return typeof value === 'function' ? value.bind(target) : value
    }
  })

  const reports = await publish({
    senderSigner: noCrypto,
    privateChannelSigner: noCrypto,
    receivers: [bobPubkey],
    relayToReceivers: new Map([['wss://bob-retry.example', [bobPubkey]]]),
    event,
    _getIykcProofs: noContentKeys,
    preparedPublications: [...prepared.values()],
    _publish: async (outer, relays, options) => {
      replayed.push({ outer, relays, options })
      return { success: false }
    }
  })

  assert.equal(replayed.length, shared.events.length)
  assert.ok(replayed.every(entry => shared.events.some(original => original.id === entry.outer.id)))
  assert.ok(replayed.every(entry => JSON.stringify(entry.relays) === JSON.stringify(['wss://bob-retry.example'])))
  assert.ok(replayed.every(entry => JSON.stringify(entry.options.receiverPubkeys) === JSON.stringify([bobPubkey])))
  assert.ok(reports.every(report => report.receiverPubkeys.length === 1 && report.receiverPubkeys[0] === bobPubkey))
  assert.ok(reports.every((report, index) => report.outerEventId === replayed[index].outer.id))
})

test('AUTH rejection refreshes a prepared publication once without recreating cryptography', async t => {
  const nowMs = 1_700_000_000_000
  t.mock.timers.enable({ apis: ['Date'], now: nowMs })
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const event = eventFixture('x'.repeat(getJsonlChunkByteSize() * 2))
  let original
  const staged = []

  await publish({
    senderSigner: alice,
    privateChannelSigner: alice,
    receivers: [bobPubkey],
    relays: ['wss://initial.example'],
    event,
    expirationSeconds: EXPIRATION_SECONDS,
    _getIykcProofs: noContentKeys,
    onPreparedSeed: (seed, options) => {
      original = structuredClone(seed.publication)
      staged.push({ publication: structuredClone(seed.publication), options })
    },
    _publish: async () => ({ success: true, total: 1, promise: Promise.resolve({ success: true }) })
  })

  assert.ok(original.events.length > 1)
  const originalEvents = structuredClone(original.events)
  const originalSeeds = structuredClone(original.seeds)
  original.deletionCapability = { deletionPubkey: 'd'.repeat(64) }
  t.mock.timers.setTime(nowMs + 3600_000)
  let replacement
  const attempted = []
  const refreshedAt = Math.floor(Date.now() / 1000)

  const reports = await publish({
    senderSigner: alice,
    privateChannelSigner: alice,
    receivers: [bobPubkey],
    relays: ['wss://retry.example'],
    event,
    expirationSeconds: EXPIRATION_SECONDS,
    preparedPublications: [original],
    _getIykcProofs: noContentKeys,
    onPreparedSeed: (seed, options) => {
      staged.push({ publication: structuredClone(seed.publication), options })
    },
    _publish: async (outer, relays, options) => {
      attempted.push({ outer, relays, options })
      if (attempted.length === 1) {
        replacement = await options.getRetryEvent({
          event: outer,
          report: { success: false, errors: [{ reason: new Error('auth-required: old envelope') }] }
        })
      }
      return { success: true, total: 1, promise: Promise.resolve({ success: true }) }
    }
  })

  assert.equal(attempted.length, original.events.length)
  assert.ok(replacement)
  assert.equal(replacement.created_at, refreshedAt)
  assert.equal(replacement.content, originalEvents[0].content)
  assert.equal(replacement.kind, PRIVATE_BROADCAST_KIND)
  assert.notEqual(replacement.id, originalEvents[0].id)
  const refreshedStates = staged.filter(entry => entry.options?.replace === true)
  assert.equal(refreshedStates.length, 1)
  const refreshed = refreshedStates[0].publication
  assert.equal(refreshed.outerRefreshAttempted, true)
  assert.deepEqual(refreshed.deletionCapability, original.deletionCapability)
  assert.deepEqual(refreshed.seeds, originalSeeds)
  assert.equal(refreshed.events.length, originalEvents.length)
  for (let index = 0; index < refreshed.events.length; index++) {
    const next = refreshed.events[index]
    const previous = originalEvents[index]
    assert.equal(next.created_at, refreshedAt)
    assert.equal(next.content, previous.content)
    assert.notEqual(next.id, previous.id)
    assert.deepEqual(next.tags, [
      ['s', ...(previous.tags.find(tag => tag[0] === 's')?.slice(1) || [])],
      ['expiration', String(refreshedAt + EXPIRATION_SECONDS)]
    ].filter(tag => tag[0] !== 's' || tag.length > 1))
    if (index > 0) assert.equal(attempted[index].outer.id, next.id)
  }
  assert.deepEqual(reports.map(report => report.outerEventId), refreshed.events.map(event => event.id))

  const noSecondRefresh = []
  await publish({
    senderSigner: alice,
    privateChannelSigner: alice,
    receivers: [bobPubkey],
    relays: ['wss://reload.example'],
    event,
    preparedPublications: [refreshed],
    _publish: async (outer, relays, options) => {
      noSecondRefresh.push(options.getRetryEvent)
      return { success: false, total: 1, promise: Promise.resolve({ success: false }) }
    }
  })
  assert.ok(noSecondRefresh.every(callback => callback === undefined))

  let attemptsWithFailedPersistence = 0
  await assert.rejects(publish({
    senderSigner: alice,
    privateChannelSigner: alice,
    receivers: [bobPubkey],
    relays: ['wss://persistence-failure.example'],
    event,
    preparedPublications: [original],
    onPreparedSeed: (_seed, options) => {
      if (options?.replace) throw new Error('storage unavailable')
    },
    _publish: async (outer, relays, options) => {
      attemptsWithFailedPersistence++
      await options.getRetryEvent({
        event: outer,
        report: { success: false, errors: [{ reason: new Error('auth-required: old') }] }
      })
      return { success: true, total: 1, promise: Promise.resolve({ success: true }) }
    }
  }), /storage unavailable/)
  assert.equal(attemptsWithFailedPersistence, 1)
})

test('Nym publishes refresh their outer envelope without changing carrier identity', async t => {
  const nowMs = 1_700_000_000_000
  t.mock.timers.enable({ apis: ['Date'], now: nowMs })
  const nym = signer()
  const channel = signer()
  let original
  let replacement

  const reports = await publishNymEvent({
    nymSigner: nym,
    privateChannelSigner: channel,
    event: eventFixture('nym refresh'),
    relays: ['wss://retry.example'],
    expirationSeconds: EXPIRATION_SECONDS,
    _publish: async (outer, relays, options) => {
      original = outer
      t.mock.timers.setTime(nowMs + 3600_000)
      replacement = await options.getRetryEvent({
        event: outer,
        report: { success: false, errors: [{ reason: new Error('restricted: old envelope') }] }
      })
      return { success: true, total: 1, promise: Promise.resolve({ success: true }) }
    }
  })

  assert.ok(replacement)
  assert.notEqual(replacement.id, original.id)
  assert.equal(replacement.content, original.content)
  assert.equal(replacement.pubkey, original.pubkey)
  assert.equal(replacement.created_at, Math.floor(Date.now() / 1000))
  assert.equal(reports.length, 1)
})

test('publish sends wrapped events through RelayPool.sendEvent', async () => {
  const originalSendEvent = relayPool.sendEvent
  const published = []
  relayPool.sendEvent = async (outer, relays) => {
    published.push({ outer, relays })
    return { success: true, total: relays.length, promise: Promise.resolve({ success: true }) }
  }

  try {
    const alice = signer()
    const bob = signer()
    await publish({
      senderSigner: alice,
      receivers: [await bob.getPublicKey()],
      event: eventFixture('relay pool publish'),
      relays: ['wss://relay.example'],
      _getIykcProofs: noContentKeys
    })
  } finally {
    relayPool.sendEvent = originalSendEvent
  }

  assert.equal(published.length, 1)
  assert.equal(published[0].outer.kind, PRIVATE_BROADCAST_KIND)
  assert.deepEqual(published[0].relays, ['wss://relay.example'])
})

test('fetch uses complete RelayPool reads for private-channel recovery', async () => {
  let call
  const events = await fetch({
    relays: ['wss://relay.example'],
    _getEvents: async (filter, relays, options) => {
      call = { filter, relays, options }
      return { result: [] }
    }
  })

  assert.deepEqual(events, [])
  assert.deepEqual(call.relays, ['wss://relay.example'])
  assert.deepEqual(call.options, { timeout: 30000, timeoutAfterFirstEose: 20000 })
  assert.deepEqual(call.filter.kinds, [PRIVATE_BROADCAST_KIND])
})

test('publish cleans prepared rows when grouped publishing fails', async () => {
  const alice = signer()
  const bob = signer()
  const carol = signer()
  const bobPubkey = await bob.getPublicKey()
  const carolPubkey = await carol.getPublicKey()

  await assert.rejects(
    publish({
      senderSigner: alice,
      receivers: [bobPubkey, carolPubkey],
      relayToReceivers: new Map([
        ['wss://one.example', [bobPubkey]],
        ['wss://two.example', [carolPubkey]]
      ]),
      event: eventFixture('publish fail'),
      _getIykcProofs: noContentKeys,
      _publish: async () => { throw new Error('relay offline') }
    }),
    /relay offline/
  )

  assert.equal(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
})

test('publishNymEvent mirrors carrier chunks to recovery relays', async () => {
  const channel = signer()
  const nym = signer()
  const published = []

  const reports = await publishNymEvent({
    nymSigner: nym,
    privateChannelSigner: channel,
    event: eventFixture('nym mirror'),
    relays: ['wss://receiver.example'],
    recoveryRelays: ['wss://seed.example', 'wss://receiver.example'],
    deletionPubkey: 'e'.repeat(64),
    _publish: async (outer, relays) => {
      published.push({ outer, relays })
      return { success: true }
    }
  })

  assert.equal(published.length, 1)
  assert.deepEqual(published[0].relays, ['wss://receiver.example', 'wss://seed.example'])
  assert.deepEqual(published[0].outer.tags.find(tag => tag[0] === 's'), ['s', 'e'.repeat(64)])
  assert.deepEqual(reports, [{ success: true }])
  assert.equal(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
})

test('received chunk default cap is 16 MiB', () => {
  assert.equal(getJsonlChunkByteSize(), 30141)
  assert.equal(DEFAULT_RECEIVED_CHUNK_MAX_BYTES, 16 * 1024 * 1024)
})

test('wrapEvent supports overriding the outer expiration window', async () => {
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const before = Math.floor(Date.now() / 1000)
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [bobPubkey],
    event: eventFixture('hello bob'),
    expirationSeconds: 7 * 24 * 60 * 60,
    _getIykcProofs: noContentKeys
  })

  assert.ok(Number(wrapped.tags[0][1]) >= before + 7 * 24 * 60 * 60)
})

test('unwrapEvent returns the addressed receiver event or null', async () => {
  const alice = signer()
  const bob = signer()
  const carol = signer()
  const bobPubkey = await bob.getPublicKey()
  const carolPubkey = await carol.getPublicKey()
  const alicePubkey = await alice.getPublicKey()
  const original = eventFixture('private')
  const [wrapped] = await wrapEvent({ senderSigner: alice, receivers: [bobPubkey, carolPubkey], event: original, _getIykcProofs: noContentKeys })

  assert.deepEqual(await unwrapEvent({ receiverSigner: bob, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }), unwrappedFixture(original, alicePubkey))
  assert.deepEqual(await unwrapEvent({ receiverSigner: carol, privateChannelSigner: alice, event: wrapped, receiverPubkey: carolPubkey }), unwrappedFixture(original, alicePubkey))
  assert.equal(await unwrapEvent({ receiverSigner: bob, privateChannelSigner: alice, event: wrapped, receiverPubkey: await signer().getPublicKey() }), null)
})

test('wrapEvent can encrypt the outer router to a separate reader key', async () => {
  const sender = signer()
  const channel = signer()
  const reader = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const readerPubkey = await reader.getPublicKey()
  const channelPubkey = await channel.getPublicKey()
  const original = eventFixture('reader decrypts channel')
  const [wrapped] = await wrapEvent({
    senderSigner: sender,
    privateChannelSigner: channel,
    privateChannelReaderPubkey: readerPubkey,
    receivers: [bobPubkey],
    event: original,
    _getIykcProofs: noContentKeys
  })

  assert.equal(wrapped.pubkey, channelPubkey)
  const router = await decryptPrivateBroadcast(reader, channelPubkey, wrapped.content)
  assert.equal(router.kind, ROUTER_KIND)
  assert.deepEqual(await unwrapEvent({
    receiverSigner: bob,
    privateChannelSigner: channel,
    privateChannelReaderSigner: reader,
    event: wrapped,
    receiverPubkey: bobPubkey
  }), unwrappedFixture(original, await sender.getPublicKey()))
  assert.deepEqual(await unwrapEvent({
    receiverSigner: bob,
    privateChannelSigner: channel,
    privateChannelReaderPubkey: readerPubkey,
    event: wrapped,
    receiverPubkey: bobPubkey
  }), unwrappedFixture(original, await sender.getPublicKey()))
})

test('subscribe can read channel events with only a reader signer', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const sender = signer()
    const channel = signer()
    const reader = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const channelPubkey = await channel.getPublicKey()
    const original = eventFixture('reader-only subscribe')
    const [wrapped] = await wrapEvent({
      senderSigner: sender,
      privateChannelSigner: channel,
      privateChannelReaderPubkey: await reader.getPublicKey(),
      receivers: [bobPubkey],
      event: original,
      _getIykcProofs: noContentKeys
    })
    const events = []

    subscribe({
      receiverSigner: bob,
      privateChannelSigner: null,
      privateChannelReaderSigner: reader,
      privateChannelPubkey: channelPubkey,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      onEvent: event => events.push(event)
    })
    await handlers.onevent(wrapped)

    assert.deepEqual(events, [unwrappedFixture(original, await sender.getPublicKey())])
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('live-only subscribe closes its RelayPool stream', async () => {
  const sender = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const channelPubkey = await sender.getPublicKey()
  const original = eventFixture('live subscription')
  const [wrapped] = await wrapEvent({
    senderSigner: sender,
    receivers: [bobPubkey],
    event: original,
    _getIykcProofs: noContentKeys
  })
  const received = []
  let aborted = false
  let waitingForAbort
  const reachedAbortWait = new Promise(resolve => { waitingForAbort = resolve })

  const subscription = subscribe({
    receiverSigner: bob,
    privateChannelSigner: sender,
    privateChannelPubkey: channelPubkey,
    receiverPubkey: bobPubkey,
    relays: ['wss://relay.example'],
    liveOnly: true,
    onEvent: event => received.push(event),
    _liveEventsGenerator: (_filter, _relays, { signal }) => (async function * () {
      yield { type: 'event', event: wrapped, relay: 'wss://relay.example' }
      waitingForAbort()
      if (signal.aborted) {
        aborted = true
        return
      }
      await new Promise(resolve => signal.addEventListener('abort', () => {
        aborted = true
        resolve()
      }, { once: true }))
    })()
  })

  for (let attempt = 0; attempt < 100 && received.length === 0; attempt++) {
    await new Promise(resolve => setImmediate(resolve))
  }
  assert.deepEqual(received, [unwrappedFixture(original, await sender.getPublicKey())])

  await reachedAbortWait
  subscription.close()
  // eslint-disable-next-line no-unmodified-loop-condition
  for (let attempt = 0; attempt < 20 && !aborted; attempt++) {
    await new Promise(resolve => setImmediate(resolve))
  }
  assert.ok(aborted)
})

test('subscribe can read reader-targeted channel events with the writer signer', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const sender = signer()
    const channel = signer()
    const reader = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const readerPubkey = await reader.getPublicKey()
    const channelPubkey = await channel.getPublicKey()
    const original = eventFixture('writer reads reader-targeted router')
    const [wrapped] = await wrapEvent({
      senderSigner: sender,
      privateChannelSigner: channel,
      privateChannelReaderPubkey: readerPubkey,
      receivers: [bobPubkey],
      event: original,
      _getIykcProofs: noContentKeys
    })
    const events = []

    subscribe({
      receiverSigner: bob,
      privateChannelSigner: channel,
      privateChannelReaderPubkey: readerPubkey,
      privateChannelPubkey: channelPubkey,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      onEvent: event => events.push(event)
    })
    await handlers.onevent(wrapped)

    assert.deepEqual(events, [unwrappedFixture(original, await sender.getPublicKey())])
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('unwrapEvent preserves valid signed inner events', async () => {
  const alice = signer()
  const bob = signer()
  const authorSecret = generateSecretKey()
  const bobPubkey = await bob.getPublicKey()
  const signed = finalizeEvent({ kind: 9002, created_at: 2, tags: [['x', '1']], content: 'signed' }, authorSecret)
  const [wrapped] = await wrapEvent({ senderSigner: alice, receivers: [bobPubkey], event: signed, _getIykcProofs: noContentKeys })

  assert.deepEqual(await unwrapEvent({ receiverSigner: bob, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }), signed)
})

test('unwrapEvent rejects invalid signed inner events', async () => {
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const signed = finalizeEvent({ kind: 9002, created_at: 2, tags: [], content: 'signed' }, generateSecretKey())
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [bobPubkey],
    event: { ...signed, content: 'tampered' },
    _getIykcProofs: noContentKeys
  })

  await assert.rejects(
    () => unwrapEvent({ receiverSigner: bob, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }),
    /INVALID_SIGNED_INNER_EVENT/
  )
})

test('unwrapEvent rejects malformed signed inner events', async () => {
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [bobPubkey],
    event: { id: 'e'.repeat(64), pubkey: 'a'.repeat(64), kind: 9002, created_at: 2, tags: [], content: 'signed', sig: 42 },
    _getIykcProofs: noContentKeys
  })

  await assert.rejects(
    () => unwrapEvent({ receiverSigner: bob, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }),
    /INVALID_SIGNED_INNER_EVENT/
  )
})

test('wrapNymEvent signs nym carriers and reconstructs nym rumors', async () => {
  const channel = signer()
  const reader = signer()
  const nym = signer()
  const channelPubkey = await channel.getPublicKey()
  const readerPubkey = await reader.getPublicKey()
  const nymPubkey = await nym.getPublicKey()
  const original = eventFixture('nym rumor')
  const [wrapped] = await wrapNymEvent({
    nymSigner: nym,
    privateChannelSigner: channel,
    privateChannelReaderPubkey: readerPubkey,
    event: original
  })

  assert.equal(wrapped.kind, PRIVATE_BROADCAST_KIND)
  assert.equal(wrapped.pubkey, channelPubkey)
  assert.ok(new TextEncoder().encode(JSON.stringify(wrapped)).length <= MAX_EVENT_BYTES)
  const carrier = await decryptPrivateBroadcast(reader, channelPubkey, wrapped.content)
  const expected = unwrappedFixture(original, nymPubkey)

  assert.equal(carrier.kind, NYM_CARRIER_KIND)
  assert.equal(carrier.pubkey, nymPubkey)
  assert.equal(carrier.tags.find(tag => tag[0] === 'id')?.[1], expected.id)
  assert.deepEqual(carrier.tags.find(tag => tag[0] === 'c'), ['c', '0', '1'])
  assert.deepEqual(eventFromNymCarriers([carrier]), expected)
})

test('wrapNymEvent preserves signed inner event authors distinct from carrier nym', async () => {
  const channel = signer()
  const nym = signer()
  const signed = finalizeEvent({ kind: 9002, created_at: 23, tags: [['x', 'signed']], content: 'signed by someone else' }, generateSecretKey())
  const [wrapped] = await wrapNymEvent({
    nymSigner: nym,
    privateChannelSigner: channel,
    event: signed
  })
  const carrier = await decryptPrivateBroadcast(channel, await channel.getPublicKey(), wrapped.content)

  assert.notEqual(carrier.pubkey, signed.pubkey)
  assert.equal(carrier.tags.find(tag => tag[0] === 'id')?.[1], signed.id)
  assert.deepEqual(eventFromNymCarriers([carrier]), signed)
})

test('subscribe buffers out-of-order nym carrier chunks by nym pubkey and inner id', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const channel = signer()
    const nym = signer()
    const nymPubkey = await nym.getPublicKey()
    const original = eventFixture('x'.repeat(getNymCarrierChunkSize()))
    const wrapped = await wrapNymEvent({
      nymSigner: nym,
      privateChannelSigner: channel,
      deletionPubkey: 'e'.repeat(64),
      event: original
    })
    const routedEvents = []
    const nymEvents = []
    const seeds = []

    assert.ok(wrapped.length > 1)
    for (const event of wrapped) assert.ok(new TextEncoder().encode(JSON.stringify(event)).length <= MAX_EVENT_BYTES)
    assert.deepEqual(new Set(wrapped.map(event => event.tags.find(tag => tag[0] === 's')?.[1])), new Set(['e'.repeat(64)]))

    subscribe({
      privateChannelSigner: channel,
      privateChannelPubkey: await channel.getPublicKey(),
      relays: ['wss://relay.example'],
      mode: 'seeder',
      onEvent: event => routedEvents.push(event),
      onNymEvent: event => nymEvents.push(event),
      onSeedEvent: seed => seeds.push(seed)
    })
    for (const event of [...wrapped].reverse()) await handlers.onevent(event)

    assert.deepEqual(routedEvents, [])
    assert.deepEqual(nymEvents, [unwrappedFixture(original, nymPubkey)])
    assert.equal(seeds.length, 1)
    assert.equal(seeds[0].recordType, 'nymCarrier_v1')
    assert.equal(seeds[0].carriers.length, wrapped.length)
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('subscribe separates nym carrier groups that use different chunk totals', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const channel = signer()
    const nym = signer()
    const channelPubkey = await channel.getPublicKey()
    const nymPubkey = await nym.getPublicKey()
    const original = eventFixture('same inner event, different chunking')
    const expected = unwrappedFixture(original, nymPubkey)
    const encoded = Buffer.from(JSON.stringify(original)).toString('base64')
    const midpoint = Math.ceil(encoded.length / 2)
    const nymEvents = []
    const errors = []

    async function carrier (index, total, content) {
      return nym.signEvent({
        kind: NYM_CARRIER_KIND,
        created_at: 9,
        tags: [['id', expected.id], ['c', String(index), String(total)]],
        content
      })
    }

    async function outer (carrier) {
      return channel.signEvent({
        kind: PRIVATE_BROADCAST_KIND,
        created_at: 10,
        tags: [],
        content: await encryptPrivateBroadcast(channel, channelPubkey, carrier)
      })
    }

    const twoChunkFirst = await outer(await carrier(0, 2, encoded.slice(0, midpoint)))
    const oneChunk = await outer(await carrier(0, 1, encoded))
    const twoChunkLast = await outer(await carrier(1, 2, encoded.slice(midpoint)))

    subscribe({
      privateChannelSigner: channel,
      privateChannelPubkey: channelPubkey,
      relays: ['wss://relay.example'],
      onNymEvent: event => nymEvents.push(event),
      onError: err => errors.push(err)
    })
    await handlers.onevent(twoChunkFirst)
    await handlers.onevent(oneChunk)
    await handlers.onevent(twoChunkLast)

    assert.deepEqual(errors, [])
    assert.deepEqual(nymEvents, [expected, expected])
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('unwrapEvent uses imkc tag as the row encryption pubkey', async () => {
  const alice = signer()
  const imkc = signer()
  const bob = signer()
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const imkcPubkey = await imkc.getPublicKey()
  const original = eventFixture('private')
  NsecSigner.setContentSigners(alice, [imkc])
  const [wrapped] = await wrapEvent({ senderSigner: alice, imkcSigner: imkc, receivers: [bobPubkey], event: original, _getIykcProofs: noContentKeys })
  const router = await decryptPrivateBroadcast(alice, await alice.getPublicKey(), wrapped.content)
  const imkcTag = router.tags.find(t => t[0] === 'imkc')

  assert.equal(router.tags.find(t => t[0] === 'f')?.[1], alicePubkey)
  assert.equal(imkcTag?.[1], imkcPubkey)
  assert.equal(isValidContentKeyProof({ ownerPubkey: alicePubkey, contentPubkey: imkcPubkey, proof: imkcTag?.[2] }), true)
  assert.deepEqual(
    await unwrapEvent({
      receiverSigner: bob,
      privateChannelSigner: alice,
      event: wrapped,
      receiverPubkey: bobPubkey
    }),
    unwrappedFixture(original, alicePubkey)
  )
})

test('wrapEvent can add imkc from senderSigner Double-DH without direct content signer access', async () => {
  const alice = signer()
  const aliceContent = signer()
  const bob = signer()
  const aliceProxy = await signerWithInternalContentKey(alice, aliceContent)
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const contentPubkey = await aliceContent.getPublicKey()
  const original = eventFixture('private')
  const [wrapped] = await wrapEvent({
    senderSigner: aliceProxy,
    privateChannelSigner: alice,
    receivers: [bobPubkey],
    event: original,
    _getIykcProofs: noContentKeys
  })
  const router = await decryptPrivateBroadcast(alice, alicePubkey, wrapped.content)
  const imkcTag = router.tags.find(t => t[0] === 'imkc')

  assert.equal(imkcTag?.[1], contentPubkey)
  assert.equal(isValidContentKeyProof({ ownerPubkey: alicePubkey, contentPubkey, proof: imkcTag?.[2] }), true)
  assert.deepEqual(
    await unwrapEvent({
      receiverSigner: bob,
      privateChannelSigner: alice,
      event: wrapped,
      receiverPubkey: bobPubkey
    }),
    unwrappedFixture(original, alicePubkey)
  )
})

test('unwrapEvent resolves the self receiver content key from imkc when no iykc row is stored', async () => {
  const alice = signer()
  const aliceContent = signer()
  const aliceProxy = await signerWithInternalContentKey(alice, aliceContent)
  const alicePubkey = await alice.getPublicKey()
  const contentPubkey = await aliceContent.getPublicKey()
  const original = eventFixture('note to self')
  const [wrapped] = await wrapEvent({
    senderSigner: aliceProxy,
    privateChannelSigner: alice,
    receivers: [alicePubkey],
    event: original,
    _getIykcProofs: noContentKeys
  })
  const router = await decryptPrivateBroadcast(alice, alicePubkey, wrapped.content)
  const rows = routerJsonlRows(router)

  assert.equal(router.tags.find(t => t[0] === 'imkc')?.[1], contentPubkey)
  assert.deepEqual(rows[1].slice(0, 1), [alicePubkey])
  assert.equal(rows[1].length, 2)
  assert.deepEqual(
    await unwrapEvent({
      receiverSigner: aliceProxy,
      privateChannelSigner: alice,
      event: wrapped,
      receiverPubkey: alicePubkey
    }),
    unwrappedFixture(original, alicePubkey)
  )
})

test('wrapEvent falls back to sender-content when the content-key lookup fails', async () => {
  const alice = signer()
  const aliceContent = signer()
  const bob = signer()
  const aliceProxy = await signerWithInternalContentKey(alice, aliceContent)
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const original = eventFixture('lookup fallback')
  const warnings = []
  const originalWarn = console.warn
  console.warn = (...args) => warnings.push(args)
  try {
    const [wrapped] = await wrapEvent({
      senderSigner: aliceProxy,
      privateChannelSigner: alice,
      receivers: [bobPubkey],
      event: original,
      _getIykcProofs: async () => { throw new Error('content key lookup failed') }
    })
    const router = await decryptPrivateBroadcast(alice, alicePubkey, wrapped.content)
    const rows = routerJsonlRows(router)

    assert.ok(router.tags.find(t => t[0] === 'imkc')?.[1])
    assert.equal(rows[1].length, 2)
    assert.deepEqual(
      await unwrapEvent({
        receiverSigner: bob,
        privateChannelSigner: alice,
        event: wrapped,
        receiverPubkey: bobPubkey
      }),
      unwrappedFixture(original, alicePubkey)
    )
    assert.deepEqual(warnings[0], [
      'private-messenger content-key lookup failed (recipients: 1)',
      'content key lookup failed'
    ])
  } finally {
    console.warn = originalWarn
  }
})

test('wrapEvent uses Double-DH returned own content pubkey for imkc tag', async () => {
  const alice = signer()
  const oldContent = signer()
  const actualContent = signer()
  const bob = signer()
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const actualContentPubkey = await actualContent.getPublicKey()
  const senderSigner = {
    getPublicKey: () => alice.getPublicKey(),
    signEvent: event => alice.signEvent(event),
    nip44Encrypt: (peerPubkey, plaintext) => alice.nip44Encrypt(peerPubkey, plaintext),
    nip44v3Encrypt: (peerPubkey, kind, scope, plaintextB64) => alice.nip44v3Encrypt(peerPubkey, kind, scope, plaintextB64),
    nip44EncryptDoubleDH: (...params) => {
      NsecSigner.setContentSigners(alice, [actualContent])
      return alice.nip44EncryptDoubleDH(...params)
    }
  }
  const [wrapped] = await wrapEvent({
    senderSigner,
    imkcSigner: oldContent,
    privateChannelSigner: alice,
    receivers: [bobPubkey],
    event: eventFixture('private'),
    _getIykcProofs: noContentKeys
  })
  const router = await decryptPrivateBroadcast(alice, alicePubkey, wrapped.content)
  const imkcTag = router.tags.find(t => t[0] === 'imkc')

  assert.equal(imkcTag?.[1], actualContentPubkey)
  assert.equal(isValidContentKeyProof({ ownerPubkey: alicePubkey, contentPubkey: actualContentPubkey, proof: imkcTag?.[2] }), true)
})

test('wrapEvent retries once when sender content key rotates while writing chunks', async () => {
  const alice = signer()
  const oldContent = signer()
  const actualContent = signer()
  const bob = signer()
  const carol = signer()
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const carolPubkey = await carol.getPublicKey()
  const actualContentPubkey = await actualContent.getPublicKey()
  let encryptCalls = 0
  const senderSigner = {
    getPublicKey: () => alice.getPublicKey(),
    signEvent: event => alice.signEvent(event),
    nip44Encrypt: (peerPubkey, plaintext) => alice.nip44Encrypt(peerPubkey, plaintext),
    nip44v3Encrypt: (peerPubkey, kind, scope, plaintextB64) => alice.nip44v3Encrypt(peerPubkey, kind, scope, plaintextB64),
    nip44EncryptDoubleDH: (...params) => {
      encryptCalls++
      NsecSigner.setContentSigners(alice, [encryptCalls === 1 ? oldContent : actualContent])
      return alice.nip44EncryptDoubleDH(...params)
    }
  }
  const original = eventFixture('private after rotation')
  const [wrapped] = await wrapEvent({
    senderSigner,
    imkcSigner: oldContent,
    privateChannelSigner: alice,
    receivers: [bobPubkey, carolPubkey],
    event: original,
    _getIykcProofs: noContentKeys
  })
  const router = await decryptPrivateBroadcast(alice, alicePubkey, wrapped.content)
  const imkcTag = router.tags.find(t => t[0] === 'imkc')

  assert.equal(encryptCalls, 4)
  assert.equal(imkcTag?.[1], actualContentPubkey)
  assert.deepEqual(
    await unwrapEvent({
      receiverSigner: bob,
      privateChannelSigner: alice,
      event: wrapped,
      receiverPubkey: bobPubkey
    }),
    unwrappedFixture(original, alicePubkey)
  )
})

test('unwrapEvent rejects sender imkc keys that do not match the ciphertext', async () => {
  const alice = signer()
  const oldImkc = signer()
  const newImkc = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  NsecSigner.setContentSigners(alice, [oldImkc])
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    imkcSigner: oldImkc,
    receivers: [bobPubkey],
    event: eventFixture('private'),
    _getIykcProofs: noContentKeys
  })
  const channelPubkey = await alice.getPublicKey()
  const router = await decryptPrivateBroadcast(alice, channelPubkey, wrapped.content)
  const newImkcPubkey = await newImkc.getPublicKey()
  const newImkcProof = parseContentKeyEvent(await makeContentKeyEvent({ userSigner: alice, contentKeySigner: newImkc, createdAt: 7 })).iykcProof
  router.tags = router.tags.map(tag => tag[0] === 'imkc' ? ['imkc', newImkcPubkey, newImkcProof] : tag)
  const tampered = await alice.signEvent({
    kind: PRIVATE_BROADCAST_KIND,
    created_at: wrapped.created_at,
    tags: wrapped.tags,
    content: await encryptPrivateBroadcast(alice, channelPubkey, router)
  })

  await assert.rejects(
    () => unwrapEvent({
      receiverSigner: bob,
      privateChannelSigner: alice,
      event: tampered,
      receiverPubkey: bobPubkey
    }),
    /invalid MAC/
  )
})

test('unwrapEvent rejects sender imkc rows without valid proofs', async () => {
  const alice = signer()
  const imkc = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  NsecSigner.setContentSigners(alice, [imkc])
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    imkcSigner: imkc,
    receivers: [bobPubkey],
    event: eventFixture('private'),
    _getIykcProofs: noContentKeys
  })
  const channelPubkey = await alice.getPublicKey()
  const router = await decryptPrivateBroadcast(alice, channelPubkey, wrapped.content)
  router.tags = router.tags.map(tag => tag[0] === 'imkc' ? ['imkc', tag[1]] : tag)
  const tampered = await alice.signEvent({
    kind: PRIVATE_BROADCAST_KIND,
    created_at: wrapped.created_at,
    tags: wrapped.tags,
    content: await encryptPrivateBroadcast(alice, channelPubkey, router)
  })

  await assert.rejects(
    () => unwrapEvent({
      receiverSigner: bob,
      privateChannelSigner: alice,
      event: tampered,
      receiverPubkey: bobPubkey
    }),
    /INVALID_IMKC_PROOF/
  )
})

test('subscribe emits content key usage for own sent direct messages', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const alice = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const [wrapped] = await wrapEvent({
      senderSigner: alice,
      receivers: [bobPubkey],
      receiverTag: bobPubkey,
      event: eventFixture('private'),
      _getIykcProofs: noContentKeys
    })
    const usages = []
    const delivered = []

    subscribe({
      receiverSigner: alice,
      privateChannelSigner: alice,
      receiverPubkey: await alice.getPublicKey(),
      relays: ['wss://relay.example'],
      onContentKeyUsage: usage => usages.push(usage),
      onEvent: event => delivered.push(event)
    })
    await handlers.onevent(wrapped)

    assert.equal(usages.length, 1)
    assert.equal(usages[0].direction, 'sent')
    assert.equal(usages[0].senderPubkey, await alice.getPublicKey())
    assert.equal(usages[0].receiverPubkey, bobPubkey)
    assert.equal(usages[0].contentKeyPubkey, '')
    assert.equal(delivered.length, 0)
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('subscribe treats watchtower mode as recovery seed storage', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const alice = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const original = eventFixture('watchtower payload')
    const [wrapped] = await wrapEvent({
      senderSigner: alice,
      receivers: [bobPubkey],
      event: original,
      _getIykcProofs: noContentKeys
    })
    const events = []
    const seeds = []

    subscribe({
      receiverSigner: bob,
      privateChannelSigner: alice,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      mode: 'watchtower',
      onEvent: event => events.push(event),
      onSeedEvent: seed => seeds.push(seed)
    })
    await handlers.onevent(wrapped)

    assert.deepEqual(events, [unwrappedFixture(original, await alice.getPublicKey())])
    assert.equal(seeds.length, 1)
    assert.equal(seeds[0].channelPubkey, await alice.getPublicKey())
    assert.ok(seeds[0].router.content)
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('wrapEvent uses receiver content key rows when iykc is advertised', async () => {
  const alice = signer()
  const bob = signer()
  const bobContent = signer()
  const alicePubkey = await alice.getPublicKey()
  const bobPubkey = await bob.getPublicKey()
  const contentKeyEvent = await makeContentKeyEvent({ userSigner: bob, contentKeySigner: bobContent, createdAt: 7 })
  const contentKey = parseContentKeyEvent(contentKeyEvent)
  const original = eventFixture('private')
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [bobPubkey],
    event: original,
    _getIykcProofs: async () => ({
      [bobPubkey]: contentKey
    })
  })
  const router = await decryptPrivateBroadcast(alice, alicePubkey, wrapped.content)
  const line = routerRecipientRows(router)[0]

  assert.deepEqual(line.slice(0, 1), [bobPubkey])
  assert.deepEqual(line.slice(2), [contentKey.iykcPubkey, contentKey.iykcProof])
  await assert.rejects(
    () => unwrapEvent({ receiverSigner: bob, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }),
    /RECEIVER_CONTENT_KEY_REQUIRED/
  )
  NsecSigner.setContentSigners(bob, [bobContent])
  await assert.rejects(
    () => bob.nip44DecryptDoubleDH(alicePubkey, ROUTER_KIND, '', line[1], router.tags.find(t => t[0] === 'imkc')?.[1] || '', contentKey.iykcPubkey),
    /scope mismatch/
  )
  assert.deepEqual(await unwrapEvent({ receiverSigner: bob, iykcSigner: bobContent, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }), unwrappedFixture(original, alicePubkey))
})

test('unwrapEvent can decrypt iykc rows through receiverSigner without direct content signer access', async () => {
  const alice = signer()
  const bob = signer()
  const bobContent = signer()
  const bobProxy = await signerWithInternalContentKey(bob, bobContent)
  const bobPubkey = await bob.getPublicKey()
  const contentKeyEvent = await makeContentKeyEvent({ userSigner: bob, contentKeySigner: bobContent, createdAt: 7 })
  const contentKey = parseContentKeyEvent(contentKeyEvent)
  const original = eventFixture('private')
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [bobPubkey],
    event: original,
    _getIykcProofs: async () => ({
      [bobPubkey]: contentKey
    })
  })

  assert.deepEqual(
    await unwrapEvent({
      receiverSigner: bobProxy,
      privateChannelSigner: alice,
      event: wrapped,
      receiverPubkey: bobPubkey
    }),
    unwrappedFixture(original, await alice.getPublicKey())
  )
})

test('unwrapEvent lets receiverSigner resolve older iykc when current content signer differs', async () => {
  const alice = signer()
  const bob = signer()
  const bobOldContent = signer()
  const bobLatestContent = signer()
  const bobProxy = await signerWithInternalContentKey(bob, bobOldContent)
  const bobPubkey = await bob.getPublicKey()
  const oldContentKey = parseContentKeyEvent(await makeContentKeyEvent({ userSigner: bob, contentKeySigner: bobOldContent, createdAt: 7 }))
  const original = eventFixture('older key private')
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [bobPubkey],
    event: original,
    _getIykcProofs: async () => ({
      [bobPubkey]: oldContentKey
    })
  })

  assert.deepEqual(
    await unwrapEvent({
      receiverSigner: bobProxy,
      iykcSigner: bobLatestContent,
      privateChannelSigner: alice,
      event: wrapped,
      receiverPubkey: bobPubkey
    }),
    unwrappedFixture(original, await alice.getPublicKey())
  )
})

test('wrapEvent accepts explicit receiver content keys with valid proofs', async () => {
  const alice = signer()
  const bob = signer()
  const bobContent = signer()
  const bobPubkey = await bob.getPublicKey()
  const contentKey = parseContentKeyEvent(await makeContentKeyEvent({ userSigner: bob, contentKeySigner: bobContent, createdAt: 7 }))
  const original = eventFixture('private')
  NsecSigner.setContentSigners(bob, [bobContent])
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [[bobPubkey, contentKey.iykcPubkey, contentKey.iykcProof]],
    event: original,
    _getIykcProofs: noContentKeys
  })
  const router = await decryptPrivateBroadcast(alice, await alice.getPublicKey(), wrapped.content)
  const line = routerRecipientRows(router)[0]

  assert.equal(line.length, 4)
  assert.deepEqual(await unwrapEvent({ receiverSigner: bob, iykcSigner: bobContent, privateChannelSigner: alice, event: wrapped, receiverPubkey: bobPubkey }), unwrappedFixture(original, await alice.getPublicKey()))
})

test('wrapEvent rejects explicit receiver content keys without valid proofs', async () => {
  const alice = signer()
  const bob = signer()
  const bobContent = signer()
  const bobPubkey = await bob.getPublicKey()
  const bobContentPubkey = await bobContent.getPublicKey()

  await assert.rejects(
    () => wrapEvent({
      senderSigner: alice,
      receivers: [[bobPubkey, bobContentPubkey]],
      event: eventFixture('private'),
      _getIykcProofs: noContentKeys
    }),
    /INVALID_IYKC_PROOF/
  )
})

test('unwrapEvent rejects receiver iykc rows without valid proofs', async () => {
  const alice = signer()
  const bob = signer()
  const bobContent = signer()
  const bobPubkey = await bob.getPublicKey()
  const contentKey = parseContentKeyEvent(await makeContentKeyEvent({ userSigner: bob, contentKeySigner: bobContent, createdAt: 7 }))
  const original = eventFixture('private')
  const [wrapped] = await wrapEvent({
    senderSigner: alice,
    receivers: [[bobPubkey, contentKey.iykcPubkey, contentKey.iykcProof]],
    event: original,
    _getIykcProofs: noContentKeys
  })
  const channelPubkey = await alice.getPublicKey()
  const router = await decryptPrivateBroadcast(alice, channelPubkey, wrapped.content)
  const rows = routerJsonlRows(router)
  const [receiverPubkey, ciphertext, iykcPubkey] = rows.find(row => row.length !== 1)
  router.content = Buffer.from(`${JSON.stringify(rows[0])}\n${JSON.stringify([receiverPubkey, ciphertext, iykcPubkey, '7:bad'])}\n`).toString('base64')
  const tampered = await alice.signEvent({
    kind: PRIVATE_BROADCAST_KIND,
    created_at: wrapped.created_at,
    tags: wrapped.tags,
    content: await encryptPrivateBroadcast(alice, channelPubkey, router)
  })

  await assert.rejects(
    () => unwrapEvent({ receiverSigner: bob, iykcSigner: bobContent, privateChannelSigner: alice, event: tampered, receiverPubkey: bobPubkey }),
    /INVALID_IYKC_PROOF/
  )
})

test('subscribe only emits receiver content key usage after iykc proof validation', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const alice = signer()
    const bob = signer()
    const bobContent = signer()
    const bobPubkey = await bob.getPublicKey()
    const contentKey = parseContentKeyEvent(await makeContentKeyEvent({ userSigner: bob, contentKeySigner: bobContent, createdAt: 7 }))
    const [wrapped] = await wrapEvent({
      senderSigner: alice,
      receivers: [[bobPubkey, contentKey.iykcPubkey, contentKey.iykcProof]],
      event: eventFixture('private'),
      _getIykcProofs: noContentKeys
    })
    const channelPubkey = await alice.getPublicKey()
    const router = await decryptPrivateBroadcast(alice, channelPubkey, wrapped.content)
    const rows = routerJsonlRows(router)
    const [receiverPubkey, ciphertext, iykcPubkey] = rows.find(row => row.length !== 1)
    router.content = Buffer.from(`${JSON.stringify(rows[0])}\n${JSON.stringify([receiverPubkey, ciphertext, iykcPubkey, '7:bad'])}\n`).toString('base64')
    const tampered = await alice.signEvent({
      kind: PRIVATE_BROADCAST_KIND,
      created_at: wrapped.created_at,
      tags: wrapped.tags,
      content: await encryptPrivateBroadcast(alice, channelPubkey, router)
    })
    const usages = []
    const errors = []

    subscribe({
      privateChannelSigner: alice,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      onContentKeyUsage: usage => usages.push(usage),
      onError: err => errors.push(err)
    })

    await handlers.onevent(tampered)

    assert.deepEqual(usages, [])
    assert.equal(errors.length, 1)
    assert.equal(errors[0].message, 'INVALID_IYKC_PROOF')
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('wrapEvent chunks large jsonl without oversize events and unwraps reassembled bytes', async () => {
  const alice = signer()
  const imkc = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const imkcPubkey = await imkc.getPublicKey()
  const original = eventFixture('x'.repeat(getJsonlChunkByteSize()))
  NsecSigner.setContentSigners(alice, [imkc])
  const wrapped = await wrapEvent({
    senderSigner: alice,
    imkcSigner: imkc,
    receivers: [bobPubkey],
    deletionPubkey: 'd'.repeat(64),
    event: original,
    _getIykcProofs: noContentKeys
  })

  assert.ok(wrapped.length > 1)
  const deletionPubkeys = new Set()
  for (const event of wrapped) {
    assert.ok(new TextEncoder().encode(JSON.stringify(event)).length <= MAX_EVENT_BYTES)
    deletionPubkeys.add(event.tags.find(tag => tag[0] === 's')?.[1])
  }
  assert.deepEqual(deletionPubkeys, new Set(['d'.repeat(64)]))

  const routers = []
  for (const event of wrapped) {
    routers.push(await decryptPrivateBroadcast(alice, await alice.getPublicKey(), event.content))
  }
  assert.equal(routers[0].kind, ROUTER_KIND)
  assert.equal(routers[0].tags.find(t => t[0] === 'p')?.[1], bobPubkey)
  assert.equal(routers[0].tags.find(t => t[0] === 'imkc')?.[1], imkcPubkey)
  assert.ok(routers[0].tags.find(t => t[0] === 'imkc')?.[2])
  assert.equal(routers.length, Number(routers[0].tags.find(t => t[0] === 'c')[2]))
})

test('prepared signed envelopes never yield before the recovery checkpoint succeeds', async () => {
  for (const failure of [null, new Error('seed storage unavailable')]) {
    const alice = signer(); const bob = signer()
    const seed = Promise.withResolvers(); const signed = Promise.withResolvers()
    const channel = new Proxy(alice, {
      get (target, key) {
        if (key === 'signEvent') return async event => { const result = await target.signEvent(event); signed.resolve(); return result }
        const value = Reflect.get(target, key, target)
        return typeof value === 'function' ? value.bind(target) : value
      }
    })
    const stream = wrapEvents({ senderSigner: alice, privateChannelSigner: channel, receivers: [await bob.getPublicKey()], event: eventFixture(), _getIykcProofs: noContentKeys, onPreparedSeed: () => seed.promise })
    let settled = false
    const next = stream.next().finally(() => { settled = true }); next.catch(() => {})
    await signed.promise
    assert.equal(settled, false, 'a signed outer is not publishable until its seeds are persisted')
    if (failure) { seed.reject(failure); await assert.rejects(next, error => error === failure) } else { seed.resolve(); assert.equal((await next).done, false) }
    await stream.return()
    assert.equal(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
  }
})

test('a checkpoint holds every signed fragment and replays identical envelopes without cryptography', async () => {
  const alice = signer(), bob = signer()
  const peer = await bob.getPublicKey()
  let publication
  const options = { senderSigner: alice, privateChannelSigner: alice, receivers: [peer], event: eventFixture('x'.repeat(getJsonlChunkByteSize())), _getIykcProofs: noContentKeys }
  const original = await wrapEvent({ ...options, onPreparedSeed: seed => { publication = structuredClone(seed.publication) } })
  assert.ok(original.length > 1)
  assert.deepEqual(publication.events, original)
  const cannotEncrypt = new Proxy(alice, {
    get: (target, key) => {
      if (['signEvent', 'nip44v3Encrypt', 'nip44EncryptDoubleDH'].includes(key)) return () => assert.fail('Replay must reuse the signed envelope')
      const value = Reflect.get(target, key, target)
      return typeof value === 'function' ? value.bind(target) : value
    }
  })
  const pluralReplay = await wrapEvent({ ...options, senderSigner: cannotEncrypt, privateChannelSigner: cannotEncrypt, preparedPublications: [publication] })
  assert.deepEqual(pluralReplay, original)
  await assert.rejects(wrapEvent({ ...options, preparedPublication: publication }), { code: 'LEGACY_PREPARED_PUBLICATION' })
  await assert.rejects(wrapEvent({ ...options, preparedPublications: [] }), { code: 'INVALID_PREPARED_PUBLICATIONS' })
  await assert.rejects(wrapEvent({ ...options, event: eventFixture('a different message'), preparedPublications: [publication] }), { code: 'INVALID_PREPARED_PUBLICATION' })
})

test('wrapEvents cleans temporary chunks when the stream is stopped early', async () => {
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const original = eventFixture('x'.repeat(getJsonlChunkByteSize()))
  const stream = wrapEvents({ senderSigner: alice, receivers: [bobPubkey], event: original, _getIykcProofs: noContentKeys })

  const first = await stream.next()
  assert.equal(first.done, false)
  assert.notEqual(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)

  await stream.return()

  assert.equal(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
})

test('wrapEvents uses a caller-supplied temporary storage area', async () => {
  const alice = signer()
  const bob = signer()
  const bobPubkey = await bob.getPublicKey()
  const original = eventFixture('x'.repeat(getJsonlChunkByteSize()))
  const stream = wrapEvents({
    senderSigner: alice,
    receivers: [bobPubkey],
    event: original,
    temporaryStorageArea: globalThis.localStorage,
    _getIykcProofs: noContentKeys
  })

  await stream.next()

  assert.notEqual(globalThis.localStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
  assert.equal(globalThis.sessionStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)

  await stream.return()

  assert.equal(globalThis.localStorage.getItem(TEMPORARY_STORAGE_KEYS_KEY), null)
})

test('subscribe buffers out-of-order chunks and unwraps when the missing chunk arrives', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const alice = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const original = eventFixture('x'.repeat(getJsonlChunkByteSize()))
    const wrapped = await wrapEvent({ senderSigner: alice, receivers: [bobPubkey], event: original, _getIykcProofs: noContentKeys })
    const events = []
    const chunks = []

    assert.ok(wrapped.length > 1)
    subscribe({
      receiverSigner: bob,
      privateChannelSigner: alice,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      onChunk: chunk => chunks.push(chunk),
      onEvent: event => events.push(event),
      _getIykcProofs: noContentKeys
    })

    for (const event of wrapped.slice(1)) await handlers.onevent(event)

    assert.equal(events.length, 0)
    assert.ok(chunks.at(-1).missing.includes(0))

    await handlers.onevent(wrapped[0])

    assert.deepEqual(events, [unwrappedFixture(original, await alice.getPublicKey())])
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('subscribe drops invalid signed inner events and emits an error', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const alice = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const signed = finalizeEvent({ kind: 9002, created_at: 2, tags: [], content: 'signed' }, generateSecretKey())
    const [wrapped] = await wrapEvent({
      senderSigner: alice,
      receivers: [bobPubkey],
      event: { ...signed, content: 'tampered' },
      _getIykcProofs: noContentKeys
    })
    const events = []
    const errors = []

    subscribe({
      receiverSigner: bob,
      privateChannelSigner: alice,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      onEvent: event => events.push(event),
      onError: err => errors.push(err),
      _getIykcProofs: noContentKeys
    })

    await handlers.onevent(wrapped)
    await handlers.onevent(wrapped)

    assert.equal(events.length, 0)
    assert.equal(errors.length, 1)
    assert.equal(errors[0].message, 'INVALID_SIGNED_INNER_EVENT')
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('subscribe forgets ignored groups after their ttl', async () => {
  const originalSubscribeMany = pool.subscribeMany
  const originalNow = Date.now
  let handlers = null
  let now = 1000
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }
  Date.now = () => now

  try {
    const alice = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const signed = finalizeEvent({ kind: 9002, created_at: 2, tags: [], content: 'signed' }, generateSecretKey())
    const [wrapped] = await wrapEvent({
      senderSigner: alice,
      receivers: [bobPubkey],
      event: { ...signed, content: 'tampered' },
      _getIykcProofs: noContentKeys
    })
    const errors = []

    subscribe({
      receiverSigner: bob,
      privateChannelSigner: alice,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      ignoredGroupTtlMs: 5,
      onError: err => errors.push(err),
      _getIykcProofs: noContentKeys
    })

    await handlers.onevent(wrapped)
    now += 4
    await handlers.onevent(wrapped)
    now += 2
    await handlers.onevent(wrapped)

    assert.equal(errors.length, 2)
    assert.equal(errors[0].message, 'INVALID_SIGNED_INNER_EVENT')
    assert.equal(errors[1].message, 'INVALID_SIGNED_INNER_EVENT')
  } finally {
    Date.now = originalNow
    pool.subscribeMany = originalSubscribeMany
  }
})

test('subscribe evicts old ignored groups when the tombstone cache is full', async () => {
  const originalSubscribeMany = pool.subscribeMany
  let handlers = null
  pool.subscribeMany = (_relays, _filter, nextHandlers) => {
    handlers = nextHandlers
    return { close: () => {} }
  }

  try {
    const alice = signer()
    const bob = signer()
    const bobPubkey = await bob.getPublicKey()
    const signedA = finalizeEvent({ kind: 9002, created_at: 2, tags: [], content: 'a' }, generateSecretKey())
    const signedB = finalizeEvent({ kind: 9002, created_at: 3, tags: [], content: 'b' }, generateSecretKey())
    const [wrappedA] = await wrapEvent({
      senderSigner: alice,
      receivers: [bobPubkey],
      event: { ...signedA, content: 'tampered-a' },
      _getIykcProofs: noContentKeys
    })
    const [wrappedB] = await wrapEvent({
      senderSigner: alice,
      receivers: [bobPubkey],
      event: { ...signedB, content: 'tampered-b' },
      _getIykcProofs: noContentKeys
    })
    const errors = []

    subscribe({
      receiverSigner: bob,
      privateChannelSigner: alice,
      receiverPubkey: bobPubkey,
      relays: ['wss://relay.example'],
      ignoredGroupMaxEntries: 1,
      onError: err => errors.push(err),
      _getIykcProofs: noContentKeys
    })

    await handlers.onevent(wrappedA)
    await handlers.onevent(wrappedA)
    await handlers.onevent(wrappedB)
    await handlers.onevent(wrappedA)

    assert.equal(errors.length, 3)
    assert.ok(errors.every(err => err.message === 'INVALID_SIGNED_INNER_EVENT'))
  } finally {
    pool.subscribeMany = originalSubscribeMany
  }
})

test('received chunk store purges stale incomplete groups', async () => {
  const originalNow = Date.now
  const indexedDB = new IDBFactory()
  let now = 1000
  Date.now = () => now

  try {
    const store = createReceivedChunkStore({
      prefix: 'test:received-chunks',
      indexedDB,
      ttlMs: 5
    })
    const meta = await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'router',
      index: 1,
      total: 2,
      contentBytes: encoder.encode('abc')
    })

    assert.equal((await store.status(meta)).received, 1)

    now += 6
    await store.cleanupStale()

    assert.deepEqual(await store.status('channel:router'), { received: 0, missing: [] })
  } finally {
    Date.now = originalNow
  }
})

test('received chunk store does not revive an expired partial group', async () => {
  const originalNow = Date.now
  const indexedDB = new IDBFactory()
  let now = 1000
  Date.now = () => now

  try {
    const store = createReceivedChunkStore({
      prefix: 'test:received-chunks:expired-arrival',
      indexedDB,
      ttlMs: 5
    })
    await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'router',
      index: 0,
      total: 2,
      contentBytes: encoder.encode('old')
    })

    now += 6
    const meta = await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'router',
      index: 1,
      total: 2,
      contentBytes: encoder.encode('new')
    })

    assert.deepEqual(await store.status(meta), { received: 1, missing: [0] })
  } finally {
    Date.now = originalNow
  }
})

test('received chunk groups retain the TTL chosen by their original caller', async () => {
  const originalNow = Date.now
  const indexedDB = new IDBFactory()
  let now = 1000
  Date.now = () => now

  try {
    const firstStore = createReceivedChunkStore({
      prefix: 'test:received-chunks:caller-ttl',
      indexedDB,
      ttlMs: 100
    })
    await firstStore.put({
      channelPubkey: 'channel',
      routerPubkey: 'router',
      index: 0,
      total: 2,
      contentBytes: encoder.encode('kept')
    })
    firstStore.close()

    const secondStore = createReceivedChunkStore({
      prefix: 'test:received-chunks:caller-ttl',
      indexedDB,
      ttlMs: 5
    })
    now += 6
    await secondStore.cleanupStale(now)
    assert.equal((await secondStore.status('channel:router')).received, 1)

    now += 100
    await secondStore.cleanupStale(now)
    assert.deepEqual(await secondStore.status('channel:router'), { received: 0, missing: [] })
    secondStore.close()
  } finally {
    Date.now = originalNow
  }
})

test('received chunk groups use per-group TTL overrides without changing existing groups', async () => {
  const originalNow = Date.now
  const indexedDB = new IDBFactory()
  let now = 1000
  Date.now = () => now

  try {
    const store = createReceivedChunkStore({
      prefix: 'test:received-chunks:per-group-ttl',
      indexedDB,
      ttlMs: 1000
    })
    await store.put({
      channelPubkey: 'short',
      routerPubkey: 'router',
      index: 0,
      total: 2,
      contentBytes: encoder.encode('short'),
      ttlMs: 5
    })
    await store.put({
      channelPubkey: 'long',
      routerPubkey: 'router',
      index: 0,
      total: 3,
      contentBytes: encoder.encode('long'),
      ttlMs: 100
    })

    now += 6
    await store.put({
      channelPubkey: 'long',
      routerPubkey: 'router',
      index: 1,
      total: 3,
      contentBytes: encoder.encode('still long'),
      ttlMs: 5
    })
    await store.cleanupStale(now)
    assert.deepEqual(await store.status('short:router'), { received: 0, missing: [] })
    assert.equal((await store.status('long:router')).received, 2)

    now += 100
    await store.cleanupStale(now)
    assert.deepEqual(await store.status('long:router'), { received: 0, missing: [] })
    store.close()
  } finally {
    Date.now = originalNow
  }
})

test('received chunk store evicts the least-recently-used group atomically', async () => {
  const originalNow = Date.now
  const indexedDB = new IDBFactory()
  let now = 1000
  Date.now = () => now

  try {
    const store = createReceivedChunkStore({
      prefix: 'test:received-chunks:lru',
      indexedDB,
      maxBytes: 6
    })
    await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'recent',
      index: 0,
      total: 1,
      contentBytes: new Uint8Array([1, 2])
    })
    now++
    await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'old',
      index: 0,
      total: 2,
      contentBytes: new Uint8Array([3])
    })
    await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'old',
      index: 1,
      total: 2,
      contentBytes: new Uint8Array([4])
    })

    // A duplicate does not consume bytes, but does make the group recent.
    now++
    await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'recent',
      index: 0,
      total: 1,
      contentBytes: new Uint8Array([1, 2])
    })
    now++
    await store.put({
      channelPubkey: 'channel',
      routerPubkey: 'incoming',
      index: 0,
      total: 1,
      contentBytes: new Uint8Array([5, 6, 7, 8])
    })

    assert.deepEqual(await store.status('channel:old'), { received: 0, missing: [] })
    assert.equal((await store.status('channel:recent')).received, 1)
    assert.equal((await store.status('channel:incoming')).received, 1)
  } finally {
    Date.now = originalNow
  }
})

test('received chunk store rejects a group that cannot fit without evicting unrelated data', async () => {
  const store = createReceivedChunkStore({
    prefix: 'test:received-chunks:too-large',
    indexedDB: new IDBFactory(),
    maxBytes: 3
  })
  await store.put({
    channelPubkey: 'channel',
    routerPubkey: 'kept',
    index: 0,
    total: 1,
    contentBytes: new Uint8Array([1, 2])
  })

  await assert.rejects(store.put({
    channelPubkey: 'channel',
    routerPubkey: 'too-large',
    index: 0,
    total: 1,
    contentBytes: new Uint8Array([3, 4, 5, 6])
  }), /RECEIVED_CHUNK_GROUP_TOO_LARGE/)

  assert.equal((await store.status('channel:kept')).received, 1)
  assert.deepEqual(await store.status('channel:too-large'), { received: 0, missing: [] })
})

test('received chunk store resumes incremental parsing after reload', async () => {
  const indexedDB = new IDBFactory()
  const line = `${JSON.stringify(['alice', 'ciphertext'])}\n`
  const first = line.slice(0, 12)
  const second = line.slice(12)
  const firstStore = createReceivedChunkStore({
    prefix: 'test:received-chunks:reload',
    indexedDB
  })
  const lines = []

  await firstStore.put({
    channelPubkey: 'channel',
    routerPubkey: 'router',
    index: 0,
    total: 2,
    contentBytes: encoder.encode(first)
  })

  const firstDrain = await firstStore.drainAvailable('channel:router', { onLine: line => lines.push(line) })

  assert.equal(firstDrain.complete, false)
  assert.equal(firstDrain.meta.nextIndex, 1)
  assert.equal(firstDrain.meta.carry, first)
  assert.deepEqual(lines, [])

  const secondStore = createReceivedChunkStore({
    prefix: 'test:received-chunks:reload',
    indexedDB
  })
  await secondStore.put({
    channelPubkey: 'channel',
    routerPubkey: 'router',
    index: 1,
    total: 2,
    contentBytes: encoder.encode(second)
  })

  const secondDrain = await secondStore.drainAvailable('channel:router', { onLine: line => lines.push(line) })

  assert.equal(secondDrain.complete, true)
  assert.deepEqual(lines, [line.trim()])
})

test('channel roundtrip preserves forwarded rumor authors and verifies supplied IDs', async () => {
  const sender = signer()
  const receiver = signer()
  const author = await receiver.getPublicKey()
  const original = { ...eventFixture('a quote attributed to the receiver'), pubkey: author }
  original.id = getEventHash(original)
  const args = { senderSigner: sender, receivers: [author], _getIykcProofs: noContentKeys }
  const [outer] = await wrapEvent({ ...args, event: original })
  const result = await unwrapEvent({ receiverSigner: receiver, privateChannelSigner: sender, event: outer, receiverPubkey: author })
  assert.deepEqual(result, original)
  const [bad] = await wrapEvent({ ...args, event: { ...original, id: 'f'.repeat(64) } })
  await assert.rejects(unwrapEvent({ receiverSigner: receiver, privateChannelSigner: sender, event: bad, receiverPubkey: author }), /INVALID_RUMOR_ID/)
  let metadata
  await fetch({
    receiverSigner: receiver, privateChannelSigner: sender, receiverPubkey: author, relays: ['wss://example.test'],
    _getEvents: async () => ({ result: [{ event: outer }] }),
    onEvent: (event, outer, meta) => { metadata = meta }
  })
  assert.equal(metadata.senderPubkey, await sender.getPublicKey())
  assert.equal(metadata.provenance, 'hearsay')
})

test('a rejected delivery can replay the complete chunk group', async () => {
  const sender = signer()
  const receiver = signer()
  const receiverPubkey = await receiver.getPublicKey()
  const original = eventFixture('large'.repeat(12000))
  const outers = await wrapEvent({ senderSigner: sender, receivers: [receiverPubkey], event: original, _getIykcProofs: noContentKeys })
  let received = 0
  let fail = true
  const options = {
    receiverSigner: receiver, privateChannelSigner: sender, receiverPubkey, receivedChunkScope: 'replay', relays: ['wss://example.test'],
    _getEvents: async () => ({ result: outers.map(event => ({ event })) }),
    onEvent: () => { if (fail) throw new Error('SAVE_FAILED'); received++ }, onError: error => { throw error }
  }
  await assert.rejects(fetch(options), /SAVE_FAILED/)
  fail = false
  await fetch(options)
  assert.equal(received, 1)
})

test('recovery fetch rejects incomplete relay reports and observes cancellation', async () => {
  const controller = new AbortController()
  const options = { relays: ['wss://example.test'], onError: error => { throw error }, _getEvents: async () => ({ result: [], errors: [], relays: [{ relay: 'wss://example.test', status: 'timeout' }] }) }
  await assert.rejects(fetch(options), /PRIVATE_CHANNEL_FETCH_INCOMPLETE/)
  controller.abort()
  await assert.rejects(fetch({ ...options, signal: controller.signal }), error => error.name === 'AbortError')
})

test('incomplete fetch diagnoses status-only failures without inventing native causes', async t => {
  for (const status of ['timeout', 'closed', 'cutoff', 'error']) {
    await t.test(status, async () => {
      await assert.rejects(fetch({
        relays: ['wss://healthy.test', 'wss://failed.test'], privateChannelPubkeys: ['channel'], receiverPubkey: 'receiver', since: 10, until: 20,
        _getEvents: async () => ({ result: [], relays: [{ relay: 'wss://healthy.test', status: 'eose' }, { relay: 'wss://failed.test', status }] })
      }), error => {
        assert.ok(error instanceof AggregateError)
        assert.equal(error.code, 'PRIVATE_CHANNEL_FETCH_INCOMPLETE')
        assert.deepEqual(error.errors, [])
        assert.match(error.message, new RegExp(`wss://failed.test \\[${status}\\]`))
        assert.equal(error.relays[0].status, 'eose')
        assert.deepEqual(error.request, { relays: ['wss://healthy.test', 'wss://failed.test'], channelPubkeys: ['channel'], receiverPubkey: 'receiver', since: 10, until: 20, limit: undefined, timeoutMs: 30000 })
        assert.equal(error.receivedEventCount, 0)
        assert.ok(error.elapsedMs >= 0)
        return true
      })
    })
  }
})

test('incomplete fetch keeps relay attribution and native causes after delivering partial results', async () => {
  const sender = signer()
  const receiver = signer()
  const receiverPubkey = await receiver.getPublicKey()
  const original = eventFixture('private payload that must not enter diagnostics')
  const outers = await wrapEvent({ senderSigner: sender, receivers: [receiverPubkey], event: original, _getIykcProofs: noContentKeys })
  const cause = new Error('socket closed')
  const reason = Object.assign(new Error('GET_EVENTS_TIMEOUT', { cause }), { category: 'timeout' })
  const reportOnlyError = new Error('relay closed')
  const orphanError = new Error('admission failed')
  let received = 0
  await assert.rejects(fetch({
    receiverSigner: receiver, privateChannelSigner: sender, receiverPubkey,
    relays: ['wss://healthy.test', 'wss://failed.test', 'wss://closed.test', 'wss://queued.test'],
    onEvent: event => { assert.equal(event.content, original.content); received++ },
    _getEvents: async () => ({
      result: outers.map(event => ({ event, relay: 'wss://healthy.test' })),
      errors: [{ relay: 'wss://failed.test', reason }, { relay: 'wss://queued.test', reason: orphanError }],
      relays: [{ relay: 'wss://healthy.test', status: 'eose' }, { relay: 'wss://failed.test', status: 'timeout', error: reason }, { relay: 'wss://closed.test', status: 'closed', error: reportOnlyError }]
    })
  }), error => {
    assert.equal(received, 1)
    assert.equal(error.receivedEventCount, outers.length)
    assert.deepEqual(error.errors, [reason, orphanError, reportOnlyError])
    assert.equal(error.errors[0].cause, cause)
    assert.equal(error.relayErrors[0].relay, 'wss://failed.test')
    assert.equal(error.relays[1].error, reason)
    assert.match(error.message, /wss:\/\/failed.test \[timeout\]: \[timeout\] GET_EVENTS_TIMEOUT/)
    assert.match(error.message, /wss:\/\/queued.test: admission failed/)
    assert.doesNotMatch(JSON.stringify(error), /private payload/)
    return true
  })
})

test('simultaneous receivers and consumers independently process the same channel chunks', async () => {
  const { createPrivateMessageSession } = await import('../private-message/index.js')
  const a = signer()
  const b = signer()
  const aPubkey = await a.getPublicKey()
  const bPubkey = await b.getPublicKey()
  const channelA = a.withSharedKey(bPubkey, 'dm')
  const channelB = b.withSharedKey(aPubkey, 'dm')
  assert.equal(await channelA.getPublicKey(), await channelB.getPublicKey())
  const original = eventFixture('shared'.repeat(15000))
  const outers = await wrapEvent({ senderSigner: a, privateChannelSigner: channelA, receivers: [aPubkey, bPubkey], event: original, _getIykcProofs: noContentKeys })
  const sessions = [createPrivateMessageSession(), createPrivateMessageSession(), createPrivateMessageSession()]
  const receivers = [a, b, b]
  const got = [[], [], []]
  const errors = [[], [], []]
  const finished = []
  try {
    for (const [index, session] of sessions.entries()) {
      await session.watch({
        channels: [await channelA.getPublicKey()], relays: ['wss://example.test'], receiverSigner: receivers[index], privateChannelSigner: index ? channelB : channelA,
        onMessage: message => got[index].push(message), onError: error => errors[index].push(error),
        _subscribe: options => {
          const done = Promise.withResolvers()
          finished.push(done.promise)
          return subscribe({
            ...options, _liveEventsGenerator: (_filter, relays) => {
              const generator = (async function * () {
                try { for (const event of outers) yield { type: 'event', event } } finally { done.resolve() }
              })()
              generator.ready = Promise.resolve({ relays, errors: [] })
              return generator
            }
          })
        }
      })
    }
    await Promise.all(finished)
    await Promise.all(sessions.map(session => session.unwatch()))
    assert.deepEqual(
      got.map(messages => messages.length),
      [1, 1, 1],
      'each independent consumer should receive the event once'
    )
    for (const [index, messages] of got.entries()) {
      assert.deepEqual(errors[index].map(error => error.message), [])
      assert.equal(messages[0].event.content, original.content)
      assert.equal(messages[0].senderPubkey, aPubkey)
      assert.equal(messages[0].provenance, 'direct')
    }
  } finally { await Promise.all(sessions.map(session => session.unwatch())) }
})

for (const liveOnly of [false, true]) {
  test(`subscription errors retain relay context without mutating shared errors (liveOnly=${liveOnly})`, async () => {
    const sender = signer()
    const receiver = signer()
    const receiverPubkey = await receiver.getPublicKey()
    const original = eventFixture('delivery continues after a transport error')
    const [outer] = await wrapEvent({ senderSigner: sender, receivers: [receiverPubkey], event: original, _getIykcProofs: noContentKeys })
    const cause = new Error('underlying socket failure')
    const native = Object.freeze(Object.assign(new Error('CONNECTION_CLOSED', { cause }), {
      code: 'NATIVE_CODE', category: 'transport', closeCode: 1006, closeReason: '', wasClean: false
    }))
    const errors = []
    const events = []
    const waiting = Promise.withResolvers()
    let aborted = false
    const generator = (_filter, _relays, { signal }) => (async function * () {
      yield { type: 'error', relay: 'wss://first.example', error: native }
      yield { type: 'error', relay: 'wss://second.example', error: native }
      yield { type: 'live-progress', relay: 'wss://second.example' }
      yield { type: 'event', relay: 'wss://second.example', event: outer }
      waiting.resolve()
      await new Promise(resolve => signal.addEventListener('abort', () => { aborted = true; resolve() }, { once: true }))
    })()
    const sub = subscribe({
      receiverSigner: receiver, receiverPubkey, privateChannelSigner: sender,
      relays: ['wss://first.example', 'wss://second.example'], liveOnly,
      _liveEventsGenerator: generator, _eventsFeedGenerator: generator,
      onError: error => errors.push(error), onEvent: event => events.push(event)
    })
    try {
      await waiting.promise
      assert.equal(errors.length, 2)
      assert.deepEqual(errors.map(error => error.relay), ['wss://first.example', 'wss://second.example'])
      for (const error of errors) {
        assert.equal(error.operation, 'private-channel.subscribe')
        for (const key of ['name', 'message', 'code', 'category', 'closeCode', 'closeReason', 'wasClean']) assert.equal(error[key], native[key])
        assert.equal(error.cause, native)
        assert.equal(error.cause.cause, cause)
      }
      assert.equal(native.relay, undefined)
      assert.equal(native.operation, undefined)
      assert.deepEqual(events, [unwrappedFixture(original, await sender.getPublicKey())])
    } finally { await sub.close() }
    assert.equal(aborted, true)
  })
}

test('subscription context preserves aggregates and does not guess a missing relay', async () => {
  const original = Object.freeze(new AggregateError([new Error('nested failure')], 'aggregate failure'))
  const errors = []
  const finished = Promise.withResolvers()
  const sub = subscribe({
    privateChannelSigner: signer(), relays: ['wss://one.example', 'wss://two.example'],
    onError: error => errors.push(error),
    _eventsFeedGenerator: () => (async function * () {
      yield { type: 'error', error: original }
      yield { type: 'error', relay: 'wss://one.example', error: 'non-Error failure' }
      finished.resolve()
    })()
  })
  await finished.promise
  await sub.close()
  assert.ok(errors[0] instanceof AggregateError)
  assert.deepEqual(errors[0].errors, original.errors)
  assert.equal(errors[0].cause, original)
  assert.equal(errors[0].relay, undefined)
  assert.equal(errors[1].relay, 'wss://one.example')
  assert.equal(errors[1].message, 'non-Error failure')
})

test('history pages share fragment assembly and preserve rejection/retry behavior', async () => {
  const sender = signer()
  const receiver = signer()
  const receiverPubkey = await receiver.getPublicKey()
  const original = eventFixture('fragmented history '.repeat(18000))
  const wrapped = await wrapEvent({ senderSigner: sender, receivers: [receiverPubkey], event: original, _getIykcProofs: noContentKeys })
  assert.ok(wrapped.length > 16)
  // Spread fragment timestamps so recovery must traverse several leaves.
  const events = wrapped.map((event, index) => ({ ...event, created_at: index }))
  const calls = []
  let fail = true
  const received = []
  const options = {
    receiverSigner: receiver, privateChannelSigner: sender, receiverPubkey,
    receivedChunkScope: 'paged-fragments', relays: ['wss://history.example'], since: 0, until: events.length,
    _getEvents: async (filter, [relay], options) => {
      calls.push(filter)
      const result = events.filter(event => event.created_at >= filter.since && event.created_at <= filter.until).sort((a, b) => b.created_at - a.created_at).slice(0, filter.limit).map(event => ({ event, relay }))
      result.forEach(({ event }) => options.callback({ type: 'event', event }))
      return { result, relays: [{ relay, status: result.length >= filter.limit ? 'satisfied' : 'eose' }] }
    },
    onEvent: event => { if (fail) throw new Error('SAVE_FAILED'); received.push(event) }
  }
  await assert.rejects(fetchHistory(options), /SAVE_FAILED/)
  fail = false
  const result = await fetchHistory(options)
  assert.deepEqual(received, [unwrappedFixture(original, await sender.getPublicKey())])
  assert.equal(result.receivedEventCount, events.length)
  assert.equal(result.oldestCreatedAt, 0)
  assert.ok(calls.length > 2)
})

test('chunk write failure mid-row removes every written fragment without deleting prepared rows', () => {
  const data = new Map([['libp2r2p:private-channel:prepared:row:0', 'x'.repeat(getJsonlChunkByteSize() * 10)]])
  const temporaryStorage = {
    getItem: key => data.get(key) ?? null,
    setItem: (key, value) => {
      if (data.size >= 6) throw new DOMException('full', 'QuotaExceededError')
      data.set(key, value)
    },
    removeItems: keys => keys.forEach(key => data.delete(key))
  }
  assert.throws(() => writeChunksFromPreparedRows({ id: 'prepared', rowIndexes: [], temporaryStorage }), { name: 'QuotaExceededError' })
  assert.equal(data.size, 1)
  assert.ok(data.has('libp2r2p:private-channel:prepared:row:0'))
})

test('large outgoing messages stream without duplicating prepared payload in session storage', async () => {
  const data = new Map()
  const storage = {
    getItem: key => data.get(key) ?? null,
    removeItem: key => data.delete(key),
    setItem: (key, value) => {
      const usage = [...data].reduce((sum, [k, v]) => sum + k.length + v.length, 0)
      if (usage + key.length + value.length > 5 * 1024 * 1024) throw new DOMException('full', 'QuotaExceededError')
      assert.ok(key === TEMPORARY_STORAGE_KEYS_KEY || key.includes(':row:'), 'no second fragment staging copy')
      data.set(key, value)
    }
  }
  const alice = signer()
  const bob = signer()
  for (let attempt = 0; attempt < 2; attempt++) {
    const stream = wrapEvents({ senderSigner: alice, receivers: [await bob.getPublicKey()], event: eventFixture('x'.repeat(2_000_000)), temporaryStorageArea: storage, _getIykcProofs: noContentKeys })
    const first = await stream.next()
    assert.equal(first.done, false)
    await stream.return()
    assert.equal(data.size, 0)
  }
})

test('subscription done reports explicit close, unexpected completion and native failures without rejecting', async () => {
  const failure = Object.assign(new Error('RELAY_LIVE_BUFFER_FULL'), { code: 'RELAY_LIVE_BUFFER_FULL', relay: 'wss://relay.example', recoverySince: 0, buffer: { stage: 'delivery' } })
  for (const throws of [false, true]) {
    const sub = subscribe({
      privateChannelSigner: signer(), relays: ['wss://relay.example'],
      onError: () => { throw new Error('callback failed') },
      _eventsFeedGenerator: () => (async function * () { if (throws) throw failure })()
    })
    const result = await sub.done
    assert.equal(result.status, throws ? 'failed' : 'ended')
    if (throws) {
      assert.equal(result.error.cause, failure)
      assert.equal(result.error.recoverySince, 0)
      assert.equal(result.error.buffer.stage, 'delivery')
    }
  }
  const started = Promise.withResolvers()
  const sub = subscribe({
    privateChannelSigner: signer(), relays: ['wss://relay.example'],
    _eventsFeedGenerator: (_filter, _relays, { signal }) => (async function * () {
      started.resolve()
      await new Promise(resolve => signal.addEventListener('abort', resolve, { once: true }))
    })()
  })
  await started.promise
  assert.deepEqual(await sub.close(), { status: 'closed' })
  assert.equal(await sub.close(), await sub.done)
})

test('fragment assembly survives a failed subscription and its replacement', async () => {
  const sender = signer()
  const receiver = signer()
  const original = eventFixture('fragment after overflow '.repeat(6000))
  const receiverPubkey = await receiver.getPublicKey()
  const wrapped = await wrapEvent({ senderSigner: sender, receivers: [receiverPubkey], event: original, _getIykcProofs: noContentKeys })
  assert.ok(wrapped.length > 1)
  const events = []
  const base = { receiverSigner: receiver, receiverPubkey, privateChannelSigner: sender, relays: ['wss://relay.example'], receivedChunkScope: 'overflow-fragments', onEvent: event => events.push(event) }
  const first = subscribe({
    ...base, onError: () => {}, _eventsFeedGenerator: () => (async function * () {
      yield { type: 'event', event: wrapped[0] }
      throw Object.assign(new Error('RELAY_LIVE_BUFFER_FULL'), { code: 'RELAY_LIVE_BUFFER_FULL' })
    })()
  })
  assert.equal((await first.done).status, 'failed')
  assert.equal(events.length, 0)
  const second = subscribe({
    ...base, _eventsFeedGenerator: () => (async function * () {
      for (const event of wrapped.slice(1)) yield { type: 'event', event }
    })()
  })
  assert.equal((await second.done).status, 'ended')
  assert.equal(events.length, 1)
  assert.equal(events[0].content, original.content)
})
