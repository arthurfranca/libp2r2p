import { finalizeEvent, getEventHash, isSerializableEvent, isValidEvent } from '../event/index.js'
import { generateSecretKey, getPublicKey } from '../key/index.js'
import { bytesToBase64, base64ToBytes } from '../base64/index.js'
import { hexToBytes } from '../base16/index.js'
import { isValidContentKeyProof, isValidIykcProof, makeContentKeyEventForPubkey, parseContentKeyEvent } from '../content-key/event/index.js'
import { getIykcProofs } from '../content-key/index.js'
import { ValidationError } from '../error/index.js'
import { decryptionError, isDeferredDecryptionError } from './helpers/decryption-error.js'
import { normalizeRumor, deliveryInfo } from './helpers/rumor.js'
import { incompleteFetchError } from './helpers/fetch-error.js'
import { readHistory } from './helpers/history.js'
import { subscriptionError } from './helpers/subscription-error.js'
import { createLookupWarningLogger } from './helpers/lookup-warning.js'
import { normalizePreparedPublications } from './helpers/prepared.js'
import * as nip44v3 from '../nip44-v3/index.js'
import { relayPool } from '../relay/index.js'
import { JSONL_CHUNK_BYTES, NYM_CARRIER_CHUNK_CHARS } from './helpers/chunk-size.js'
import {
  cleanupEnvelopeRows,
  decodeChunkLines,
  prepareEnvelopeRows,
  preparedRowIndexesForReceivers,
  readPreparedRow,
  receiverPubkeys,
  receiverPubkeysWithoutContentKeys,
  preparedChunkCount,
  preparedChunks
} from './helpers/chunks.js'
import { EXPIRATION_SECONDS, MAX_EVENT_BYTES, NYM_CARRIER_KIND, PRIVATE_BROADCAST_KIND, ROUTER_KIND } from './constants/index.js'
import { eventByteLength, hasImkcTag, isRouterSeedable, makeNymCarrierEvent, makeRouterEvent, nowSeconds, readChunkTag, readFileChunkIndex, readIdTag, readImkcProof, readImkcTag, readReceiverTag, readSenderTag } from './helpers/event.js'
import { createReceivedChunkStore, DEFAULT_RECEIVED_CHUNK_MAX_BYTES, DEFAULT_RECEIVED_CHUNK_TTL_MS } from './services/received-chunks.js'

export { EXPIRATION_SECONDS, MAX_EVENT_BYTES, NYM_CARRIER_KIND, PRIVATE_BROADCAST_KIND, ROUTER_KIND } from './constants/index.js'
export { isRouterSeedable } from './helpers/event.js'

const DEFAULT_IGNORED_GROUP_TTL_MS = 30 * 60 * 1000
const DEFAULT_IGNORED_GROUP_MAX_ENTRIES = 5000
const HEX_SECKEY = /^[0-9a-f]{64}$/i
const HEX_PUBKEY = /^[0-9a-f]{64}$/i
const encoder = new TextEncoder()
const decoder = new TextDecoder()
const warnLookupFailure = createLookupWarningLogger()
const NIP44_V3_SCOPE = ''

const sendToRelays = (event, relays, options) => relayPool.sendEvent(event, relays, options)
const getEvents = (...args) => relayPool.getEvents(...args)
const getLiveEventsGenerator = (...args) => relayPool.getLiveEventsGenerator(...args)
const getEventsFeedGenerator = (...args) => relayPool.getEventsFeedGenerator(...args)

function uniq (values) {
  return [...new Set((values || []).filter(Boolean))]
}

function normalizeDeletionPubkey (deletionPubkey) {
  if (deletionPubkey === undefined) return undefined
  if (typeof deletionPubkey !== 'string' || !HEX_PUBKEY.test(deletionPubkey)) {
    throw new ValidationError('INVALID_DELETION_PUBKEY')
  }
  return deletionPubkey.toLowerCase()
}

function privateBroadcastTags ({ deletionPubkey, createdAt, expirationSeconds }) {
  return [
    ...(deletionPubkey ? [['s', deletionPubkey]] : []),
    ['expiration', String(createdAt + expirationSeconds)]
  ]
}

export function getJsonlChunkByteSize () {
  return JSONL_CHUNK_BYTES
}

export function getNymCarrierChunkSize () {
  return NYM_CARRIER_CHUNK_CHARS
}

function textToBase64 (text) {
  return bytesToBase64(encoder.encode(text))
}

function base64ToText (b64) {
  return decoder.decode(base64ToBytes(b64))
}

async function nip44v3EncryptText (signer, peerPubkey, kind, plaintext) {
  return signer.nip44v3Encrypt(peerPubkey, kind, NIP44_V3_SCOPE, textToBase64(plaintext))
}

async function nip44v3DecryptText (signer, peerPubkey, kind, ciphertext) {
  return base64ToText(await signer.nip44v3Decrypt(peerPubkey, kind, NIP44_V3_SCOPE, ciphertext))
}

function doesModeStoreRecoverySeeds (mode) {
  return mode === 'seeder' || mode === 'watchtower'
}

async function makeImkcProof ({ senderSigner, senderPubkey, imkcPubkey }) {
  const event = await makeContentKeyEventForPubkey({ userSigner: senderSigner, contentPubkey: imkcPubkey })
  const parsed = parseContentKeyEvent(event)
  if (
    event.pubkey !== senderPubkey ||
    parsed?.iykcPubkey !== imkcPubkey ||
    !isValidContentKeyProof({ ownerPubkey: senderPubkey, contentPubkey: imkcPubkey, proof: parsed?.iykcProof })
  ) throw new ValidationError('INVALID_IMKC_PROOF')
  return parsed.iykcProof
}

async function prepareRoutedMessage ({ senderSigner, imkcSigner, privateChannelSigner = senderSigner, privateChannelReaderPubkey, receivers, event, temporaryStorageArea, _getIykcProofs = getIykcProofs }) {
  if (!senderSigner?.getPublicKey) throw new ValidationError('SENDER_SIGNER_REQUIRED')
  if (!senderSigner?.nip44EncryptDoubleDH && !senderSigner?.nip44v3Encrypt) throw new ValidationError('SIGNER_NIP44V3_ENCRYPT_UNSUPPORTED')
  if (!privateChannelSigner?.getPublicKey || !privateChannelSigner?.nip44v3Encrypt || !privateChannelSigner?.signEvent) throw new ValidationError('PRIVATE_CHANNEL_SIGNER_REQUIRED')
  if (!Array.isArray(receivers) || !receivers.length) throw new ValidationError('NO_RECEIVERS')

  const senderPubkey = await senderSigner.getPublicKey()
  const useDoubleDh = typeof senderSigner.nip44EncryptDoubleDH === 'function'
  const channelPubkey = await privateChannelSigner.getPublicKey()
  const channelReaderPubkey = privateChannelReaderPubkey || channelPubkey
  let receiverContentKeys = {}
  if (useDoubleDh) {
    const receiversWithoutContentKeys = receiverPubkeysWithoutContentKeys(receivers)
    try {
      receiverContentKeys = await _getIykcProofs(receiversWithoutContentKeys) || {}
    } catch (error) {
      // Content-key discovery is best-effort; without a proof the row still
      // works in sender-content mode instead of failing the send. Keep
      // failures visible without logging on every message during an outage.
      warnLookupFailure(error, `recipients: ${receiversWithoutContentKeys.length}`)
      receiverContentKeys = {}
    }
  }
  const preparedRows = await prepareEnvelopeRows({
    senderSigner,
    imkcSigner: useDoubleDh ? imkcSigner : null,
    receivers,
    receiverContentKeys,
    event,
    rowScope: channelPubkey,
    temporaryStorageArea
  })
  try {
    const imkcPubkey = preparedRows.ownContentPubkey || ''
    const imkcProof = imkcPubkey ? await makeImkcProof({ senderSigner, senderPubkey, imkcPubkey }) : ''
    return {
      senderPubkey,
      channelPubkey,
      channelReaderPubkey,
      preparedRows,
      innerEventId: getEventHash({ ...event, pubkey: event.pubkey || senderPubkey }),
      imkcPubkey,
      imkcProof
    }
  } catch (error) {
    cleanupEnvelopeRows(preparedRows)
    throw error
  }
}

async function validatePreparedPublication ({ privateChannelSigner, senderSigner, event, receivers, preparedPublication }) {
  const channelPubkey = await privateChannelSigner.getPublicKey()
  const innerEventId = getEventHash({ ...event, pubkey: event.pubkey || await senderSigner.getPublicKey() })
  const publicationReceivers = Array.isArray(preparedPublication?.receiverPubkeys)
    ? [...new Set(preparedPublication.receiverPubkeys)]
    : []
  const expected = receivers ? receiverPubkeys(receivers).sort().join(',') : ''
  if (preparedPublication?.innerEventId !== innerEventId || preparedPublication?.channelPubkey !== channelPubkey ||
      !publicationReceivers.length || (receivers && publicationReceivers.slice().sort().join(',') !== expected) ||
      !Array.isArray(preparedPublication.events) || !preparedPublication.events.length || !Array.isArray(preparedPublication.seeds) ||
      preparedPublication.events.some(value => !isValidEvent(value) || value.pubkey !== channelPubkey || value.kind !== PRIVATE_BROADCAST_KIND)) {
    throw new ValidationError('INVALID_PREPARED_PUBLICATION')
  }
  if (preparedPublication.events.some(value => Number(value.tags.find(tag => tag[0] === 'expiration')?.[1]) <= nowSeconds())) {
    throw new ValidationError('PREPARED_PUBLICATION_EXPIRED')
  }
  return publicationReceivers
}

async function * wrapPreparedEvents ({ privateChannelSigner, senderSigner, event, receivers, receiverTag, fileChunkIndex, seedable = true, onPreparedSeed, onPreparedPublication, deletionPubkey, expirationSeconds = EXPIRATION_SECONDS, context, preparedPublication }) {
  if (typeof seedable !== 'boolean') throw new ValidationError('INVALID_SEEDABLE')
  let publication = preparedPublication
  if (publication) {
    await validatePreparedPublication({ privateChannelSigner, senderSigner, event, receivers, preparedPublication: publication })
  } else {
    const routerSeckey = generateSecretKey()
    const routerPubkey = getPublicKey(routerSeckey)
    const receiverPubkeyList = receiverPubkeys(receivers)
    const routerReceiverTag = receiverTag ?? (receiverPubkeyList.length === 1 ? receiverPubkeyList[0] : '')
    const rowIndexes = preparedRowIndexesForReceivers(context.preparedRows, receivers)
    const total = preparedChunkCount(context.preparedRows, rowIndexes)
    const seedRouter = seedable
      ? makeRouterEvent({ pubkey: routerPubkey, senderPubkey: context.senderPubkey, imkcPubkey: context.imkcPubkey, imkcProof: context.imkcProof, receiverPubkey: routerReceiverTag, chunkIndex: 0, chunkTotal: 1, fileChunkIndex, seedable, content: '' })
      : null
    const payloadRow = seedable ? readPreparedRow(context.preparedRows, 0) : ''
    const seeds = seedable
      ? rowIndexes.map(rowIndex => ({ channelPubkey: context.channelPubkey, router: seedRouter, jsonl: `${payloadRow}\n${readPreparedRow(context.preparedRows, rowIndex)}\n` }))
      : []
    const events = []
    let index = 0
    for (const content of preparedChunks(context.preparedRows, rowIndexes)) {
      const router = finalizeEvent(makeRouterEvent({
        pubkey: routerPubkey, senderPubkey: context.senderPubkey, imkcPubkey: context.imkcPubkey,
        imkcProof: context.imkcProof, receiverPubkey: routerReceiverTag, fileChunkIndex, seedable,
        chunkIndex: index++, chunkTotal: total, content
      }), routerSeckey)
      const createdAt = nowSeconds()
      const outer = await privateChannelSigner.signEvent({
        kind: PRIVATE_BROADCAST_KIND, created_at: createdAt,
        tags: privateBroadcastTags({ deletionPubkey, createdAt, expirationSeconds }),
        content: await nip44v3EncryptText(privateChannelSigner, context.channelReaderPubkey, PRIVATE_BROADCAST_KIND, JSON.stringify(router))
      })
      if (eventByteLength(outer) > MAX_EVENT_BYTES) throw new ValidationError('EVENT_TOO_LARGE')
      events.push(outer)
    }
    publication = { innerEventId: context.innerEventId, channelPubkey: context.channelPubkey, receiverPubkeys: receiverPubkeyList, events, seeds }
  }
  onPreparedPublication?.(publication)
  // The callback commits recovery data before any bytes leave this publisher.
  // A session commits its encrypted journal; a direct messenger commits seeds.
  if (seedable && onPreparedSeed) {
    for (const seed of publication.seeds) await onPreparedSeed({ ...seed, publication })
  }
  yield * publication.events
}

// Streaming version of wrapEvent
export async function * wrapEvents ({ senderSigner, imkcSigner, privateChannelSigner = senderSigner, privateChannelReaderPubkey, receivers, receiverTag, fileChunkIndex, seedable = true, onPreparedSeed, onPreparedPublication, deletionPubkey, event, expirationSeconds = EXPIRATION_SECONDS, temporaryStorageArea, _getIykcProofs = getIykcProofs, preparedPublication, preparedPublications }) {
  if (typeof seedable !== 'boolean') throw new ValidationError('INVALID_SEEDABLE')
  const normalizedDeletionPubkey = normalizeDeletionPubkey(deletionPubkey)
  const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
  if (prepared.length > 1) throw new ValidationError('INVALID_PREPARED_PUBLICATIONS')
  const publication = prepared[0]
  const context = publication
    ? null
    : await prepareRoutedMessage({
      senderSigner,
      imkcSigner,
      privateChannelSigner,
      privateChannelReaderPubkey,
      receivers,
      event,
      temporaryStorageArea,
      _getIykcProofs
    })
  try {
    yield * wrapPreparedEvents({ privateChannelSigner, senderSigner, event, receivers, receiverTag, fileChunkIndex, seedable, onPreparedSeed, onPreparedPublication, deletionPubkey: normalizedDeletionPubkey, expirationSeconds, context, preparedPublication: publication })
  } finally {
    if (context) cleanupEnvelopeRows(context.preparedRows)
  }
}

export async function wrapEvent (options) {
  const events = []
  for await (const event of wrapEvents(options)) events.push(event)
  return events
}

export async function * wrapNymEvents ({ nymSigner, privateChannelSigner, privateChannelReaderPubkey, deletionPubkey, event, expirationSeconds = EXPIRATION_SECONDS }) {
  if (!nymSigner?.getPublicKey || !nymSigner?.signEvent) throw new ValidationError('NYM_SIGNER_REQUIRED')
  if (!privateChannelSigner?.getPublicKey || !privateChannelSigner?.nip44v3Encrypt || !privateChannelSigner?.signEvent) throw new ValidationError('PRIVATE_CHANNEL_SIGNER_REQUIRED')
  const normalizedDeletionPubkey = normalizeDeletionPubkey(deletionPubkey)

  const nymPubkey = await nymSigner.getPublicKey()
  const channelPubkey = await privateChannelSigner.getPublicKey()
  const channelReaderPubkey = privateChannelReaderPubkey || channelPubkey
  const wireEvent = hasEventSignature(event)
    ? assertValidSignedInnerEvent(event)
    : wireNymRumor({ ...event, created_at: event?.created_at !== undefined ? event.created_at : nowSeconds() })
  const innerEvent = hasEventSignature(wireEvent) ? wireEvent : normalizeNymRumor(wireEvent, nymPubkey)
  const encoded = bytesToBase64(encoder.encode(JSON.stringify(wireEvent)))
  const total = Math.max(1, Math.ceil(encoded.length / NYM_CARRIER_CHUNK_CHARS))
  const carrierCreatedAt = nowSeconds()

  for (let index = 0; index < total; index++) {
    const carrier = assertValidNymCarrierEvent(await nymSigner.signEvent(makeNymCarrierEvent({
      innerId: innerEvent.id,
      chunkIndex: index,
      chunkTotal: total,
      content: encoded.slice(index * NYM_CARRIER_CHUNK_CHARS, (index + 1) * NYM_CARRIER_CHUNK_CHARS),
      createdAt: carrierCreatedAt
    })))
    const createdAt = nowSeconds()
    const outer = await privateChannelSigner.signEvent({
      kind: PRIVATE_BROADCAST_KIND,
      created_at: createdAt,
      tags: privateBroadcastTags({ deletionPubkey: normalizedDeletionPubkey, createdAt, expirationSeconds }),
      content: await nip44v3EncryptText(privateChannelSigner, channelReaderPubkey, PRIVATE_BROADCAST_KIND, JSON.stringify(carrier))
    })
    if (eventByteLength(outer) > MAX_EVENT_BYTES) throw new ValidationError('EVENT_TOO_LARGE')
    yield outer
  }
}

export async function wrapNymEvent (options) {
  const events = []
  for await (const event of wrapNymEvents(options)) events.push(event)
  return events
}

function joinedRouter (router, content = '') {
  return {
    ...router,
    content,
    tags: router.tags.filter(t => t[0] !== 'c').concat([['c', '0', '1']])
  }
}

function parsePayloadEnvelope (line, index = 0) {
  const record = JSON.parse(line)
  if (!Array.isArray(record) || record.length !== 1 || typeof record[0] !== 'string') throw new ValidationError('INVALID_PAYLOAD_ENVELOPE')
  return { index, type: 'payload', ciphertext: record[0] }
}

function parseRecipientEnvelope (line, index = 0) {
  const record = JSON.parse(line)
  if (!Array.isArray(record) || (record.length !== 2 && record.length !== 4)) throw new ValidationError('INVALID_RECIPIENT_ENVELOPE')
  const [receiverPubkey, ciphertext, iykcPubkey = '', iykcProof = ''] = record
  return { index, receiverPubkey, ciphertext, iykcPubkey, iykcProof }
}

function hasEventSignature (event) {
  return Object.prototype.hasOwnProperty.call(event || {}, 'sig')
}

function assertValidSignedInnerEvent (event) {
  if (!isValidEvent(event)) {
    throw new ValidationError('INVALID_SIGNED_INNER_EVENT')
  }
  return event
}

function normalizeNymRumor (event, pubkey) {
  const normalized = { ...event, pubkey }
  if (!isSerializableEvent(normalized)) throw new ValidationError('INVALID_NYM_RUMOR')
  return { ...normalized, id: getEventHash(normalized) }
}

function wireNymRumor (event = {}) {
  return {
    kind: event.kind,
    tags: event.tags,
    content: event.content,
    created_at: event.created_at
  }
}

function assertValidNymCarrierEvent (carrier) {
  if (!isValidEvent(carrier)) {
    throw new ValidationError('INVALID_NYM_CARRIER')
  }
  if (carrier.kind !== NYM_CARRIER_KIND) throw new ValidationError('INVALID_NYM_CARRIER_KIND')
  if (!readIdTag(carrier)) throw new ValidationError('MISSING_NYM_CARRIER_ID')
  readChunkTag(carrier)
  return carrier
}

function nymCarrierGroupId (carrier) {
  return `nym:${carrier.pubkey}:${readIdTag(carrier)}:${readChunkTag(carrier).total}`
}

function validateNymCarriers (carriers) {
  if (!Array.isArray(carriers) || !carriers.length) throw new ValidationError('NYM_CARRIERS_REQUIRED')
  const chunks = []
  let nymPubkey = ''
  let innerId = ''
  let total = 0

  for (const carrier of carriers) {
    assertValidNymCarrierEvent(carrier)
    const nextInnerId = readIdTag(carrier)
    const { index, total: nextTotal } = readChunkTag(carrier)
    if (!nymPubkey) {
      nymPubkey = carrier.pubkey
      innerId = nextInnerId
      total = nextTotal
    }
    if (carrier.pubkey !== nymPubkey || nextInnerId !== innerId || nextTotal !== total) {
      throw new ValidationError('MISMATCHED_NYM_CARRIER_CHUNKS')
    }
    if (chunks[index] !== undefined) throw new ValidationError('DUPLICATE_NYM_CARRIER_CHUNK')
    chunks[index] = carrier.content
  }

  if (chunks.length !== total) throw new ValidationError('MISSING_NYM_CARRIER_CHUNK')
  for (let index = 0; index < total; index++) {
    if (chunks[index] == null) throw new ValidationError('MISSING_NYM_CARRIER_CHUNK')
  }
  return { nymPubkey, innerId, content: chunks.join('') }
}

export function eventFromNymCarriers (carriers) {
  const { nymPubkey, innerId, content } = validateNymCarriers(carriers)
  let parsed
  try {
    parsed = JSON.parse(decoder.decode(base64ToBytes(content)))
  } catch {
    throw new ValidationError('INVALID_NYM_CARRIER_PAYLOAD')
  }

  if (hasEventSignature(parsed)) {
    const event = assertValidSignedInnerEvent(parsed)
    if (event.id !== innerId) throw new ValidationError('INVALID_NYM_CARRIER_INNER_ID')
    return event
  }

  const event = normalizeNymRumor(parsed, nymPubkey)
  if (event.id !== innerId) throw new ValidationError('INVALID_NYM_CARRIER_INNER_ID')
  return event
}

function assertValidEnvelopeIykcProof (envelope) {
  if (!envelope.iykcPubkey) return
  if (!isValidIykcProof({
    receiverPubkey: envelope.receiverPubkey,
    iykcPubkey: envelope.iykcPubkey,
    iykcProof: envelope.iykcProof
  })) throw new ValidationError('INVALID_IYKC_PROOF')
}

function assertValidRouterImkcProof ({ router, senderPubkey, imkcPubkey, imkcProof }) {
  if (!hasImkcTag(router)) return
  if (!isValidContentKeyProof({
    ownerPubkey: senderPubkey,
    contentPubkey: imkcPubkey,
    proof: imkcProof
  })) throw new ValidationError('INVALID_IMKC_PROOF')
}

function eventFromPayload ({ payloadCiphertext, messageSeckey, senderPubkey }) {
  if (!HEX_SECKEY.test(messageSeckey || '')) throw new ValidationError('INVALID_MESSAGE_SECKEY')
  const messageSecretKey = hexToBytes(messageSeckey)
  const messagePubkey = getPublicKey(messageSecretKey)
  const decrypted = JSON.parse(nip44v3.decrypt(messageSecretKey, messagePubkey, ROUTER_KIND, NIP44_V3_SCOPE, payloadCiphertext))
  if (hasEventSignature(decrypted)) return assertValidSignedInnerEvent(decrypted)
  return normalizeRumor(decrypted, senderPubkey)
}

async function unwrapRecipientEnvelope ({ payloadCiphertext, envelope, receiverSigner, receiverPubkey, senderPubkey, imkcPubkey, rowScope = '' }) {
  if (receiverPubkey && envelope.receiverPubkey !== receiverPubkey) return null
  let messageSeckey
  if (envelope.iykcPubkey || imkcPubkey) {
    if (!receiverSigner?.nip44DecryptDoubleDH) throw new ValidationError('RECEIVER_DOUBLE_DH_UNSUPPORTED')
    if (envelope.iykcPubkey) {
      assertValidEnvelopeIykcProof(envelope)
    }
    // In self-encryption the advertised sender content key is also our own.
    // Rows written without a content-key lookup (useContentKeys: false) carry
    // no iykc pubkey, so hand imkc to the signer as the receiver's own key.
    const ownContentPubkey = envelope.iykcPubkey ||
      (senderPubkey && receiverPubkey && senderPubkey === receiverPubkey ? imkcPubkey : '')
    try {
      messageSeckey = base64ToText(await receiverSigner.nip44DecryptDoubleDH(
        senderPubkey,
        ROUTER_KIND,
        rowScope,
        envelope.ciphertext,
        imkcPubkey,
        ownContentPubkey
      ))
    } catch (cause) {
      throw decryptionError(cause, { stage: 'recipient-envelope', channelPubkey: rowScope, senderPubkey, receiverPubkey, ownContentPubkey, peerContentPubkey: imkcPubkey })
    }
  } else {
    if (!receiverSigner?.nip44v3Decrypt) throw new ValidationError('RECEIVER_SIGNER_NIP44V3_DECRYPT_UNSUPPORTED')
    try {
      messageSeckey = base64ToText(await receiverSigner.nip44v3Decrypt(senderPubkey, ROUTER_KIND, rowScope, envelope.ciphertext))
    } catch (cause) { throw decryptionError(cause, { stage: 'recipient-envelope', channelPubkey: rowScope, senderPubkey, receiverPubkey }) }
  }
  try { return eventFromPayload({ payloadCiphertext, messageSeckey, senderPubkey }) } catch (cause) {
    throw decryptionError(cause, { stage: 'message-payload', channelPubkey: rowScope, senderPubkey, receiverPubkey })
  }
}

export async function unwrapEvent ({ receiverSigner, privateChannelSigner = receiverSigner, privateChannelReaderSigner = privateChannelSigner, privateChannelReaderPubkey, event, receiverPubkey }) {
  if (!event || event.kind !== PRIVATE_BROADCAST_KIND) return null
  if (!receiverSigner?.nip44DecryptDoubleDH && !receiverSigner?.nip44v3Decrypt) throw new ValidationError('RECEIVER_SIGNER_NIP44V3_DECRYPT_UNSUPPORTED')
  const channelReaderSigner = privateChannelReaderSigner || privateChannelSigner
  if (!channelReaderSigner?.nip44v3Decrypt) throw new ValidationError('PRIVATE_CHANNEL_READER_REQUIRED')

  const channelPubkey = event.pubkey || await privateChannelSigner?.getPublicKey?.()
  if (!channelPubkey) throw new ValidationError('PRIVATE_CHANNEL_PUBKEY_REQUIRED')
  const router = await decryptRouter({
    content: event.content,
    channelPubkey,
    channelSigner: privateChannelSigner,
    channelReaderSigner,
    channelReaderPubkey: privateChannelReaderPubkey
  })
  return unwrapRouterEvent({ router, receiverSigner, receiverPubkey, channelPubkey })
}

// Recovery records contain an encrypted recipient row, not the original outer
// signature. Authenticate the control response before invoking this decoder.
export async function unwrapRouterEvent ({ router, receiverSigner, receiverPubkey, channelPubkey }) {
  if (router.kind !== ROUTER_KIND) throw new ValidationError('INVALID_ROUTER_KIND')
  if (receiverPubkey && readReceiverTag(router) && readReceiverTag(router) !== receiverPubkey) return null

  const senderPubkey = readSenderTag(router)
  const imkcPubkey = readImkcTag(router)
  assertValidRouterImkcProof({ router, senderPubkey, imkcPubkey, imkcProof: readImkcProof(router) })
  const lines = decodeChunkLines(router.content)
  if (!lines.length) throw new ValidationError('MISSING_PAYLOAD_ENVELOPE')
  const payload = parsePayloadEnvelope(lines[0], 0)
  for (let index = 1; index < lines.length; index++) {
    const event = await unwrapRecipientEnvelope({
      payloadCiphertext: payload.ciphertext,
      envelope: parseRecipientEnvelope(lines[index], index),
      receiverSigner,
      receiverPubkey,
      senderPubkey,
      imkcPubkey,
      rowScope: channelPubkey
    })
    if (event) return event
  }
  return null
}

function receiverPubkeyFor (receiver) {
  return receiverPubkeys([receiver])[0] || ''
}

function relayReceiverEntries (relayToReceivers) {
  if (!relayToReceivers) return []
  if (relayToReceivers instanceof Map) return [...relayToReceivers.entries()]
  if (typeof relayToReceivers === 'object') return Object.entries(relayToReceivers)
  throw new ValidationError('INVALID_RELAY_RECEIVERS')
}

function groupedRelayReceivers ({ relayToReceivers, receivers }) {
  const entries = relayReceiverEntries(relayToReceivers)
  if (!entries.length) return null

  const receiverByPubkey = new Map()
  const orderedPubkeys = []
  for (const receiver of receivers || []) {
    const pubkey = receiverPubkeyFor(receiver)
    if (!pubkey || receiverByPubkey.has(pubkey)) continue
    receiverByPubkey.set(pubkey, receiver)
    orderedPubkeys.push(pubkey)
  }

  const wanted = new Set(orderedPubkeys)
  const covered = new Set()
  const groupsByKey = new Map()
  for (const [relay, value] of entries) {
    if (!relay) continue
    const pubkeys = uniq(Array.isArray(value) ? value : [value])
    if (!pubkeys.length) continue
    for (const pubkey of pubkeys) {
      if (!wanted.has(pubkey)) throw new ValidationError('RELAY_RECEIVER_NOT_REQUESTED')
      covered.add(pubkey)
    }
    const key = [...pubkeys].sort().join(',')
    if (!groupsByKey.has(key)) {
      const set = new Set(pubkeys)
      groupsByKey.set(key, {
        pubkeys: set,
        relays: []
      })
    }
    groupsByKey.get(key).relays.push(relay)
  }

  if (!groupsByKey.size) throw new ValidationError('NO_RELAYS')
  for (const pubkey of orderedPubkeys) {
    if (!covered.has(pubkey)) throw new ValidationError('RELAY_RECEIVER_MISSING')
  }

  return [...groupsByKey.values()].map(group => ({
    relays: uniq(group.relays),
    receivers: orderedPubkeys
      .filter(pubkey => group.pubkeys.has(pubkey))
      .map(pubkey => receiverByPubkey.get(pubkey))
  }))
}

function relaysFromRelayReceivers (relayToReceivers) {
  return uniq(relayReceiverEntries(relayToReceivers).map(([relay]) => relay))
}

function withRecoveryRelays (relays, recoveryRelays) {
  return uniq([...(relays || []), ...(recoveryRelays || [])])
}

function withPublicationCoverage (report, event, receivers) {
  if (!report || typeof report !== 'object' || Array.isArray(report)) return report
  return {
    ...report,
    outerEventId: event.id,
    receiverPubkeys: receiverPubkeys(receivers)
  }
}

function expirationRetentionSeconds (publication, expirationSeconds) {
  if (Number.isSafeInteger(expirationSeconds) && expirationSeconds >= 0) return expirationSeconds
  for (const event of publication.events || []) {
    const expiration = Number(event.tags?.find(tag => tag[0] === 'expiration')?.[1])
    if (Number.isSafeInteger(expiration) && expiration >= event.created_at) return expiration - event.created_at
  }
  return null
}

async function refreshPublicationForRetry ({ privateChannelSigner, publication, expirationSeconds }) {
  if (publication?.outerRefreshAttempted === true) throw new ValidationError('OUTER_REFRESH_ALREADY_ATTEMPTED')
  if (!Array.isArray(publication?.events) || publication.events.length === 0) throw new ValidationError('INVALID_PREPARED_PUBLICATION')
  const channelPubkey = await privateChannelSigner.getPublicKey()
  if (publication.channelPubkey !== channelPubkey) throw new ValidationError('INVALID_PREPARED_PUBLICATION')
  const currentTime = nowSeconds()
  const createdAt = Math.max(currentTime, ...publication.events.map(event => event.created_at + 1))
  const retention = expirationRetentionSeconds(publication, expirationSeconds)
  const events = []
  for (const previous of publication.events) {
    if (!isValidEvent(previous) || previous.kind !== PRIVATE_BROADCAST_KIND || previous.pubkey !== channelPubkey) {
      throw new ValidationError('INVALID_PREPARED_PUBLICATION')
    }
    const tags = previous.tags.map(tag => {
      if (tag[0] !== 'expiration' || retention === null) return [...tag]
      return ['expiration', String(createdAt + retention)]
    })
    const refreshed = await privateChannelSigner.signEvent({
      kind: PRIVATE_BROADCAST_KIND,
      created_at: createdAt,
      tags,
      content: previous.content
    })
    if (!isValidEvent(refreshed) || refreshed.id === previous.id || refreshed.kind !== PRIVATE_BROADCAST_KIND || refreshed.pubkey !== channelPubkey ||
        refreshed.created_at !== createdAt || refreshed.content !== previous.content || JSON.stringify(refreshed.tags) !== JSON.stringify(tags)) {
      throw new ValidationError('INVALID_PREPARED_PUBLICATION')
    }
    if (eventByteLength(refreshed) > MAX_EVENT_BYTES) throw new ValidationError('EVENT_TOO_LARGE')
    events.push(refreshed)
  }
  return {
    ...structuredClone(publication),
    events,
    outerRefreshAttempted: true
  }
}

async function publishOuterEvents ({
  publication,
  publishRelays,
  primaryRelays,
  receivers,
  privateChannelSigner,
  expirationSeconds,
  onPreparedSeed,
  useBulkPacing = false,
  _publish,
  includeCoverage = true,
  includeRoutingContext = true
}) {
  let current = publication
  let refreshed = false
  let refreshWork
  const results = []
  for (let index = 0; index < current.events.length; index++) {
    const getRetryEvent = index === 0 && current.outerRefreshAttempted !== true
      ? async ({ event }) => {
        if (refreshed || refreshWork || event.id !== current.events[0].id) return null
        refreshWork = (async () => {
          const next = await refreshPublicationForRetry({ privateChannelSigner, publication: current, expirationSeconds })
          const firstSeed = next.seeds?.[0]
          if (firstSeed && onPreparedSeed) await onPreparedSeed({ ...firstSeed, publication: next }, { replace: true })
          current = next
          refreshed = true
          return current.events[0]
        })()
        return await refreshWork
      }
      : undefined
    const report = await _publish(current.events[index], publishRelays, includeRoutingContext
      ? {
          receiverPubkeys: receiverPubkeys(receivers),
          primaryRelays,
          useBulkPacing,
          getRetryEvent
        }
      : { useBulkPacing, getRetryEvent })
    results.push(includeCoverage ? withPublicationCoverage(report, current.events[index], receivers) : report)
  }
  return { publication: current, results }
}

function relayMapForReceivers (relayToReceivers, receivers) {
  if (!relayToReceivers) return null
  const wanted = new Set(receivers)
  const relays = []
  for (const [relay, values] of relayReceiverEntries(relayToReceivers)) {
    const offered = (Array.isArray(values) ? values : [values])
      .map(value => typeof value === 'string' ? value : receiverPubkeys([value])[0])
    if (!offered.some(pubkey => wanted.has(pubkey))) continue
    relays.push(relay)
  }
  return relays
}

export async function publish ({ senderSigner, imkcSigner, privateChannelSigner = senderSigner, privateChannelReaderPubkey, receivers, receiverTag, fileChunkIndex, seedable = true, onPreparedSeed, useBulkPacing = false, deletionPubkey, event, relays, relayToReceivers, recoveryRelays, expirationSeconds, temporaryStorageArea, _getIykcProofs = getIykcProofs, _publish = sendToRelays, preparedPublication, preparedPublications }) {
  if (typeof seedable !== 'boolean') throw new ValidationError('INVALID_SEEDABLE')
  const effectiveOnPreparedSeed = seedable ? onPreparedSeed : undefined
  const effectiveRecoveryRelays = seedable ? recoveryRelays : undefined
  const normalizedDeletionPubkey = normalizeDeletionPubkey(deletionPubkey)
  const results = []
  const requestedReceivers = receiverPubkeys(receivers)
  const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
  if (prepared.length) {
    const requested = new Set(requestedReceivers)
    const covered = new Set()
    for (let publicationIndex = 0; publicationIndex < prepared.length; publicationIndex++) {
      const publication = prepared[publicationIndex]
      const candidateReceivers = Array.isArray(publication?.receiverPubkeys)
        ? [...new Set(publication.receiverPubkeys)]
        : []
      const candidateTargets = candidateReceivers.filter(pubkey => requested.has(pubkey))
      if (!candidateTargets.length) continue
      const publicationReceivers = await validatePreparedPublication({
        privateChannelSigner,
        senderSigner,
        event,
        preparedPublication: publication
      })
      const targeted = publicationReceivers.filter(pubkey => requested.has(pubkey))
      for (const pubkey of targeted) covered.add(pubkey)
      if (effectiveOnPreparedSeed) {
        for (const seed of publication.seeds) await effectiveOnPreparedSeed({ ...seed, publication })
      }
      const targetRelays = relayMapForReceivers(relayToReceivers, targeted) || uniq(relays)
      const publishRelays = withRecoveryRelays(targetRelays, effectiveRecoveryRelays)
      if (!publishRelays.length) throw new ValidationError('NO_RELAYS')
      const outcome = await publishOuterEvents({
        publication,
        publishRelays,
        primaryRelays: targetRelays,
        receivers: targeted.map(pubkey => ({ receiverPubkey: pubkey })),
        privateChannelSigner,
        expirationSeconds,
        onPreparedSeed: effectiveOnPreparedSeed,
        useBulkPacing,
        _publish
      })
      prepared[publicationIndex] = outcome.publication
      results.push(...outcome.results)
    }
    if ([...requested].some(pubkey => !covered.has(pubkey))) {
      throw new ValidationError('PREPARED_PUBLICATION_RECEIVER_MISSING')
    }
    return results
  }
  // Relays are grouped only when they have the exact same recipient pubkey set
  const groups = groupedRelayReceivers({ relayToReceivers, receivers })
  if (groups) {
    const context = await prepareRoutedMessage({
      senderSigner,
      imkcSigner,
      privateChannelSigner,
      privateChannelReaderPubkey,
      receivers,
      event,
      temporaryStorageArea,
      _getIykcProofs
    })
    try {
      for (const group of groups) {
        let publication
        const events = []
        for await (const wrappedEvent of wrapPreparedEvents({
          privateChannelSigner,
          senderSigner,
          event,
          receivers: group.receivers,
          receiverTag,
          fileChunkIndex,
          seedable,
          onPreparedSeed: effectiveOnPreparedSeed,
          onPreparedPublication: value => { publication = value },
          deletionPubkey: normalizedDeletionPubkey,
          expirationSeconds,
          context
        })) {
          events.push(wrappedEvent)
        }
        const publishRelays = withRecoveryRelays(group.relays, effectiveRecoveryRelays)
        const outcome = await publishOuterEvents({
          publication: publication || { events },
          publishRelays,
          primaryRelays: group.relays,
          receivers: group.receivers,
          privateChannelSigner,
          expirationSeconds,
          onPreparedSeed: effectiveOnPreparedSeed,
          useBulkPacing,
          _publish
        })
        results.push(...outcome.results)
      }
    } finally {
      if (context) cleanupEnvelopeRows(context.preparedRows)
    }
    return results
  }

  let publication
  const events = []
  for await (const wrappedEvent of wrapEvents({
    senderSigner,
    imkcSigner,
    privateChannelSigner,
    privateChannelReaderPubkey,
    receivers,
    receiverTag,
    fileChunkIndex,
    seedable,
    onPreparedSeed: effectiveOnPreparedSeed,
    onPreparedPublication: value => { publication = value },
    deletionPubkey: normalizedDeletionPubkey,
    event,
    expirationSeconds,
    temporaryStorageArea,
    _getIykcProofs
  })) {
    events.push(wrappedEvent)
  }
  const outcome = await publishOuterEvents({
    publication: publication || { events },
    publishRelays: withRecoveryRelays(relays, effectiveRecoveryRelays),
    primaryRelays: relays,
    receivers,
    privateChannelSigner,
    expirationSeconds,
    onPreparedSeed: effectiveOnPreparedSeed,
    useBulkPacing,
    _publish
  })
  results.push(...outcome.results)
  return results
}

export async function publishNymEvent ({ nymSigner, privateChannelSigner, privateChannelReaderPubkey, deletionPubkey, event, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing = false, _publish = sendToRelays }) {
  const normalizedDeletionPubkey = normalizeDeletionPubkey(deletionPubkey)
  const results = []
  const publishRelays = withRecoveryRelays(relayToReceivers ? relaysFromRelayReceivers(relayToReceivers) : relays, recoveryRelays)
  const events = []
  for await (const wrappedEvent of wrapNymEvents({ nymSigner, privateChannelSigner, privateChannelReaderPubkey, deletionPubkey: normalizedDeletionPubkey, event, expirationSeconds })) {
    events.push(wrappedEvent)
  }
  if (events.length) {
    const channelPubkey = await privateChannelSigner.getPublicKey()
    const outcome = await publishOuterEvents({
      publication: { channelPubkey, receiverPubkeys: [], events, seeds: [] },
      publishRelays,
      primaryRelays: publishRelays,
      receivers: [],
      privateChannelSigner,
      expirationSeconds,
      useBulkPacing,
      includeCoverage: false,
      includeRoutingContext: false,
      _publish
    })
    results.push(...outcome.results)
  }
  return results
}

function readSignerFromMap (signersByPubkey, pubkey) {
  if (!signersByPubkey || !pubkey) return null
  if (signersByPubkey instanceof Map) return signersByPubkey.get(pubkey) || null
  return signersByPubkey[pubkey] || null
}

async function decryptRouter ({ content, channelPubkey, channelSigner, channelReaderSigner, channelReaderPubkey }) {
  const signer = channelReaderSigner || channelSigner
  if (!signer?.nip44v3Decrypt) throw new ValidationError('PRIVATE_CHANNEL_READER_REQUIRED')

  const readerPubkey = channelReaderPubkey || channelPubkey
  const signerPubkey = await signer.getPublicKey?.()
  // Writer-side reads use writer secret + reader pubkey; reader-side reads use reader secret + channel pubkey.
  const isWriterSide = readerPubkey !== channelPubkey && (signer === channelSigner || signerPubkey === channelPubkey)
  const peerPubkey = isWriterSide ? readerPubkey : channelPubkey
  return JSON.parse(await nip44v3DecryptText(signer, peerPubkey, PRIVATE_BROADCAST_KIND, content))
}

function readValueFromMap (map, key) {
  if (!map || !key) return null
  if (map instanceof Map) return map.get(key) ?? null
  return map[key] ?? null
}

function privateChannelPubkeyList ({ privateChannelPubkey, privateChannelPubkeys }) {
  return [...new Set([
    ...(privateChannelPubkeys || []),
    ...(privateChannelPubkey ? [privateChannelPubkey] : [])
  ].filter(Boolean))]
}

function createTtlSet ({ ttlMs, maxEntries }) {
  const entries = new Map()

  function prune (now = Date.now()) {
    if (Number.isFinite(ttlMs)) {
      for (const [key, expiresAt] of entries) {
        if (expiresAt > now) break
        entries.delete(key)
      }
    }
    if (Number.isFinite(maxEntries)) {
      while (entries.size > maxEntries) entries.delete(entries.keys().next().value)
    }
  }

  return {
    add (key) {
      if (!key || maxEntries <= 0 || ttlMs <= 0) return
      const now = Date.now()
      const expiresAt = Number.isFinite(ttlMs) ? now + ttlMs : Infinity
      if (entries.has(key)) entries.delete(key)
      entries.set(key, expiresAt)
      prune(now)
    },
    has (key) {
      prune()
      return entries.has(key)
    }
  }
}

function contentKeyUsageBase ({ outer, router, channelPubkey, receiverPubkeys = [] }) {
  const senderPubkey = readSenderTag(router)
  const routerReceiverPubkey = readReceiverTag(router)
  return {
    outer,
    router,
    channelPubkey,
    senderPubkey,
    routerReceiverPubkey,
    receiverPubkeys,
    isBroadcast: !routerReceiverPubkey
  }
}

function emitSentContentKeyUsage ({ outer, router, channelPubkey, receiverPubkey, receiverPubkeys, onContentKeyUsage }) {
  if (!receiverPubkey || !onContentKeyUsage) return

  const base = contentKeyUsageBase({ outer, router, channelPubkey, receiverPubkeys })
  if (base.senderPubkey !== receiverPubkey) return
  onContentKeyUsage({
    ...base,
    direction: 'sent',
    keyRole: 'sender',
    receiverPubkey: base.routerReceiverPubkey || '',
    contentKeyPubkey: readImkcTag(router),
    contentKeyProof: readImkcProof(router)
  })
}

function emitReceivedContentKeyUsage ({ outer, router, channelPubkey, receiverPubkey, receiverPubkeys, envelope, onContentKeyUsage }) {
  if (!receiverPubkey || !onContentKeyUsage || envelope.receiverPubkey !== receiverPubkey) return

  onContentKeyUsage({
    ...contentKeyUsageBase({ outer, router, channelPubkey, receiverPubkeys }),
    direction: 'received',
    keyRole: 'receiver',
    receiverPubkey: envelope.receiverPubkey,
    contentKeyPubkey: envelope.iykcPubkey,
    contentKeyProof: envelope.iykcProof,
    rowIndex: envelope.index
  })
}

function createProcessor ({
  receiverSigner,
  privateChannelSigner,
  privateChannelSignersByPubkey,
  privateChannelReaderSigner = privateChannelSigner,
  privateChannelReaderSignersByPubkey,
  privateChannelReaderPubkey,
  privateChannelReaderPubkeysByPubkey,
  receiverPubkey,
  mode = 'leecher',
  modeByPubkey,
  onChunk,
  onEvent,
  onNymEvent,
  onSeedEvent,
  onContentKeyUsage,
  onDecryptionFailure, isDecryptionPending, _onProcessing,
  onError,
  receivedChunkScope = '',
  receivedChunkTtlMs = DEFAULT_RECEIVED_CHUNK_TTL_MS,
  receivedChunkTtlMsByPubkey,
  receivedChunkMaxBytes = DEFAULT_RECEIVED_CHUNK_MAX_BYTES,
  receivedChunkIndexedDB = globalThis.indexedDB,
  ignoredGroupTtlMs = DEFAULT_IGNORED_GROUP_TTL_MS,
  ignoredGroupMaxEntries = DEFAULT_IGNORED_GROUP_MAX_ENTRIES
}) {
  const receivedChunks = createReceivedChunkStore({
    scope: `${receivedChunkScope}:${receiverPubkey || ''}`,
    ttlMs: receivedChunkTtlMs,
    maxBytes: receivedChunkMaxBytes,
    indexedDB: receivedChunkIndexedDB
  })
  const ignoredGroups = createTtlSet({
    ttlMs: ignoredGroupTtlMs,
    maxEntries: ignoredGroupMaxEntries
  })
  const storeReady = receivedChunks.ready()
  storeReady.catch(() => {})

  async function processOuterEvent (outer) {
    const release = _onProcessing?.(outer.pubkey)
    try {
      await storeReady
      return await processReadyOuterEvent(outer)
    } finally { release?.() }
  }

  async function processReadyOuterEvent (outer) {
    let groupKey = ''
    let routerDecrypted = false
    try {
      const channelPubkey = outer.pubkey || await privateChannelSigner?.getPublicKey?.()
      const channelSigner = readSignerFromMap(privateChannelSignersByPubkey, channelPubkey) || privateChannelSigner
      const channelReaderSigner = readSignerFromMap(privateChannelReaderSignersByPubkey, channelPubkey) || privateChannelReaderSigner || channelSigner
      const channelReaderPubkey = readValueFromMap(privateChannelReaderPubkeysByPubkey, channelPubkey) || privateChannelReaderPubkey || channelPubkey
      const channelMode = readValueFromMap(modeByPubkey, channelPubkey) || mode
      const channelReceivedChunkTtlMs = readValueFromMap(receivedChunkTtlMsByPubkey, channelPubkey) ?? receivedChunkTtlMs
      if (!channelPubkey) throw new ValidationError('PRIVATE_CHANNEL_PUBKEY_REQUIRED')

      if (await isDecryptionPending?.({ format: 'outer_v1', channelPubkey, outer })) return
      const decrypted = await decryptRouter({
        content: outer.content,
        channelPubkey,
        channelSigner,
        channelReaderSigner,
        channelReaderPubkey
      })
      routerDecrypted = true
      if (decrypted.kind === NYM_CARRIER_KIND) {
        const carrier = assertValidNymCarrierEvent(decrypted)
        const { index, total } = readChunkTag(carrier)
        groupKey = receivedChunks.groupKeyFor(channelPubkey, nymCarrierGroupId(carrier))
        if (ignoredGroups.has(groupKey)) return

        const meta = await receivedChunks.put({
          channelPubkey,
          routerPubkey: nymCarrierGroupId(carrier),
          index,
          total,
          contentBytes: encoder.encode(JSON.stringify(carrier)),
          ttlMs: channelReceivedChunkTtlMs
        })
        const status = await receivedChunks.status(meta)
        onChunk?.({
          outer,
          nymCarrier: carrier,
          channelPubkey,
          index,
          total,
          received: status.received,
          missing: status.missing
        })
        if (status.received < total) return

        const carriers = (await receivedChunks.readChunkContents(groupKey)).map(raw => JSON.parse(raw))
        const event = eventFromNymCarriers(carriers)
        const shouldSeed = doesModeStoreRecoverySeeds(channelMode)
        if (shouldSeed) {
          await onSeedEvent?.({
            recordType: 'nymCarrier_v1',
            outer,
            carriers,
            carrier: carriers[0],
            channelPubkey,
            event
          })
        }
        await onNymEvent?.(event, outer, {
          carrier: carriers[0],
          carriers,
          channelPubkey,
          ...deliveryInfo(event, carriers[0].pubkey)
        })
        await receivedChunks.removeGroup(groupKey)
        return
      }
      const router = decrypted
      if (router.kind !== ROUTER_KIND) return
      const senderPubkey = readSenderTag(router)
      if (receiverPubkey && readReceiverTag(router) && readReceiverTag(router) !== receiverPubkey && senderPubkey !== receiverPubkey) return
      const { index, total } = readChunkTag(router)
      readFileChunkIndex(router)
      groupKey = receivedChunks.groupKeyFor(channelPubkey, router.pubkey)
      if (ignoredGroups.has(groupKey)) return

      const imkcPubkey = readImkcTag(router)
      assertValidRouterImkcProof({ router, senderPubkey, imkcPubkey, imkcProof: readImkcProof(router) })
      const meta = await receivedChunks.put({
        channelPubkey,
        routerPubkey: router.pubkey,
        descriptor: JSON.stringify(router.tags.filter(tag => tag[0] !== 'c')),
        index,
        total,
        contentBytes: base64ToBytes(router.content),
        ttlMs: channelReceivedChunkTtlMs
      })
      const status = await receivedChunks.status(meta)
      onChunk?.({
        outer,
        router,
        channelPubkey,
        index,
        total,
        received: status.received,
        missing: status.missing
      })

      const shouldSeed = doesModeStoreRecoverySeeds(channelMode) && isRouterSeedable(router)
      const sentByReceiver = receiverPubkey && senderPubkey === receiverPubkey
      // Recovery seeders and own-sent messages need the full recipient list;
      // regular leechers can stop as soon as their envelope is decrypted.
      const mustScanWholeBundle = shouldSeed || sentByReceiver
      let event = null
      let deferred = false
      const innerEventIdsByRowIndex = {}

      const drained = await receivedChunks.drainAvailable(groupKey, {
        onLine: async (line, rowIndex, groupMeta, helpers) => {
          if (rowIndex === 0) {
            helpers.rememberPayloadCiphertext(groupMeta, parsePayloadEnvelope(line, rowIndex).ciphertext)
            return
          }
          if (!groupMeta.payloadCiphertext) throw new ValidationError('MISSING_PAYLOAD_ENVELOPE')
          const envelope = parseRecipientEnvelope(line, rowIndex)
          helpers.rememberReceiverPubkey(groupMeta, envelope.receiverPubkey)

          if (receiverPubkey && envelope.receiverPubkey === receiverPubkey) {
            assertValidEnvelopeIykcProof(envelope)
            emitReceivedContentKeyUsage({
              outer,
              router,
              channelPubkey,
              receiverPubkey,
              receiverPubkeys: groupMeta.receiverPubkeys,
              envelope,
              onContentKeyUsage
            })
            if (receiverSigner && !event) {
              const record = () => {
                const row = JSON.stringify([envelope.receiverPubkey, envelope.ciphertext, envelope.iykcPubkey, envelope.iykcProof])
                return {
                  format: 'routerRow_v1', channelPubkey,
                  outer: { id: outer.id, kind: outer.kind, pubkey: outer.pubkey, created_at: outer.created_at },
                  router: joinedRouter(router, bytesToBase64(encoder.encode(JSON.stringify([groupMeta.payloadCiphertext]) + '\n' + row + '\n')))
                }
              }
              if (await isDecryptionPending?.(record())) {
                deferred = true
                if (!mustScanWholeBundle) return { stop: true }
                return
              }
              try {
                event = await unwrapRecipientEnvelope({
                  payloadCiphertext: groupMeta.payloadCiphertext,
                  envelope,
                  receiverSigner,
                  receiverPubkey,
                  senderPubkey,
                  imkcPubkey,
                  rowScope: channelPubkey
                })
              } catch (cause) {
                const error = decryptionError(cause, { eventId: outer.id, eventKind: outer.kind, channelPubkey })
                if (!onDecryptionFailure || !isDeferredDecryptionError(error)) throw error
                if (!await onDecryptionFailure({ error, record: record() })) throw error
                deferred = true
                if (!mustScanWholeBundle) return { stop: true }
              }
              if (event) {
                innerEventIdsByRowIndex[rowIndex] = event.id
                if (!mustScanWholeBundle) return { stop: true }
              }
            }
          }
        }
      })

      if ((event || deferred) && !mustScanWholeBundle) {
        if (event) await onEvent?.(event, outer, { router: joinedRouter(router), channelPubkey, ...deliveryInfo(event, senderPubkey) })
        ignoredGroups.add(groupKey)
        await receivedChunks.removeGroup(groupKey)
        return
      }

      if (!drained.complete) return

      const receiverPubkeys = drained.meta?.receiverPubkeys || []
      const content = shouldSeed ? await receivedChunks.readEnvelopeBundleContent(groupKey) : ''
      const jsonl = shouldSeed ? await receivedChunks.readEnvelopeBundleText(groupKey) : ''
      const completeRouter = joinedRouter(router, content)

      emitSentContentKeyUsage({
        outer,
        router: completeRouter,
        channelPubkey,
        receiverPubkey,
        receiverPubkeys,
        onContentKeyUsage
      })
      if (shouldSeed) await onSeedEvent?.({ recordType: 'routerRow_v1', outer, router: completeRouter, channelPubkey, jsonl, innerEventIdsByRowIndex, event })
      if (event) await onEvent?.(event, outer, { router: completeRouter, channelPubkey, jsonl, ...deliveryInfo(event, senderPubkey) })

      await receivedChunks.removeGroup(groupKey)
    } catch (cause) {
      let err = cause
      if (!routerDecrypted) {
        err = decryptionError(err, { stage: 'outer-envelope', channelPubkey: outer.pubkey, eventId: outer.id, eventKind: outer.kind })
        if (onDecryptionFailure && isDeferredDecryptionError(err) &&
            await onDecryptionFailure({ error: err, record: { format: 'outer_v1', channelPubkey: outer.pubkey, outer } })) return
      }
      if (shouldIgnoreGroupError(err) && groupKey) {
        ignoredGroups.add(groupKey)
        await receivedChunks.removeGroup(groupKey).catch(() => {})
      }
      if (groupKey && !shouldIgnoreGroupError(err)) await receivedChunks.removeGroup(groupKey).catch(() => {})
      onError?.(err)
    }
  }

  processOuterEvent.close = () => receivedChunks.close()
  return processOuterEvent
}

function shouldIgnoreGroupError (err) {
  return [
    'DUPLICATE_NYM_CARRIER_CHUNK',
    'INVALID_IYKC_PROOF',
    'INVALID_IMKC_PROOF',
    'INVALID_MESSAGE_SECKEY',
    'INVALID_NYM_CARRIER',
    'INVALID_NYM_CARRIER_ID',
    'INVALID_NYM_CARRIER_INNER_ID',
    'INVALID_NYM_CARRIER_KIND',
    'INVALID_NYM_CARRIER_PAYLOAD',
    'INVALID_NYM_RUMOR',
    'INVALID_PAYLOAD_ENVELOPE',
    'INVALID_RECIPIENT_ENVELOPE',
    'INVALID_SIGNED_INNER_EVENT',
    'MISSING_PAYLOAD_ENVELOPE',
    'RECEIVED_CHUNK_GROUP_TOO_LARGE',
    'MISMATCHED_NYM_CARRIER_CHUNKS',
    'MISSING_NYM_CARRIER_CHUNK',
    'MISSING_NYM_CARRIER_ID'
  ].includes(err?.message)
}

// Replay ciphertext only. Keep one fragment processor for the entire batch;
// incomplete outer groups remain pending until a later key/channel transition.
export async function replayDeferredDecryptions ({ records, onRecovered, onFailure, _runRecord = (_record, work) => work(), ...options }) {
  if (!Array.isArray(records) || records.some(record => typeof record?.id !== 'string' ||
      typeof record.channelPubkey !== 'string' || !['outer_v1', 'routerRow_v1'].includes(record.packet?.format))) throw new ValidationError('INVALID_DEFERRED_RECORDS')
  if (typeof onRecovered !== 'function' || typeof onFailure !== 'function') throw new ValidationError('DEFERRED_CALLBACKS_REQUIRED')
  const groups = new Map()
  const completed = new Set()
  let current
  let chunked = false
  const processor = createProcessor({
    ...options, onDecryptionFailure: undefined, isDecryptionPending: undefined,
    onError: error => { throw error },
    onChunk: chunk => {
      chunked = true
      const key = chunk.router?.pubkey || nymCarrierGroupId(chunk.nymCarrier)
      if (!groups.has(key)) groups.set(key, new Set())
      groups.get(key).add(current.id)
    },
    onEvent: async (event, outer, meta) => {
      options.signal?.throwIfAborted()
      await options.onEvent?.(event, outer, meta)
      completed.add(meta.router?.pubkey)
    },
    onNymEvent: async (event, outer, meta) => {
      options.signal?.throwIfAborted()
      await options.onNymEvent?.(event, outer, meta)
      completed.add(nymCarrierGroupId(meta.carrier))
    },
    onSeedEvent: async seed => {
      options.signal?.throwIfAborted()
      await options.onSeedEvent?.(seed)
      completed.add(seed.router?.pubkey || nymCarrierGroupId(seed.carrier))
    }
  })
  try {
    for (const record of records) {
      await _runRecord(record, async () => {
        options.signal?.throwIfAborted()
        current = record
        chunked = false
        try {
          if (record.packet.format === 'outer_v1') {
            await processor(record.packet.outer)
            if (!chunked) await onRecovered(record)
          } else {
            const event = await unwrapRouterEvent({
              receiverSigner: options.receiverSigner, receiverPubkey: options.receiverPubkey,
              channelPubkey: record.channelPubkey, router: record.packet.router
            })
            options.signal?.throwIfAborted()
            if (event) {
              await options.onEvent?.(event, record.packet.outer, {
                router: record.packet.router, channelPubkey: record.channelPubkey,
                ...deliveryInfo(event, readSenderTag(record.packet.router))
              })
            }
            await onRecovered(record)
          }
        } catch (error) {
          options.signal?.throwIfAborted()
          await onFailure(record, decryptionError(error, { channelPubkey: record.channelPubkey, eventId: record.packet.outer?.id }))
        }
        for (const key of completed) {
          for (const id of groups.get(key) || []) {
            const recovered = records.find(record => record.id === id)
            if (recovered) await onRecovered(recovered)
          }
          groups.delete(key)
        }
        completed.clear()
      })
      // Let live ingestion and foreground signer work run between records.
      await new Promise(resolve => setTimeout(resolve, 0))
    }
  } finally { processor.close() }
}

export async function fetch ({ signal, receiverSigner, iykcSigner, privateChannelSigner = receiverSigner, privateChannelSignersByPubkey, privateChannelReaderSigner = privateChannelSigner, privateChannelReaderSignersByPubkey, privateChannelReaderPubkey, privateChannelReaderPubkeysByPubkey, privateChannelPubkey, privateChannelPubkeys, receiverPubkey, relays, onChunk, onEvent, onNymEvent, onSeedEvent, onContentKeyUsage, onDecryptionFailure, isDecryptionPending, _onProcessing, onError, since, until, limit, mode = 'leecher', modeByPubkey, receivedChunkScope = '', receivedChunkTtlMs = DEFAULT_RECEIVED_CHUNK_TTL_MS, receivedChunkTtlMsByPubkey, receivedChunkMaxBytes = DEFAULT_RECEIVED_CHUNK_MAX_BYTES, receivedChunkIndexedDB = globalThis.indexedDB, ignoredGroupTtlMs = DEFAULT_IGNORED_GROUP_TTL_MS, ignoredGroupMaxEntries = DEFAULT_IGNORED_GROUP_MAX_ENTRIES, _getEvents = getEvents }) {
  if (!relays?.length) throw new ValidationError('NO_RELAYS')
  const authors = privateChannelPubkeyList({ privateChannelPubkey, privateChannelPubkeys })
  const filter = { kinds: [PRIVATE_BROADCAST_KIND] }
  if (authors.length) filter.authors = authors
  if (since != null) filter.since = since
  if (until != null) filter.until = until
  if (limit != null) filter.limit = limit

  const timeoutMs = 30000
  const startedAt = performance.now()
  const { result, errors = [], relays: report = [] } = await _getEvents(filter, relays, {
    timeout: timeoutMs,
    timeoutAfterFirstEose: 20000,
    ...(signal ? { signal } : {})
  })
  const elapsedMs = Math.round(performance.now() - startedAt)
  const events = result.map(({ event }) => event)
  events.sort((a, b) => a.created_at - b.created_at)
  const processOuterEvent = createProcessor({ receiverSigner, iykcSigner, privateChannelSigner, privateChannelSignersByPubkey, privateChannelReaderSigner, privateChannelReaderSignersByPubkey, privateChannelReaderPubkey, privateChannelReaderPubkeysByPubkey, receiverPubkey, mode, modeByPubkey, onChunk, onEvent, onNymEvent, onSeedEvent, onContentKeyUsage, onDecryptionFailure, isDecryptionPending, _onProcessing, onError, receivedChunkScope, receivedChunkTtlMs, receivedChunkTtlMsByPubkey, receivedChunkMaxBytes, receivedChunkIndexedDB, ignoredGroupTtlMs, ignoredGroupMaxEntries })
  try {
    for (const event of events) {
      signal?.throwIfAborted()
      await processOuterEvent(event)
    }
    signal?.throwIfAborted()
    if (errors.length || report.some(entry => !['eose', 'satisfied'].includes(entry.status))) {
      throw incompleteFetchError({
        errors, report, elapsedMs, receivedEventCount: events.length,
        request: { relays: [...relays], channelPubkeys: [...authors], receiverPubkey, since, until, limit, timeoutMs }
      })
    }
    return events
  } finally {
    processOuterEvent.close()
  }
}

// Complete interval recovery with bounded pages and one fragment processor.
// Existing fetch() retains its one-query/event-array contract.
export async function fetchHistory ({ receiverSigner, privateChannelSigner = receiverSigner, _getEvents = getEvents, _acquirePage, partial = false, resume = null, ...options }) {
  const authors = privateChannelPubkeyList(options)
  const filter = { kinds: [PRIVATE_BROADCAST_KIND], ...(authors.length ? { authors } : {}), since: options.since, until: options.until }
  const processOuterEvent = createProcessor({ ...options, receiverSigner, privateChannelSigner, onError: error => { options.onError?.(error); throw error } })
  try {
    return await readHistory({ filter, relays: options.relays, receiverPubkey: options.receiverPubkey, signal: options.signal, getEvents: _getEvents, processEvent: processOuterEvent, acquirePage: _acquirePage, partial, resume })
  } finally { processOuterEvent.close() }
}

export function subscribe ({ receiverSigner, iykcSigner, privateChannelSigner = receiverSigner, privateChannelSignersByPubkey, privateChannelReaderSigner = privateChannelSigner, privateChannelReaderSignersByPubkey, privateChannelReaderPubkey, privateChannelReaderPubkeysByPubkey, privateChannelPubkey, privateChannelPubkeys, receiverPubkey, relays, onChunk, onEvent, onNymEvent, onSeedEvent, onContentKeyUsage, onDecryptionFailure, isDecryptionPending, _onProcessing, onError, since = nowSeconds() - 5, limit, liveOnly = false, mode = 'leecher', modeByPubkey, receivedChunkScope = '', receivedChunkTtlMs = DEFAULT_RECEIVED_CHUNK_TTL_MS, receivedChunkTtlMsByPubkey, receivedChunkMaxBytes = DEFAULT_RECEIVED_CHUNK_MAX_BYTES, receivedChunkIndexedDB = globalThis.indexedDB, ignoredGroupTtlMs = DEFAULT_IGNORED_GROUP_TTL_MS, ignoredGroupMaxEntries = DEFAULT_IGNORED_GROUP_MAX_ENTRIES, _liveEventsGenerator = getLiveEventsGenerator, _eventsFeedGenerator = getEventsFeedGenerator }) {
  if (!relays?.length) throw new ValidationError('NO_RELAYS')
  if (receiverSigner && !receiverSigner?.nip44DecryptDoubleDH && !receiverSigner?.nip44v3Decrypt) throw new ValidationError('RECEIVER_SIGNER_NIP44V3_DECRYPT_UNSUPPORTED')
  if (!privateChannelReaderSigner && !privateChannelReaderSignersByPubkey && !privateChannelSigner && !privateChannelSignersByPubkey) throw new ValidationError('PRIVATE_CHANNEL_READER_REQUIRED')

  const authors = privateChannelPubkeyList({ privateChannelPubkey, privateChannelPubkeys })
  const filter = { kinds: [PRIVATE_BROADCAST_KIND], since }
  if (authors.length) filter.authors = authors
  if (limit != null) filter.limit = limit
  const processOuterEvent = createProcessor({ receiverSigner, iykcSigner, privateChannelSigner, privateChannelSignersByPubkey, privateChannelReaderSigner, privateChannelReaderSignersByPubkey, privateChannelReaderPubkey, privateChannelReaderPubkeysByPubkey, receiverPubkey, mode, modeByPubkey, onChunk, onEvent, onNymEvent, onSeedEvent, onContentKeyUsage, onDecryptionFailure, isDecryptionPending, _onProcessing, onError, receivedChunkScope, receivedChunkTtlMs, receivedChunkTtlMsByPubkey, receivedChunkMaxBytes, receivedChunkIndexedDB, ignoredGroupTtlMs, ignoredGroupMaxEntries })
  const controller = new AbortController()
  const events = liveOnly
    ? _liveEventsGenerator(filter, relays, {
      signal: controller.signal
    })
    : _eventsFeedGenerator(filter, relays, {
      signal: controller.signal,
      timeout: 30000,
      timeoutAfterFirstEose: 20000
    })

  async function consumeEvents () {
    let result = { status: 'ended' }
    try {
      for await (const item of events) {
        if (controller.signal.aborted) continue
        if (item.type === 'error') onError?.(subscriptionError(item.error, item.relay))
        else if (item.type === 'event') await processOuterEvent(item.event)
      }
    } catch (error) {
      if (!controller.signal.aborted) {
        const diagnostic = subscriptionError(error, error?.relay)
        result = { status: 'failed', error: diagnostic }
        // Consumer error callbacks must not turn `done` into an unhandled rejection.
        try { onError?.(diagnostic) } catch {}
      }
    } finally {
      processOuterEvent.close()
    }
    return controller.signal.aborted ? { status: 'closed' } : result
  }

  const done = consumeEvents()

  return {
    ready: events.ready || Promise.resolve(),
    done,
    close () {
      controller.abort()
      return done
    }
  }
}
