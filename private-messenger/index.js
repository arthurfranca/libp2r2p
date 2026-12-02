// Expected use:
// const messenger = await createPrivateMessenger({
//   userSigner,
//   contentKeySigner, // optional when userSigner handles content keys internally
//   nymSigner: optionalDefaultNymSigner,
//   staleChannelSeconds: optionalStaleChannelRetention,
//   identityStorageRetentionSeconds: optionalIdentityStorageRetention,
//   channels: [{ signer: privateChannelSigner, relays, mode: 'leecher', seeders: optionalSeederPubkeys, offlineRecoverySeconds: optionalChannelOverride }],
//   onContentKeyChange: event => reviewContentKeyUse(event),
//   onError: err => reportPrivateMessengerError(err)
// })
//
// Channel roles:
// - Default channel: { signer } signs, publishes, and decrypts the outer router with the same channel key.
// - Split reader channel: { signer, readerPubkey } signs as the channel key but encrypts/decrypts the outer router with the reader pubkey.
// - Reader-secret channel: { signer, readerSigner } is also valid; the reader signer decrypts the router.
// - Reader-only channel: { pubkey, readerSigner } can watch/fetch/drain messages but cannot send or seed recovery replies.
// for await (const { message, ack } of messenger.messages()) {
//   await persistPrivateMessage(message)
//   await ack()
// }
// const { question } = await messenger.ask({ receiverPubkey, payload: { ping: true }, idempotencyKey: 'request:42' })
// await messenger.reply({ question, payload: { ok: true }, idempotencyKey: 'reply:42' })
// Optional expiresAt (Unix seconds) can only shorten the channel default:
// await messenger.reply({ question, payload: { ok: true }, expiresAt: askExpiration })
// await messenger.tell({ receiverPubkey, payload: { note: 'hello' }, idempotencyKey: 'notification:42' })
// await messenger.yell({ receiverPubkeys, payload: { notice: 'hello all' }, idempotencyKey: 'notice:42' })
// await messenger.broadcastRumor({ receiverPubkeys, rumor: { kind, tags: [], content } })
// await messenger.broadcastEvent({ receiverPubkeys, event: signedNostrEvent })
// await messenger.broadcastNymRumor({ rumor: { kind, tags: [], content } })
// await messenger.broadcastNymEvent({ event: signedNostrEvent })
// await messenger.update({ channels: [{ signer: privateChannelSigner, relays, seeders: nextOptionalSeederPubkeys }] })
// await messenger.clearChannel(channelPubkey)
//
// Missed-message recovery:
// - Each watched channel stores lastSeenAt/lastWatchedAt in IndexedDB.
// - First watch scans the recovery window; reload resumes persisted gaps/checkpoints.
// - Browser offline/online events add explicit offline ranges with a small skew.
// - Recovery defaults to 7 days and can be overridden per channel; zero disables durable recovery.
// - Channel state not actively leased or watched within the configured stale window is pruned.
// - The recovering asker reads relays first, then asks seeders for relay-uncovered intervals and the unproven left edge.
// - record.covered means relay/EOSE coverage; record.asked means an ask publication received at least one relay ACK.
// - Asked ranges are removed from persisted offlineRanges and advance askedThrough; no reply is awaited.
// - Priority/tail recovery uses only recently present seeders. Full recovery tries every configured seeder.
// - Seeder presence announcements occur every 10min; auto-discovered seeders are capped to the 8 most recently active.
// - Seeder/watchtower channels store reconstructed router events in a separate IndexedDB queue and auto-reply to recovery asks.
// - Seeder replies stream compact routers with createMissingMessageReplyPacker({ messenger, question }).update(seed), then finalize(optionalLastSeed).
// - For other event-list replies, use createEventReplyPacker({ messenger, question, code }).update(event).

import { createAbortableSemaphore } from '../helpers/abortable-semaphore.js'
import { mergeRanges, subtractRanges, intersectRanges } from '../helpers/ranges.js'
import * as privateMessage from '../private-message/index.js'
import { isOnline, onOnline } from '../network/index.js'
import { isRetryableRelayFailure, isReplaceableRelayFailure } from '../relay/index.js'
import { createPauseRecovery, isRecoverableStorageFailure } from './helpers/pause-recovery.js'
import { backgroundSigner } from './helpers/background-signer.js'
import { createPublicationRelayHealth } from './helpers/publication-relay-health.js'
import { createSendRelayRouting, normalizeFallbackRelays, normalizeFallbackDelay, relayCircuitError } from './helpers/send-routing.js'
import { createPrivateMessengerErrorReporter } from './helpers/error-reporting.js'
import { incompleteFetchError } from '../private-channel/helpers/fetch-error.js'
import { recoveryRetryDelay, isPermanentRecoveryError } from './helpers/recovery-retry.js'
import { assertMessagePublished, publicationFailureDiagnostic, sanitizePublicationError } from './helpers/publication.js'
import { normalizeRelayUrl } from '../url/index.js'
import { deliveryInfo } from '../private-channel/helpers/rumor.js'
import { normalizePreparedPublications } from '../private-channel/helpers/prepared.js'
import { migrateMessageQueue } from './services/migrate-message-queue.js'
import { createPendingDecryption, pendingContentKeyGroup, pendingMissingContentKeyGroup } from './services/pending-decryption.js'
import { createDecryptionScheduler } from './services/decryption-scheduler.js'
import { decryptionError, isDeferredDecryptionError } from '../private-channel/helpers/decryption-error.js'
import { bytesToHex } from '../base16/index.js'
import { bytesToBase64 } from '../base64/index.js'
import { sha256 } from '@noble/hashes/sha2.js'
import { ValidationError } from '../error/index.js'
import { getRelaysByPubkey, pickRelaysForPubkeys, subscribeRelayListUpdates, relayPool } from '../relay/index.js'
import * as privateChannel from '../private-channel/index.js'
import { DEFAULT_RECEIVED_CHUNK_TTL_MS } from '../private-channel/services/received-chunks.js'
import { createQueue } from '../idb-queue/index.js'
import { classifyEvent, isEphemeralEvent } from '../event/index.js'
import { createChannelStateStore } from './services/channel-state.js'
import { normalizeIdempotencyKey, readIdempotencyKey } from '../private-message/helpers/idempotency.js'
import { eventCreatedAtMs, readMilliseconds } from '../private-message/helpers/timestamp.js'
import { DEFAULT_STALE_CHANNEL_SECONDS, FILE_CHUNKS_REPLY_CODE, FILE_CHUNKS_REQUEST_CODE } from './constants/index.js'
import {
  activatePrivateMessengerStorage,
  DEFAULT_IDENTITY_STORAGE_RETENTION_SECONDS,
  maintainPrivateMessengerStorage,
  PRIVATE_MESSENGER_STORAGE_HEARTBEAT_MS,
  PRIVATE_MESSENGER_STORAGE_MAINTENANCE_MS,
  readPrivateMessengerStorage,
  releasePrivateMessengerStorage
} from './services/storage-maintenance.js'
import {
  compactSeedNymCarriers,
  compactSeedRouterRows,
  createEventReplyPacker,
  createMissingMessageReplyPacker,
  MISSING_MESSAGES_ASK_CODE,
  MISSING_MESSAGES_REPLY_CODE,
  NYM_CARRIER_SEED_RECORD_TYPE,
  ROUTER_SEED_RECORD_TYPE,
  routerSeedRowKey,
  SEEDER_PRESENCE_CODE
} from './recovery/index.js'

export { DEFAULT_STALE_CHANNEL_SECONDS } from './constants/index.js'
export { DEFAULT_IDENTITY_STORAGE_RETENTION_SECONDS } from './services/storage-maintenance.js'
export {
  compactSeedNymCarriers,
  compactSeedRouterRows,
  createEventReplyPacker,
  createMissingMessageReplyPacker,
  MISSING_MESSAGES_ASK_CODE,
  MISSING_MESSAGES_REPLY_CODE,
  NYM_CARRIER_SEED_RECORD_TYPE,
  ROUTER_SEED_RECORD_TYPE,
  routerSeedRowKey,
  SEEDER_PRESENCE_CODE
} from './recovery/index.js'

const DEFAULT_OFFLINE_RECOVERY_SECONDS = 7 * 24 * 60 * 60
const MAX_OFFLINE_RECOVERY_SECONDS = Math.floor(Number.MAX_SAFE_INTEGER / 1000)
const RECOVERY_STORAGE_BATCH_SIZE = 100
const SEED_QUEUE_UPSERT_ATTEMPTS = 5
const STORAGE_POLICY_BROADCAST_CHANNEL = 'libp2r2p:private-messenger:storage-policy'
const DEFAULT_OFFLINE_SKEW_SECONDS = 30
const DEFAULT_RELOAD_GAP_DELAY_MS = 500
const DEFAULT_SEEDER_PRESENCE_INTERVAL_MS = 10 * 60 * 1000
const SEEDER_PRESENCE_COALESCE_MS = 250
const SEEDER_PRESENCE_MAX_PENDING = 4096
const DEFAULT_SEEDER_ONLINE_SECONDS = 20 * 60
const DEFAULT_MAX_DYNAMIC_RECOVERY_SEEDERS = 8
const DEFAULT_MESSAGE_QUEUE_MAX_BYTES = 16 * 1024 * 1024 // 16 MiB
const DEFAULT_SEED_QUEUE_MAX_BYTES = 64 * 1024 * 1024 // 64 MiB
const MESSAGE_QUEUE_HIGH_WATER_RATIO = 0.7
const MESSAGE_QUEUE_LOW_WATER_RATIO = 0.5
const SEED_KEY = '__p2r2pSeedKey'
const SEED_TIME = '__p2r2pSeedTime'
const COALESCING_INDEX = 'byCoalescingKey'
const DELIVERY_PRIORITY_INDEX = 'byDeliveryPriority'
const COALESCING_DIGEST = /^[0-9a-f]{64}$/
const COALESCING_KEEP = new Set(['oldest', 'latest'])
const CAPACITY_EGRESS = Symbol('capacityEgress')
const DEDUPE_TYPES = new Set(['ask', 'reply', 'tell', 'yell'])
const DELIVERY_PRIORITY = Object.freeze({
  lowest: 0,
  lower: 1,
  normal: 2
})
const DELIVERY_PRIORITY_NAMES = new Set(Object.keys(DELIVERY_PRIORITY))
const DEFAULT_RESERVE_PRIORITIES = Object.freeze([
  DELIVERY_PRIORITY.normal,
  DELIVERY_PRIORITY.lower,
  DELIVERY_PRIORITY.lowest
])
const NON_SEEDABLE_PROTOCOL_CODES = new Set([
  SEEDER_PRESENCE_CODE,
  MISSING_MESSAGES_ASK_CODE,
  MISSING_MESSAGES_REPLY_CODE,
  FILE_CHUNKS_REQUEST_CODE,
  FILE_CHUNKS_REPLY_CODE
])

function assertSeedableOption (seedable) {
  if (typeof seedable !== 'boolean') throw new ValidationError('INVALID_SEEDABLE')
}

function resolvedMessageCode (message, code) {
  if (message && typeof message === 'object' && message.code != null) return String(message.code)
  return code == null ? '' : String(code)
}

function normalizeReservePriorities (priorities) {
  if (priorities === undefined) return DEFAULT_RESERVE_PRIORITIES
  if (!Array.isArray(priorities) || !priorities.length) {
    throw new ValidationError('INVALID_DELIVERY_PRIORITIES')
  }
  const seen = new Set()
  const mapped = []
  for (const name of priorities) {
    if (typeof name !== 'string' || !DELIVERY_PRIORITY_NAMES.has(name)) {
      throw new ValidationError('INVALID_DELIVERY_PRIORITIES')
    }
    if (seen.has(name)) continue
    seen.add(name)
    mapped.push(DELIVERY_PRIORITY[name])
  }
  return mapped
}
const PROVENANCE_PRIORITY = {
  signed: 2,
  direct: 1,
  hearsay: 0
}
const TIMESTAMPED_PRIVATE_MESSAGE_KINDS = new Set([
  privateMessage.ASK_KIND,
  privateMessage.REPLY_KIND,
  privateMessage.TELL_KIND
])
const MESSAGE_QUEUE_INDEXES = {
  byChannel: 'channelPubkey',
  [COALESCING_INDEX]: 'coalescingKey',
  [DELIVERY_PRIORITY_INDEX]: 'deliveryPriority',
  byChannelTypeEventId: {
    keyPath: ['channelPubkey', 'type', 'event.id', 'provenance'],
    unique: true
  }
}
const SEED_QUEUE_INDEXES = {
  byChannel: 'channelPubkey',
  bySeedKey: { keyPath: SEED_KEY, unique: true },
  byChannelTime: ['channelPubkey', SEED_TIME],
  byTime: SEED_TIME
}

function isQueueCapacityError (error) {
  return error?.code === 'QUEUE_CAPACITY_EXCEEDED' || error?.message === 'QUEUE_CAPACITY_EXCEEDED'
}

function isPausedError (error) {
  return error?.code === 'PRIVATE_MESSENGER_PAUSED' ||
    error?.code === 'PRIVATE_MESSENGER_CAPACITY_PAUSED' ||
    error?.message === 'PRIVATE_MESSENGER_PAUSED' ||
    error?.message === 'PRIVATE_MESSENGER_CAPACITY_PAUSED'
}

function capacityPausedError () {
  return Object.assign(new Error('PRIVATE_MESSENGER_CAPACITY_PAUSED'), {
    code: 'PRIVATE_MESSENGER_CAPACITY_PAUSED',
    pauseReasons: ['capacity'],
    retryWhenAvailable: true
  })
}

function expiredCapacityEgress () {
  return Object.assign(new Error('INBOX_DELIVERY_EXPIRED'), {
    code: 'INBOX_DELIVERY_EXPIRED',
    retryWhenAvailable: true
  })
}

function ownershipLostError (reason) {
  return Object.assign(new Error('INBOX_DELIVERY_LOST'), {
    code: 'INBOX_DELIVERY_LOST',
    queueFailure: reason || '',
    retryWhenAvailable: true
  })
}

function isCapacityPressureError (error) {
  return error?.code === 'PRIVATE_MESSENGER_CAPACITY_PRESSURE'
}

function isExpectedRecoveryPause (error, controller) {
  return isPausedError(error) || isCapacityPressureError(error) ||
    isPausedError(controller?.signal?.reason) || isCapacityPressureError(controller?.signal?.reason)
}

function inboxCapacityLimits (maxBytes) {
  if (maxBytes === Infinity) {
    return { highWaterBytes: Infinity, resumeAtBytes: 0, maxBytes: Infinity }
  }
  if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) {
    return { highWaterBytes: 0, resumeAtBytes: 0, maxBytes: 0 }
  }
  return {
    highWaterBytes: Math.max(1, Math.floor(maxBytes * MESSAGE_QUEUE_HIGH_WATER_RATIO)),
    resumeAtBytes: Math.max(1, Math.floor(maxBytes * MESSAGE_QUEUE_LOW_WATER_RATIO)),
    maxBytes
  }
}

async function annotateQueueCapacityError (error, queue, getCapacity) {
  if (!isQueueCapacityError(error)) return error
  let capacity = {}
  try {
    capacity = await getCapacity?.() || {}
  } catch {
    // Preserve the original queue failure even if a follow-up snapshot fails.
  }
  const value = key => Number.isSafeInteger(error?.[key])
    ? error[key]
    : Number.isSafeInteger(capacity?.[key]) ? capacity[key] : undefined
  return Object.assign(error, {
    code: 'QUEUE_CAPACITY_EXCEEDED',
    queue,
    ...(value('requiredBytes') == null ? {} : { requiredBytes: value('requiredBytes') }),
    ...(value('usedBytes') == null ? {} : { usedBytes: value('usedBytes') }),
    ...(value('maxBytes') == null ? {} : { maxBytes: value('maxBytes') })
  })
}
const encoder = new TextEncoder()
const noContentKeys = async () => ({})

export const RECOVERY_RELAY_RETRY_LIMITS = Object.freeze({
  partial: 3,
  emptyEose: 6,
  allFailed: 10
})
const RECOVERY_ONLINE_CACHE_MS = 5000
const DEFAULT_PRIORITY_TAIL_SECONDS = 6 * 3600
const DEFAULT_PRIORITY_TTL_MS = 10 * 60 * 1000
const DEFAULT_PRIORITY_HEDGE_DELAY_MS = 500
const DEFAULT_PRIORITY_HEDGE_RELAYS = 2

function textToBase64 (text) {
  return bytesToBase64(encoder.encode(text))
}

function defaultOnError (err) {
  console.warn('private-messenger failed', err?.message ?? err)
}

function nowSeconds () {
  return Math.floor(Date.now() / 1000)
}

function replyExpirationSeconds (defaultSeconds, expiresAt, nowMs) {
  if (expiresAt === undefined) return defaultSeconds
  if (!Number.isSafeInteger(expiresAt) || expiresAt <= 0) {
    throw new ValidationError('INVALID_EXPIRES_AT')
  }
  const now = Math.floor(nowMs / 1000)
  if (expiresAt <= now) throw new ValidationError('QUESTION_EXPIRED')
  return Math.min(defaultSeconds, expiresAt - now)
}

function normalizeOfflineRecoverySeconds (value) {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_OFFLINE_RECOVERY_SECONDS) {
    throw new ValidationError('INVALID_OFFLINE_RECOVERY_SECONDS')
  }
  return value
}

function normalizeStaleChannelSeconds (value) {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_OFFLINE_RECOVERY_SECONDS) {
    throw new ValidationError('INVALID_STALE_CHANNEL_SECONDS')
  }
  return value
}

function normalizeIdentityStorageRetentionSeconds (value) {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_OFFLINE_RECOVERY_SECONDS) {
    throw new ValidationError('INVALID_IDENTITY_STORAGE_RETENTION_SECONDS')
  }
  return value
}

function uniq (values) {
  return [...new Set((values || []).filter(Boolean))]
}

function normalizeAutoDeletionCapability (value) {
  if (typeof value !== 'boolean') throw new ValidationError('AUTO_DELETION_CAPABILITY_BOOLEAN_REQUIRED')
  return value
}

function isPlainObject (value) {
  return value && typeof value === 'object' && !Array.isArray(value)
}

function parseJson (raw, fallback) {
  try { return JSON.parse(raw || '') } catch { return fallback }
}

function areStateValuesEqual (left, right) {
  return JSON.stringify(left) === JSON.stringify(right)
}

function doesModeStoreRecoverySeeds (mode) {
  return mode === 'seeder' || mode === 'watchtower'
}

function randomStorageLeaseId () {
  if (globalThis.crypto?.randomUUID) return globalThis.crypto.randomUUID()
  const bytes = globalThis.crypto?.getRandomValues?.(new Uint8Array(16))
  if (bytes) return [...bytes].map(value => value.toString(16).padStart(2, '0')).join('')
  return `${Date.now().toString(36)}:${Math.random().toString(36).slice(2)}`
}

export class PrivateMessenger {
  static maintainStorage ({
    indexedDB = globalThis.indexedDB,
    temporaryStorageArea = globalThis.sessionStorage
  } = {}) {
    return maintainPrivateMessengerStorage({ indexedDB, temporaryStorageArea })
  }

  constructor ({
    fallbackRelays = [],
    fallbackDelayMs = null,
    offlineRecoverySeconds = DEFAULT_OFFLINE_RECOVERY_SECONDS,
    staleChannelSeconds = DEFAULT_STALE_CHANNEL_SECONDS,
    identityStorageRetentionSeconds = DEFAULT_IDENTITY_STORAGE_RETENTION_SECONDS,
    offlineSkewSeconds = DEFAULT_OFFLINE_SKEW_SECONDS,
    reloadGapDelayMs = DEFAULT_RELOAD_GAP_DELAY_MS,
    seederPresenceIntervalMs = DEFAULT_SEEDER_PRESENCE_INTERVAL_MS,
    seederOnlineSeconds = DEFAULT_SEEDER_ONLINE_SECONDS,
    priorityTailSeconds = DEFAULT_PRIORITY_TAIL_SECONDS,
    priorityTtlMs = DEFAULT_PRIORITY_TTL_MS,
    priorityHedgeDelayMs = DEFAULT_PRIORITY_HEDGE_DELAY_MS,
    priorityHedgeRelays = DEFAULT_PRIORITY_HEDGE_RELAYS,
    deferColdRecovery = false,
    maxDynamicRecoverySeeders = DEFAULT_MAX_DYNAMIC_RECOVERY_SEEDERS,
    messageQueueMaxBytes = DEFAULT_MESSAGE_QUEUE_MAX_BYTES,
    seedQueueMaxBytes = DEFAULT_SEED_QUEUE_MAX_BYTES,
    seedStorage,
    _pendingSeedRecords = () => [],
    temporaryStorageArea = globalThis.sessionStorage,
    autoDeletionCapability = true,
    _indexedDB = globalThis.indexedDB,
    useContentKeys = true,
    pendingDecryptionReady = true,
    onContentKeyChange,
    onMessageQueued,
    onStateChanged,
    onDebug,
    onError = defaultOnError,
    resolveInboundCoalescing,
    resolveInboundPriority,
    resolveInboundSeedable,
    admitInboundPeer,
    _privateMessage = privateMessage,
    _privateChannel = privateChannel,
    _getRelaysByPubkey = getRelaysByPubkey,
    _pickRelaysForPubkeys = pickRelaysForPubkeys,
    _subscribeRelayListUpdates = subscribeRelayListUpdates,
    _isOnline = isOnline,
    _waitForForeground,
    _observeForeground,
    _now = Date.now,
    _onOnline = onOnline,
    _random = Math.random,
    _setTimeout = globalThis.setTimeout.bind(globalThis),
    _clearTimeout = globalThis.clearTimeout.bind(globalThis),
    _setInterval = globalThis.setInterval.bind(globalThis),
    _clearInterval = globalThis.clearInterval.bind(globalThis),
    _storageSetInterval = globalThis.setInterval.bind(globalThis),
    _storageClearInterval = globalThis.clearInterval.bind(globalThis),
    _BroadcastChannel = _indexedDB === globalThis.indexedDB ? globalThis.BroadcastChannel : undefined
  } = {}) {
    if (onStateChanged != null && typeof onStateChanged !== 'function') throw new ValidationError('INVALID_ON_STATE_CHANGED')
    if (typeof pendingDecryptionReady !== 'boolean') throw new ValidationError('INVALID_PENDING_DECRYPTION_READY')
    if (resolveInboundCoalescing != null && typeof resolveInboundCoalescing !== 'function') {
      throw new ValidationError('INVALID_RESOLVE_INBOUND_COALESCING')
    }
    if (resolveInboundPriority != null && typeof resolveInboundPriority !== 'function') {
      throw new ValidationError('INVALID_RESOLVE_INBOUND_PRIORITY')
    }
    if (resolveInboundSeedable != null && typeof resolveInboundSeedable !== 'function') {
      throw new ValidationError('INVALID_RESOLVE_INBOUND_SEEDABLE')
    }
    if (admitInboundPeer != null && typeof admitInboundPeer !== 'function') {
      throw new ValidationError('INVALID_ADMIT_INBOUND_PEER')
    }
    this.fallbackRelays = normalizeFallbackRelays(fallbackRelays)
    this.fallbackDelayMs = normalizeFallbackDelay(fallbackDelayMs)
    this.offlineRecoverySeconds = normalizeOfflineRecoverySeconds(offlineRecoverySeconds)
    this.staleChannelSeconds = normalizeStaleChannelSeconds(staleChannelSeconds)
    this.identityStorageRetentionSeconds = normalizeIdentityStorageRetentionSeconds(identityStorageRetentionSeconds)
    this.offlineSkewSeconds = offlineSkewSeconds
    this.reloadGapDelayMs = reloadGapDelayMs
    this.seederPresenceIntervalMs = seederPresenceIntervalMs
    this.seederOnlineSeconds = seederOnlineSeconds
    this.priorityTailSeconds = Number.isFinite(priorityTailSeconds) && priorityTailSeconds >= 0
      ? Math.floor(priorityTailSeconds)
      : DEFAULT_PRIORITY_TAIL_SECONDS
    this.priorityTtlMs = Number.isFinite(priorityTtlMs) && priorityTtlMs > 0
      ? Math.floor(priorityTtlMs)
      : DEFAULT_PRIORITY_TTL_MS
    this.priorityHedgeDelayMs = Number.isFinite(priorityHedgeDelayMs) && priorityHedgeDelayMs >= 0
      ? Math.floor(priorityHedgeDelayMs)
      : DEFAULT_PRIORITY_HEDGE_DELAY_MS
    const hedgeRelays = Math.floor(Number(priorityHedgeRelays))
    this.priorityHedgeRelays = Number.isSafeInteger(hedgeRelays) && hedgeRelays >= 1
      ? Math.min(hedgeRelays, 3)
      : DEFAULT_PRIORITY_HEDGE_RELAYS
    if (typeof deferColdRecovery !== 'boolean') throw new ValidationError('INVALID_DEFER_COLD_RECOVERY')
    this.deferColdRecovery = deferColdRecovery
    this.maxDynamicRecoverySeeders = maxDynamicRecoverySeeders
    this.messageQueueMaxBytes = messageQueueMaxBytes
    this.seedQueueMaxBytes = seedQueueMaxBytes
    this.seedStorage = seedStorage
    this._pendingSeedRecords = _pendingSeedRecords
    this.temporaryStorageArea = temporaryStorageArea
    this.autoDeletionCapability = normalizeAutoDeletionCapability(autoDeletionCapability)
    this._indexedDB = _indexedDB
    this.useContentKeys = useContentKeys
    this.onContentKeyChange = onContentKeyChange
    this.onStateChanged = onStateChanged
    this.statusFingerprint = null
    this.automaticPauses = new Set()
    this.pendingStorageWrites = new Map()
    this.pauseRecoveries = new Map()
    this.watchRecoveries = new Map()
    this.pauseOnlineWork = null
    this.pauseOnlineController = null
    this._onOnline = _onOnline
    this._random = _random
    this.onMessageQueued = onMessageQueued
    this.onDebug = onDebug
    this.resolveInboundCoalescing = resolveInboundCoalescing
    this.resolveInboundPriority = resolveInboundPriority
    this.resolveInboundSeedable = resolveInboundSeedable
    this.admitInboundPeer = admitInboundPeer
    this._privateMessage = _privateMessage.createPrivateMessageSession?.() ?? _privateMessage
    this._privateChannel = _privateChannel
    this._getRelaysByPubkey = _getRelaysByPubkey
    this._pickRelaysForPubkeys = _pickRelaysForPubkeys
    this._subscribeRelayListUpdates = _subscribeRelayListUpdates
    this._isOnline = _isOnline
    this._waitForForeground = _waitForForeground
    this.publicationRelayHealth = createPublicationRelayHealth({ now: _now })
    this.sendRoutingLifetime = new AbortController()
    this.sendRoutingPause = new AbortController()
    this._now = _now
    this._setTimeout = _setTimeout
    this._clearTimeout = _clearTimeout
    this._setInterval = _setInterval
    this._clearInterval = _clearInterval
    this._storageSetInterval = _storageSetInterval
    this._storageClearInterval = _storageClearInterval
    this._BroadcastChannel = _BroadcastChannel

    this.userSigner = null
    this.contentKeySigner = null
    this.nymSigner = null
    this.userPubkey = ''
    this.contentKeyPubkey = ''
    this.prefix = ''
    this.queue = null
    this.seedQueue = null
    this.stateStore = null
    this.state = { channels: {} }
    this.stateWriteTail = Promise.resolve()
    this.stateWriteError = null
    this.extensions = new Set()
    this.channels = new Map()
    this.stopByChannel = new Map()
    this.desiredChannels = new Set()
    this.pauseReasons = new Set()
    this.onError = createPrivateMessengerErrorReporter({
      report: typeof onError === 'function' ? onError : () => {},
      now: _now,
      status: () => this.readStatus()
    })
    this.deliveries = new Set()
    this.deliveryReads = new Set()
    this.deliveryWaiters = new Set()
    this.recoveries = new Map()
    this.recoveryAdmission = createAbortableSemaphore(2)
    this.recoveryControllers = new Set()
    this.recoveryRanges = new Map()
    this.recoveryPriority = new Map()
    this.recoveryOnline = { at: 0, value: true }
    this.channelBackground = new Map()
    // At most one queued job exists per configured channel. Keep setup below
    // foreground demand; history has its own independent admission limits.
    this.channelSetupAdmission = createAbortableSemaphore(3, () => {}, { maxQueued: Infinity })
    this.presenceAdmission = createAbortableSemaphore(1, () => {}, { maxQueued: Infinity })
    this.updateTail = Promise.resolve()
    this.pauseRevisions = new Map()
    this.capacityTimer = null
    this.capacityCheck = null
    this.capacityRequiredBytes = 0
    this.capacityResumeAtBytes = 0
    this.reloadGapTimers = new Map()
    this.liveInterruptions = new Map()
    this.liveRecoveryTimers = new Map()
    this.subscriptionDebugKeys = new Set()
    this.channelDebugRefs = new Map()
    this.nextChannelDebugRef = 0
    this.watchRevisionByChannel = new Map()
    this.presenceTimers = new Map()
    this.presenceJobs = new Map()
    this.pendingSeederPresence = new Map()
    this.seederPresenceFlushTimer = null
    this.seedQueueOperationTail = Promise.resolve()
    this.stopRelayListWatcher = null
    this.relayListWatcherPubkey = ''
    this.relayListRefreshPromise = null
    this.stopOnline = null
    this.stopOffline = null
    this.queueOperationTail = Promise.resolve()
    this.storageActive = false
    this.storageLeaseId = randomStorageLeaseId()
    this.lastStorageTouch = 0
    this.storageTouchPromise = null
    this.storageHeartbeatTimer = null
    this.storageMaintenanceTimer = null
    this.storageMaintenancePromise = null
    this.storagePolicyRevision = 0
    this.storagePolicyNeedsApply = false
    this.storagePolicyBroadcast = null
    this.storagePolicyRefreshTail = Promise.resolve()
    this.closePromise = null
    this.initSettledPromise = null
    this.initialized = false
    this.pendingDecryptionReady = pendingDecryptionReady
    this.decryptionScheduler = createDecryptionScheduler({ ready: pendingDecryptionReady, now: _now, setTimer: _setTimeout, clearTimer: _clearTimeout })
    this.stopDecryptionForeground = _observeForeground?.(active => this.decryptionScheduler.foreground(active))
    this.notifyStatus()
  }

  async init ({ userSigner, contentKeySigner, nymSigner, channels = [], relays = [], mode = 'leecher' }) {
    if (!userSigner?.getPublicKey) throw new ValidationError('USER_SIGNER_REQUIRED')
    this.assertOpen()
    if (this.initSettledPromise) throw new Error('PRIVATE_MESSENGER_INIT_IN_PROGRESS')
    if (this.initialized) throw new Error('PRIVATE_MESSENGER_ALREADY_INITIALIZED')
    let settleInit
    const initSettledPromise = new Promise(resolve => { settleInit = resolve })
    this.initSettledPromise = initSettledPromise
    try {
      this.userSigner = userSigner
      this.contentKeySigner = contentKeySigner || null
      this.nymSigner = nymSigner || null
      this.userPubkey = await userSigner.getPublicKey()
      this.prefix = `libp2r2p:private-messenger:${this.userPubkey}`
      const storageSnapshot = await activatePrivateMessengerStorage({
        userPubkey: this.userPubkey,
        leaseId: this.storageLeaseId,
        activeChannelPubkeys: [],
        storagePolicy: {
          staleChannelSeconds: this.staleChannelSeconds,
          identityStorageRetentionSeconds: this.identityStorageRetentionSeconds
        },
        indexedDB: this._indexedDB
      })
      this.applyStoragePolicySnapshot(storageSnapshot)
      this.storageActive = true
      this.lastStorageTouch = Date.now()
      this.startStoragePolicyBroadcast()
      this.assertOpen()
      await PrivateMessenger.maintainStorage({
        indexedDB: this._indexedDB,
        temporaryStorageArea: this.temporaryStorageArea
      })
      this.assertOpen()
      this.contentKeyPubkey = await this.contentKeySigner?.getPublicKey?.() || ''
      this.assertOpen()
      await migrateMessageQueue(this._indexedDB, this.prefix)
      this.queue = await createQueue({
        prefix: this.prefix,
        indexes: MESSAGE_QUEUE_INDEXES,
        maxBytes: this.messageQueueMaxBytes,
        evictionPolicy: 'reject',
        indexedDB: this._indexedDB
      })
      this.assertOpen()
      this.pendingDecryption = await createPendingDecryption({
        prefix: this.prefix, indexedDB: this._indexedDB,
        report: detail => this.debug('pending-decryption', detail)
      })
      try { await this.pendingDecryption.cleanupSuspended?.() } catch (error) { this.onError?.(error) }
      this.seedQueue = this.seedStorage
        ? null
        : await createQueue({
          prefix: `${this.prefix}:seeds`,
          indexes: SEED_QUEUE_INDEXES,
          maxBytes: this.seedQueueMaxBytes,
          evictionPolicy: 'fifo',
          indexedDB: this._indexedDB
        })
      this.assertOpen()
      this.stateStore = await createChannelStateStore({
        prefix: this.prefix,
        indexedDB: this._indexedDB
      })
      this.assertOpen()
      const initialCapacity = await this.queue.getCapacity()
      if (initialCapacity.usedBytes >= inboxCapacityLimits(initialCapacity.maxBytes).highWaterBytes) {
        const pressure = await this.beginCapacityPressure(initialCapacity)
        try { this.onError?.(pressure) } catch {}
      }
      this.startStorageMaintenance()
      this.state = { channels: await this.stateStore.load() }
      await this.update({ userSigner, contentKeySigner, nymSigner: this.nymSigner, channels, relays, mode })
      this.initialized = true
      this.retryPendingDecryptions().catch(error => this.onError?.(error))
      await this.refreshAndApplyStoragePolicy()
      this.broadcastStoragePolicyChange()
      return this
    } catch (err) {
      this.decryptionRetry?.controller.abort(err)
      await Promise.allSettled([this.decryptionRetry?.work])
      this.stopStorageMaintenance()
      this.stopStoragePolicyBroadcast()
      try { await this.queueOperationTail } catch {}
      try { await this.stateWriteTail } catch {}
      await Promise.allSettled([
        this.queue?.close?.(),
        this.pendingDecryption?.close(),
        this.seedQueue?.close?.(),
        this.stateStore?.close?.()
      ])
      if (this.storageActive) {
        try {
          await releasePrivateMessengerStorage({
            userPubkey: this.userPubkey,
            leaseId: this.storageLeaseId,
            indexedDB: this._indexedDB
          })
        } catch {}
      }
      this.storageActive = false
      this.initialized = false
      throw err
    } finally {
      settleInit()
      if (this.initSettledPromise === initSettledPromise) this.initSettledPromise = null
    }
  }

  assertOpen () {
    if (this.closePromise) throw new Error('PRIVATE_MESSENGER_CLOSED')
  }

  applyStoragePolicySnapshot (snapshot) {
    if (!snapshot) return false
    const staleChannelSeconds = normalizeStaleChannelSeconds(snapshot.staleChannelSeconds)
    const identityStorageRetentionSeconds = normalizeIdentityStorageRetentionSeconds(
      snapshot.identityStorageRetentionSeconds
    )
    const policyRevision = Math.max(0, Number(snapshot.policyRevision) || 0)
    const changed = this.staleChannelSeconds !== staleChannelSeconds ||
      this.identityStorageRetentionSeconds !== identityStorageRetentionSeconds
    this.staleChannelSeconds = staleChannelSeconds
    this.identityStorageRetentionSeconds = identityStorageRetentionSeconds
    this.storagePolicyRevision = policyRevision
    if (changed && this.initialized) this.storagePolicyNeedsApply = true
    return changed
  }

  startStoragePolicyBroadcast () {
    if (this.storagePolicyBroadcast || typeof this._BroadcastChannel !== 'function') return
    try {
      const channel = new this._BroadcastChannel(STORAGE_POLICY_BROADCAST_CHANNEL)
      channel.unref?.()
      channel.onmessage = event => {
        const message = event?.data
        if (message?.userPubkey !== this.userPubkey) return
        if (!Number.isSafeInteger(message.policyRevision) || message.policyRevision <= (this.storagePolicyRevision || 0)) return
        this.refreshAndApplyStoragePolicy().catch(err => {
          try { this.onError?.(err) } catch {}
        })
      }
      this.storagePolicyBroadcast = channel
    } catch {}
  }

  stopStoragePolicyBroadcast () {
    const channel = this.storagePolicyBroadcast
    this.storagePolicyBroadcast = null
    if (!channel) return
    channel.onmessage = null
    channel.close?.()
  }

  broadcastStoragePolicyChange () {
    try {
      this.storagePolicyBroadcast?.postMessage({
        userPubkey: this.userPubkey,
        policyRevision: this.storagePolicyRevision || 0
      })
    } catch (err) {
      try { this.onError?.(err) } catch {}
    }
  }

  async readStoragePolicySnapshot () {
    if (!this.userPubkey) return null
    const snapshot = await readPrivateMessengerStorage({
      userPubkey: this.userPubkey,
      indexedDB: this._indexedDB
    })
    this.applyStoragePolicySnapshot(snapshot)
    return snapshot
  }

  async applyPendingStoragePolicy () {
    if (!this.storagePolicyNeedsApply || !this.initialized || this.closePromise) return false
    this.storagePolicyNeedsApply = false
    try {
      const channels = [...this.channels.values()]
      await this.applyRecoveryPolicies(channels)
      await this.cleanupStaleChannels()
      const pubkeys = [...this.desiredChannels]
      if (pubkeys.length) {
        await this.stopWatches(pubkeys)
        await this.watch(pubkeys)
      }
      await this.reconcilePresencePublishers()
      return true
    } catch (err) {
      this.storagePolicyNeedsApply = true
      throw err
    }
  }

  refreshAndApplyStoragePolicy () {
    const previous = this.storagePolicyRefreshTail || Promise.resolve()
    const refresh = previous.catch(() => {}).then(async () => {
      await this.readStoragePolicySnapshot()
      return this.applyPendingStoragePolicy()
    })
    this.storagePolicyRefreshTail = refresh
    return refresh
  }

  startStorageMaintenance () {
    if (this.storageHeartbeatTimer || this.storageMaintenanceTimer) return
    this.storageHeartbeatTimer = this._storageSetInterval(() => (
      this.runStorageHeartbeat().catch(err => {
        try { this.onError?.(err) } catch {}
      })
    ), PRIVATE_MESSENGER_STORAGE_HEARTBEAT_MS)
    this.storageMaintenanceTimer = this._storageSetInterval(
      () => this.runStorageMaintenance(),
      PRIVATE_MESSENGER_STORAGE_MAINTENANCE_MS
    )
    this.storageHeartbeatTimer?.unref?.()
    this.storageMaintenanceTimer?.unref?.()
  }

  stopStorageMaintenance () {
    if (this.storageHeartbeatTimer) this._storageClearInterval(this.storageHeartbeatTimer)
    if (this.storageMaintenanceTimer) this._storageClearInterval(this.storageMaintenanceTimer)
    this.storageHeartbeatTimer = null
    this.storageMaintenanceTimer = null
  }

  runStorageMaintenance () {
    if (this.storageMaintenancePromise) return this.storageMaintenancePromise
    const maintenance = (async () => {
      await PrivateMessenger.maintainStorage({
        indexedDB: this._indexedDB,
        temporaryStorageArea: this.temporaryStorageArea
      })
      await this.refreshAndApplyStoragePolicy()
      await this.cleanupStaleChannels()
      try { await this.pendingDecryption?.cleanupSuspended?.() } catch (error) { this.onError?.(error) }
      await this.pruneStoredSeeds()
    })().catch(err => {
      try { this.onError?.(err) } catch {}
    }).finally(() => {
      if (this.storageMaintenancePromise === maintenance) this.storageMaintenancePromise = null
    })
    this.storageMaintenancePromise = maintenance
    return maintenance
  }

  async runStorageHeartbeat () {
    await this.stampActiveChannelActivity()
    await this.touchStorageActivity({ force: true })
    await this.applyPendingStoragePolicy()
  }

  async touchStorageActivity ({ force = false } = {}) {
    if (!this.storageActive || this.closePromise) return false
    if (this.storageTouchPromise) return this.storageTouchPromise
    const now = Date.now()
    if (!force && now - this.lastStorageTouch < PRIVATE_MESSENGER_STORAGE_HEARTBEAT_MS) return false
    const previousTouch = this.lastStorageTouch
    this.lastStorageTouch = now
    const touch = activatePrivateMessengerStorage({
      userPubkey: this.userPubkey,
      leaseId: this.storageLeaseId,
      activeChannelPubkeys: [...this.channels.keys()],
      indexedDB: this._indexedDB,
      now
    }).then(snapshot => {
      this.applyStoragePolicySnapshot(snapshot)
      return true
    }, err => {
      this.lastStorageTouch = previousTouch
      throw err
    }).finally(() => {
      if (this.storageTouchPromise === touch) this.storageTouchPromise = null
    })
    this.storageTouchPromise = touch
    return touch
  }

  runQueueOperation (operation) {
    if (this.closePromise) return Promise.reject(new Error('PRIVATE_MESSENGER_CLOSED'))
    this.touchStorageActivity().catch(err => this.onError?.(err))
    const run = this.queueOperationTail.then(operation)
    this.queueOperationTail = run.catch(err => {
      if (!isPausedError(err)) {
        try { this.onError?.(err) } catch {}
      }
    })
    return run
  }

  queueIncoming (operation) {
    return this.runQueueOperation(operation)
  }

  runSeedQueueOperation (operation) {
    if (this.closePromise) return Promise.reject(new Error('PRIVATE_MESSENGER_CLOSED'))
    const run = this.seedQueueOperationTail.then(operation)
    this.seedQueueOperationTail = run.catch(() => {})
    return run
  }

  debug (action, detail = {}) {
    try {
      this.onDebug?.({ source: 'private-messenger', action, ...detail })
    } catch (err) {
      this.onError?.(err)
    }
  }

  debugOnce (key, action, detail = {}) {
    if (this.subscriptionDebugKeys.has(key)) return
    this.subscriptionDebugKeys.add(key)
    if (this.subscriptionDebugKeys.size > 256) {
      this.subscriptionDebugKeys.delete(this.subscriptionDebugKeys.values().next().value)
    }
    this.debug(action, detail)
  }

  channelDebugRef (pubkey) {
    let ref = this.channelDebugRefs.get(pubkey)
    if (!ref) {
      ref = `channel-${++this.nextChannelDebugRef}`
      this.channelDebugRefs.set(pubkey, ref)
    }
    return ref
  }

  debugSend (method, channelPubkey, detail = {}) {
    const receiverPubkeys = uniq(detail.receiverPubkeys || (detail.receiverPubkey ? [detail.receiverPubkey] : []))
    this.debug('send', {
      method,
      type: method,
      code: detail.code || '',
      channelPubkey,
      senderPubkey: this.userPubkey,
      receiverPubkey: detail.receiverPubkey || '',
      receiverPubkeys,
      receiverCount: receiverPubkeys.length
    })
  }

  async update (options = {}, { waitForBackground = false } = {}) {
    if (typeof waitForBackground !== 'boolean') throw new ValidationError('INVALID_WAIT_FOR_BACKGROUND')
    const work = this.updateTail.catch(() => {}).then(() => this.applyUpdate(options))
    this.updateTail = work
    const background = await work
    if (waitForBackground) await Promise.all(background)
    return this
  }

  async applyUpdate (options) {
    this.assertOpen()
    const {
      userSigner = this.userSigner,
      contentKeySigner = this.contentKeySigner,
      nymSigner = this.nymSigner,
      channels = [...this.channels.values()],
      relays = [],
      mode = 'leecher'
    } = options
    const readerIdentityChanged = userSigner !== this.userSigner || contentKeySigner !== this.contentKeySigner || nymSigner !== this.nymSigner
    const updatesStalePolicy = Object.hasOwn(options, 'staleChannelSeconds')
    const updatesIdentityPolicy = Object.hasOwn(options, 'identityStorageRetentionSeconds')
    let nextStaleChannelSeconds = updatesStalePolicy
      ? normalizeStaleChannelSeconds(options.staleChannelSeconds)
      : this.staleChannelSeconds
    let nextIdentityStorageRetentionSeconds = updatesIdentityPolicy
      ? normalizeIdentityStorageRetentionSeconds(options.identityStorageRetentionSeconds)
      : this.identityStorageRetentionSeconds
    if (userSigner && (userSigner !== this.userSigner || !this.userPubkey)) {
      const userPubkey = await userSigner.getPublicKey?.()
      if (!userPubkey) throw new ValidationError('USER_SIGNER_REQUIRED')
      if (this.userPubkey && userPubkey !== this.userPubkey) throw new ValidationError('USER_SIGNER_MISMATCH')
      this.userSigner = userSigner
    }
    if (contentKeySigner !== this.contentKeySigner || (!this.contentKeyPubkey && contentKeySigner)) {
      this.contentKeyPubkey = await contentKeySigner?.getPublicKey?.() || ''
    }
    this.contentKeySigner = contentKeySigner || null
    this.nymSigner = nymSigner || null
    const nextChannels = await this.normalizeChannels(channels, { relays, mode })
    this.assertOpen()
    const nextPubkeys = new Set(nextChannels.map(channel => channel.pubkey))
    const changedChannel = channel => {
      const previous = this.channels.get(channel.pubkey)
      return !previous || ['signer', 'readerSigner', 'readerPubkey', 'nymSigner', 'mode', 'usesNip65WatchRelays', 'offlineRecoverySeconds', 'autoDeletionCapability'].some(key => previous[key] !== channel[key]) ||
        ['relays', 'sendRelays', 'seeders'].some(key => JSON.stringify(previous[key]) !== JSON.stringify(channel[key]))
    }
    const changed = nextChannels.filter(channel => readerIdentityChanged || updatesStalePolicy || updatesIdentityPolicy || changedChannel(channel))
    const watchPubkeys = changed.filter(channel => !this.channels.has(channel.pubkey) || this.desiredChannels.has(channel.pubkey)).map(channel => channel.pubkey)
    const removedPubkeys = [...this.channels.keys()].filter(pubkey => !nextPubkeys.has(pubkey))
    const updatesStoragePolicy = updatesStalePolicy || updatesIdentityPolicy
    if (!changed.length && !removedPubkeys.length && !updatesStoragePolicy) return [...this.channelBackground.values()].map(job => job.work)

    if (updatesStoragePolicy) {
      const currentPolicy = await this.readStoragePolicySnapshot()
      if (!updatesStalePolicy) nextStaleChannelSeconds = currentPolicy?.staleChannelSeconds ?? this.staleChannelSeconds
      if (!updatesIdentityPolicy) {
        nextIdentityStorageRetentionSeconds = currentPolicy?.identityStorageRetentionSeconds ?? this.identityStorageRetentionSeconds
      }
    }

    if (removedPubkeys.length) {
      await this.stampChannelActivity(removedPubkeys)
      for (const pubkey of removedPubkeys) {
        this.dropRecoveryState(pubkey)
        this.channelDebugRefs.delete(pubkey)
      }
    }
    this.discardSeederPresence([
      ...removedPubkeys,
      ...changed.map(channel => channel.pubkey)
    ])

    const storageSnapshot = await activatePrivateMessengerStorage({
      userPubkey: this.userPubkey,
      leaseId: this.storageLeaseId,
      activeChannelPubkeys: [...nextPubkeys],
      storagePolicy: updatesStoragePolicy
        ? {
            staleChannelSeconds: nextStaleChannelSeconds,
            identityStorageRetentionSeconds: nextIdentityStorageRetentionSeconds
          }
        : undefined,
      indexedDB: this._indexedDB
    })
    this.applyStoragePolicySnapshot(storageSnapshot)
    this.lastStorageTouch = Date.now()
    if (updatesStoragePolicy) this.broadcastStoragePolicyChange()

    await this.unwatch(removedPubkeys)
    // Keep an established reader alive until private-message atomically
    // replaces it. Only obsolete setup/presence work is retired here.
    for (const pubkey of watchPubkeys) {
      this.cancelReloadGap(pubkey)
      this.cancelLiveRecovery(pubkey)
      this.channelBackground.get(pubkey)?.controller.abort()
      this.channelBackground.delete(pubkey)
      this.watchRevisionByChannel.set(pubkey, (this.watchRevisionByChannel.get(pubkey) || 0) + 1)
      this.stopPresencePublisher(pubkey)
    }
    for (const pubkey of removedPubkeys) this.channels.delete(pubkey)
    for (const channel of changed) this.channels.set(channel.pubkey, channel)

    // Incremental registration must not prune persisted channels whose signers
    // are still being prepared. Retention cleanup belongs to maintenance.
    await this.applyRecoveryPolicies(changed, { prune: !this.seedStorage })
    this.assertOpen()
    for (const pubkey of watchPubkeys) {
      this.desiredChannels.add(pubkey)
      this.recordRecoveryWindow(pubkey)
    }
    if (this.pauseReasons.size) this.recordInterruption(watchPubkeys)
    await this.flushStateWrites()
    this.ensureNetworkWatchers()
    if (this.storagePolicyRevision === storageSnapshot.policyRevision) {
      this.storagePolicyNeedsApply = false
    }
    return this.startChannelBackground(watchPubkeys)
  }

  async normalizeChannels (channels, defaults) {
    const out = []
    for (const entry of channels || []) {
      const channel = typeof entry === 'string' ? { pubkey: entry } : entry
      const signer = channel.signer || channel.privateChannelSigner || null
      const readerSigner = channel.readerSigner || channel.privateChannelReaderSigner || signer || null
      const nymSigner = channel.nymSigner || null
      const hasChannelRelays = Boolean(channel.relays?.length)
      const hasChannelSendRelays = Boolean(channel.sendRelays?.length)
      const hasDefaultRelays = Boolean(defaults.relays?.length)
      const pubkey = channel.pubkey || await signer?.getPublicKey?.()
      if (!pubkey) throw new ValidationError('CHANNEL_PUBKEY_REQUIRED')
      if (!signer && !readerSigner) throw new ValidationError('CHANNEL_SIGNER_REQUIRED')
      const mode = channel.mode || defaults.mode || 'leecher'
      if (!signer && doesModeStoreRecoverySeeds(mode)) throw new ValidationError('PRIVATE_CHANNEL_WRITER_REQUIRED')
      const readerPubkey = channel.readerPubkey || channel.privateChannelReaderPubkey || (readerSigner === signer ? pubkey : await readerSigner?.getPublicKey?.()) || pubkey
      const autoDeletionCapability = channel.autoDeletionCapability === undefined
        ? undefined
        : normalizeAutoDeletionCapability(channel.autoDeletionCapability)
      const offlineRecoverySeconds = normalizeOfflineRecoverySeconds(
        channel.offlineRecoverySeconds ?? this.offlineRecoverySeconds
      )
      out.push({
        pubkey,
        signer,
        readerSigner,
        readerPubkey,
        nymSigner,
        relays: uniq(hasChannelRelays ? channel.relays : defaults.relays),
        sendRelays: uniq(hasChannelSendRelays ? channel.sendRelays : []),
        usesNip65WatchRelays: !hasChannelRelays && !hasDefaultRelays,
        mode,
        seeders: uniq(channel.seeders),
        offlineRecoverySeconds,
        autoDeletionCapability
      })
    }
    return out
  }

  async readRelayToReceivers (receiverPubkeys) {
    const pubkeys = uniq(receiverPubkeys)
    if (!pubkeys.length) return new Map()
    const relaysByPubkey = await this._getRelaysByPubkey(pubkeys)
    return this._pickRelaysForPubkeys(pubkeys, relaysByPubkey, { relayType: 'read' })
  }

  async readRelaysForPubkey (pubkey, options) {
    const relaysByPubkey = await this._getRelaysByPubkey([pubkey], options)
    const readRelays = uniq(relaysByPubkey?.[pubkey]?.read)
    if (readRelays.length) return readRelays
    return relayMapRelays(this._pickRelaysForPubkeys([pubkey], relaysByPubkey, { relayType: 'read' }))
  }

  async recoveryMirrorRelays (channelPubkey) {
    const channel = this.channels.get(channelPubkey)
    if (!channel?.usesNip65WatchRelays) return []
    if (!this.offlineRecoverySecondsFor(channelPubkey)) return []
    const seeders = this.recoverySeeders(channelPubkey)
    if (!seeders.length) return []
    try {
      return relayMapRelays(await this.readRelayToReceivers(seeders))
    } catch (err) {
      this.onError?.(err)
      return []
    }
  }

  async resolveWatchRelays (channel, options) {
    const primary = !channel.usesNip65WatchRelays && channel.relays.length ? channel.relays : await this.readRelaysForPubkey(this.userPubkey, options)
    return uniq([...primary, ...this.fallbackRelays].map(normalizeRelayUrl))
  }

  async resolveSendRouting ({ channel, receiverPubkeys, relays, relayToReceivers, signal, attemptStartedAt, onDebug, capacityEgress, seedable = true }) {
    this.capacityEgressFor({ capacityEgress })
    const allowCapacity = Boolean(capacityEgress)
    if (this.sendingPaused()) throw this.pausedError()
    if (this.pauseReasons.has('capacity') && !allowCapacity) throw capacityPausedError()
    if (attemptStartedAt !== undefined && (!Number.isFinite(attemptStartedAt) || attemptStartedAt < 0)) throw new ValidationError('INVALID_ATTEMPT_STARTED_AT')
    const recoveryRelays = seedable ? await this.recoveryMirrorRelays(channel.pubkey) : []
    const fixed = relayToReceivers ? null : relays?.length ? uniq(relays) : channel.sendRelays.length ? channel.sendRelays : channel.relays.length ? channel.relays : null
    const recipients = uniq(receiverPubkeys?.length ? receiverPubkeys : relayMapReceivers(relayToReceivers))
    const relaysByPubkey = fixed || relayToReceivers ? undefined : await this._getRelaysByPubkey(recipients)
    const routing = createSendRelayRouting({
      peers: fixed && !recipients.length ? [this.userPubkey] : recipients, relaysByPubkey, recoveryRelays, primaryRelays: fixed?.map(normalizeRelayUrl), primaryRelayToReceivers: relayToReceivers, fallbackRelays: this.fallbackRelays,
      signal: capacityEgress
        ? AbortSignal.any([this.sendRoutingLifetime.signal, capacityEgress.controller.signal, ...(signal ? [signal] : [])])
        : signal
          ? AbortSignal.any([this.sendRoutingLifetime.signal, signal])
          : this.sendRoutingLifetime.signal,
      exclusions: new Map(),
      relayHealth: this.publicationRelayHealth,
      fallbackDelayMs: this.fallbackDelayMs, attemptStartedAt, pauseSignal: this.sendRoutingPause.signal,
      setTimer: this._setTimeout, clearTimer: this._clearTimeout, now: this._now,
      pickRelays: this._pickRelaysForPubkeys,
      publish: this._privateChannel.publish || privateChannel.publish,
      publishNymEvent: this._privateChannel.publishNymEvent || privateChannel.publishNymEvent,
      sendEvent: async (...args) => {
        const startedAt = onDebug ? performance.now() : 0
        const result = await relayPool.sendEvent(...args)
        if (result.success && onDebug) { try { onDebug({ stage: 'first-ack', publicationId: args[0].id, elapsedMs: performance.now() - startedAt }) } catch {} }
        return result
      },
      isOnline: this._isOnline,
      isCurrent: () => !this.closePromise && !this.sendingPaused() &&
        this.channels.has(channel.pubkey) &&
        (!capacityEgress || (capacityEgress.active && !capacityEgress.controller.signal.aborted))
    })
    if (routing.circuitOpen) throw relayCircuitError(routing.retryAt)
    if (!relayMapRelays(routing.relayToReceivers).length) throw new ValidationError('NO_RELAYS')
    // Fixed lists address the original receiver set as a whole, preserving the
    // existing encryption grouping instead of inventing per-recipient routes.
    if (fixed) return { relays: relayMapRelays(routing.relayToReceivers), recoveryRelays: routing.recoveryRelays, _publish: routing._publish }
    return routing
  }

  readState () {
    return structuredClone(this.state)
  }

  writeState (state, { touchStorage = true } = {}) {
    if (touchStorage) this.touchStorageActivity().catch(err => this.onError?.(err))
    const previous = this.state?.channels || {}
    const next = {
      channels: isPlainObject(state?.channels) ? structuredClone(state.channels) : {}
    }
    const changed = Object.fromEntries(Object.entries(next.channels)
      .filter(([pubkey, value]) => !areStateValuesEqual(previous[pubkey], value)))
    const removed = Object.keys(previous).filter(pubkey => !Object.hasOwn(next.channels, pubkey))
    this.state = next
    if (!Object.keys(changed).length && !removed.length) return this.stateWriteTail
    const snapshot = structuredClone(changed)
    const write = this.stateWriteTail.then(() => this.stateStore.update(snapshot, removed))
    this.stateWriteTail = write.catch(err => {
      this.stateWriteError = err
      try { this.onError?.(err) } catch {}
    })
    return write
  }

  async flushStateWrites () {
    await this.stateWriteTail
    if (!this.stateWriteError) return
    const repair = this.stateWriteTail.then(async () => {
      const stored = await this.stateStore.load()
      const snapshot = structuredClone(this.state.channels)
      await this.stateStore.update(snapshot, Object.keys(stored).filter(pubkey => !Object.hasOwn(snapshot, pubkey)))
      this.stateWriteError = null
    })
    this.stateWriteTail = repair.catch(err => { this.stateWriteError = err })
    await repair
  }

  async stampChannelActivity (pubkeys) {
    if (!this.stateStore || !this.state) return false
    pubkeys = [...new Set(pubkeys || [])].filter(pubkey => this.state.channels[pubkey])
    if (!pubkeys.length) return false
    const lastWatchedAt = nowSeconds()
    for (const pubkey of pubkeys) {
      this.state.channels[pubkey] = {
        ...this.state.channels[pubkey],
        lastWatchedAt
      }
    }
    const write = this.stateWriteTail.then(() => this.stateStore.touch(pubkeys, lastWatchedAt))
    this.stateWriteTail = write.catch(err => {
      this.stateWriteError = err
      try { this.onError?.(err) } catch {}
    })
    await write
    return true
  }

  stampActiveChannelActivity () {
    return this.stampChannelActivity([...this.channels.keys()])
  }

  updateChannelState (pubkey, patch) {
    const state = this.readState()
    const current = state.channels[pubkey] || {}
    state.channels[pubkey] = { ...current, ...patch }
    this.writeState(state)
    return state.channels[pubkey]
  }

  removeChannelState (pubkey) {
    this.removeChannelStates([pubkey])
  }

  removeChannelStates (pubkeys) {
    pubkeys = [...new Set(pubkeys || [])]
    for (const pubkey of pubkeys) delete this.state.channels[pubkey]
    if (!pubkeys.length) return this.stateWriteTail
    this.touchStorageActivity().catch(err => this.onError?.(err))
    const write = this.stateWriteTail.then(() => this.stateStore.update({}, pubkeys))
    this.stateWriteTail = write.catch(err => {
      this.stateWriteError = err
      try { this.onError?.(err) } catch {}
    })
    return write
  }

  markSeen (pubkey, createdAt = nowSeconds()) {
    const state = this.readState()
    const current = state.channels[pubkey] || {}
    current.lastSeenAt = Math.max(current.lastSeenAt || 0, createdAt || 0)
    state.channels[pubkey] = current
    this.writeState(state)
  }

  knownSeeders (pubkey) {
    const channel = this.channels.get(pubkey)
    if (channel?.seeders?.length) return channel.seeders
    const activity = this.readState().channels[pubkey]?.seederActivity || {}
    return Object.keys(activity)
  }

  recoverySeeders (pubkey) {
    if (!this.offlineRecoverySecondsFor(pubkey)) return []
    const channel = this.channels.get(pubkey)
    const configuredSeeders = channel?.seeders || []
    // Full recovery intentionally attempts all configured seeders even when
    // recent presence has not been observed.
    if (configuredSeeders.length) return configuredSeeders.filter(seeder => seeder !== this.userPubkey)

    const activity = this.readState().channels[pubkey]?.seederActivity || {}
    const cutoff = nowSeconds() - this.seederOnlineSeconds
    return Object.entries(activity)
      .filter(([seeder, entry]) => seeder !== this.userPubkey && (entry.lastActiveAt || 0) >= cutoff)
      .sort((a, b) => (b[1].lastActiveAt || 0) - (a[1].lastActiveAt || 0))
      .slice(0, this.maxDynamicRecoverySeeders)
      .map(([seeder]) => seeder)
  }

  markSeederActive (channelPubkey, seederPubkey, { announced = false, at = nowSeconds() } = {}) {
    if (!this.offlineRecoverySecondsFor(channelPubkey)) return false
    const state = this.readState()
    const current = state.channels[channelPubkey] || {}
    const activity = current.seederActivity || {}
    const entry = activity[seederPubkey] || {}
    activity[seederPubkey] = {
      ...entry,
      firstSeenAt: entry.firstSeenAt || at,
      lastActiveAt: Math.max(entry.lastActiveAt || 0, at)
    }
    if (announced) activity[seederPubkey].announcedAt = at
    current.seederActivity = activity
    state.channels[channelPubkey] = current
    this.writeState(state)
    return true
  }

  trackSeederActivity (channelPubkey, message) {
    if (message.provenance === 'hearsay') return false
    const senderPubkey = message.senderPubkey || message.event?.pubkey
    if (!senderPubkey) return false

    const channel = this.channels.get(channelPubkey)
    if (!channel) return false

    const activity = this.readState().channels[channelPubkey]?.seederActivity || {}
    const isPresence = messageCode(message) === SEEDER_PRESENCE_CODE
    const configuredSeeders = channel.seeders || []
    const isConfiguredSeeder = configuredSeeders.includes(senderPubkey)
    const isKnownDynamicSeeder = Boolean(activity[senderPubkey])
    const at = messageTime(message)

    if (isPresence) {
      if (configuredSeeders.length && !isConfiguredSeeder) return false
      this.markSeederActive(channelPubkey, senderPubkey, { announced: true, at })
      return true
    }

    if (!isConfiguredSeeder && !isKnownDynamicSeeder) return false
    this.markSeederActive(channelPubkey, senderPubkey, { at })
    return true
  }

  seederPresenceKey (channelPubkey, senderPubkey) {
    return JSON.stringify([channelPubkey, senderPubkey])
  }

  async receiveSeederPresence (channelPubkey, message) {
    if (this.closePromise || this.sendingPaused() || message.provenance === 'hearsay' ||
        !this.desiredChannels.has(channelPubkey)) return
    if (!this.#admitInboundPeer(channelPubkey, 'yell', message)) return
    const senderPubkey = message.senderPubkey || message.event?.pubkey
    if (!senderPubkey) return
    const channel = this.channels.get(channelPubkey)
    if (!channel) return
    if (channel.seeders?.length && !channel.seeders.includes(senderPubkey)) return
    const at = messageTime(message)
    const key = this.seederPresenceKey(channelPubkey, senderPubkey)
    const current = this.pendingSeederPresence.get(key)
    if (current && current.at >= at) return
    if (current) this.pendingSeederPresence.delete(key)
    if (!channel.seeders?.length) {
      const maxDynamic = Number.isSafeInteger(this.maxDynamicRecoverySeeders) &&
        this.maxDynamicRecoverySeeders > 0
        ? this.maxDynamicRecoverySeeders
        : 0
      if (!maxDynamic) return
      const channelEntries = [...this.pendingSeederPresence.entries()]
        .filter(([, pending]) => pending.channelPubkey === channelPubkey)
      if (channelEntries.length >= maxDynamic) {
        channelEntries.sort((left, right) => left[1].at - right[1].at)
        for (const [pendingKey] of channelEntries.slice(
          0,
          channelEntries.length - maxDynamic + 1
        )) {
          this.pendingSeederPresence.delete(pendingKey)
        }
      }
    }
    while (this.pendingSeederPresence.size >= SEEDER_PRESENCE_MAX_PENDING) {
      this.pendingSeederPresence.delete(this.pendingSeederPresence.keys().next().value)
    }
    this.pendingSeederPresence.set(key, { channelPubkey, senderPubkey, at })
    if (this.seederPresenceFlushTimer) return
    this.seederPresenceFlushTimer = this._setTimeout(() => {
      this.seederPresenceFlushTimer = null
      this.flushSeederPresence()
    }, SEEDER_PRESENCE_COALESCE_MS)
    this.seederPresenceFlushTimer?.unref?.()
  }

  flushSeederPresence () {
    const pending = [...this.pendingSeederPresence.values()]
    this.pendingSeederPresence.clear()
    for (const { channelPubkey, senderPubkey, at } of pending) {
      if (this.closePromise || this.sendingPaused() || !this.desiredChannels.has(channelPubkey)) continue
      const channel = this.channels.get(channelPubkey)
      if (!channel) continue
      const configuredSeeders = channel.seeders || []
      if (configuredSeeders.length && !configuredSeeders.includes(senderPubkey)) continue
      this.markSeederActive(channelPubkey, senderPubkey, { announced: true, at })
    }
  }

  discardSeederPresence (channels) {
    const channelSet = channels ? new Set(channels) : null
    for (const [key, pending] of this.pendingSeederPresence) {
      if (!channelSet || channelSet.has(pending.channelPubkey)) this.pendingSeederPresence.delete(key)
    }
    if (!this.pendingSeederPresence.size && this.seederPresenceFlushTimer) {
      this._clearTimeout(this.seederPresenceFlushTimer)
      this.seederPresenceFlushTimer = null
    }
  }

  contentKeyStatus (contentKeyPubkey) {
    if (!contentKeyPubkey) return 'none'
    return contentKeyPubkey === this.contentKeyPubkey ? 'known' : 'unknown'
  }

  handleContentKeyUsage (channelPubkey, usage) {
    const direction = usage.direction === 'sent' ? 'sent' : 'received'
    const contentKeyPubkey = usage.contentKeyPubkey || ''
    const state = this.readState()
    const current = state.channels[channelPubkey] || {}
    const contentKeyUsage = current.contentKeyUsage || {}
    const previous = contentKeyUsage[direction] || null

    const contentKeyStatus = this.contentKeyStatus(contentKeyPubkey)
    if (
      previous &&
      (previous.contentKeyPubkey || '') === contentKeyPubkey &&
      previous.contentKeyStatus === contentKeyStatus
    ) {
      return false
    }
    const event = {
      type: 'content-key-change',
      channelPubkey,
      direction,
      keyRole: usage.keyRole || (direction === 'sent' ? 'sender' : 'receiver'),
      contentKeyPubkey,
      hasContentKey: Boolean(contentKeyPubkey),
      contentKeyStatus,
      previousContentKeyPubkey: previous?.contentKeyPubkey ?? null,
      previousContentKeyStatus: previous?.contentKeyStatus ?? null,
      senderPubkey: usage.senderPubkey || '',
      receiverPubkey: usage.receiverPubkey || '',
      receiverPubkeys: usage.receiverPubkeys || [],
      counterpartyPubkey: direction === 'sent' ? (usage.receiverPubkey || '') : (usage.senderPubkey || ''),
      isBroadcast: Boolean(usage.isBroadcast),
      outerId: usage.outer?.id || '',
      outerCreatedAt: usage.outer?.created_at || 0,
      routerPubkey: usage.router?.pubkey || '',
      routerCreatedAt: usage.router?.created_at || 0
    }

    contentKeyUsage[direction] = {
      contentKeyPubkey,
      contentKeyStatus,
      changedAt: nowSeconds(),
      senderPubkey: event.senderPubkey,
      receiverPubkey: event.receiverPubkey,
      isBroadcast: event.isBroadcast
    }
    current.contentKeyUsage = contentKeyUsage
    state.channels[channelPubkey] = current
    this.writeState(state)
    this.onContentKeyChange?.(event)
    return true
  }

  addOfflineRange (pubkey, start, end) {
    const recoverySeconds = this.offlineRecoverySecondsFor(pubkey)
    if (!recoverySeconds) return
    const now = nowSeconds()
    const minStart = now - recoverySeconds
    const normalized = {
      start: Math.max(0, Math.floor(start)),
      end: Math.floor(end)
    }
    if (normalized.end < normalized.start || normalized.end < minStart) return
    normalized.start = Math.max(normalized.start, minStart)

    const state = this.readState()
    const current = state.channels[pubkey] || {}
    const ranges = (current.offlineRanges || [])
      .filter(range => range.end >= minStart)
      .concat([normalized])
      .sort((a, b) => a.start - b.start)
    current.offlineRanges = mergeRanges(ranges)
    state.channels[pubkey] = current
    this.writeState(state)
  }

  closeOpenOfflineRanges (channels = [...this.desiredChannels]) {
    const state = this.readState()
    const end = nowSeconds()
    for (const pubkey of channels) {
      const current = state.channels[pubkey]
      if (current?.openOfflineStart == null) continue
      const recoverySeconds = this.offlineRecoverySecondsFor(pubkey)
      if (!recoverySeconds) {
        delete current.openOfflineStart
        current.offlineRanges = []
        state.channels[pubkey] = current
        continue
      }
      const minStart = end - recoverySeconds
      const start = Math.max(minStart, Math.max(0, current.openOfflineStart))
      if (end >= start) {
        current.offlineRanges = mergeRanges((current.offlineRanges || []).concat([{ start, end }]))
      }
      delete current.openOfflineStart
      state.channels[pubkey] = current
    }
    this.writeState(state)
  }

  async watch (channels = [...this.channels.keys()], { scheduleReloadGap = true, signal, _onWatchScheduled } = {}) {
    this.assertOpen()
    const channelPubkeys = uniq(channels)
    for (const pubkey of channelPubkeys) {
      this.requireChannel(pubkey)
      this.desiredChannels.add(pubkey)
    }
    this.ensureNetworkWatchers()
    if (this.pauseReasons.size) {
      this.recordInterruption(channelPubkeys)
      await this.flushStateWrites()
      return this
    }
    for (const pubkey of channelPubkeys) {
      const channel = this.channels.get(pubkey)
      if (!channel) throw new ValidationError('UNKNOWN_CHANNEL')
      const channelRef = this.channelDebugRef(pubkey)
      this.debug('prepare-start', {
        channelRef,
        mode: channel.mode,
        seederCount: channel.seeders.length
      })
      const revision = (this.watchRevisionByChannel.get(pubkey) || 0) + 1
      this.watchRevisionByChannel.set(pubkey, revision)
      // Persist the pending interval before live delivery can advance lastSeenAt.
      // Neither a crash nor a newly received message may erase the initial scan.
      this.recordRecoveryWindow(pubkey)
      await this.flushStateWrites()
      let stop; let watchRelays
      try {
        signal?.throwIfAborted()
        watchRelays = await this.resolveWatchRelays(channel, { signal })
        this.assertOpen()
        if (this.pauseReasons.size || !this.desiredChannels.has(pubkey) || revision !== (this.watchRevisionByChannel.get(pubkey) || 0)) continue
        stop = await this._privateMessage.watch({
          channels: [pubkey],
          relays: watchRelays,
          receiverSigner: this.userSigner,
          receiverPubkey: this.userPubkey,
          iykcSigner: this.contentKeySigner,
          privateChannelSigner: channel.signer,
          privateChannelReaderSigner: channel.readerSigner,
          privateChannelReaderPubkey: channel.readerPubkey,
          mode: channel.mode,
          onAsk: message => this.receive(pubkey, () => this.handleAsk(pubkey, message), message, { inboundType: 'ask' }),
          onReply: message => this.receive(pubkey, () => this.handleReply(pubkey, message), message, { inboundType: 'reply' }),
          onTell: message => this.receive(pubkey, () => this.handleTell(pubkey, message), message, { inboundType: 'tell' }),
          onYell: message => messageCode(message) === SEEDER_PRESENCE_CODE
            ? this.receiveSeederPresence(pubkey, message)
            : this.receive(pubkey, () => this.handleYell(pubkey, message), message, { inboundType: 'yell' }),
          onNym: message => this.receive(pubkey, () => this.handleNym(pubkey, message), message, { inboundType: 'nym' }),
          onMessage: message => {
            const type = eventType(message.event)
            if (type !== 'message' && message.provenance !== 'hearsay' &&
                (!message.senderPubkey || message.senderPubkey === message.event.pubkey)) return Promise.resolve()
            return this.receive(pubkey, () => this.handleMessage(pubkey, message), message, { inboundType: 'message' })
          },
          onSeed: seed => this.receive(pubkey, () => this.enqueueSeed(pubkey, seed), seed, { inboundType: 'seed' }),
          onContentKeyUsage: usage => this.handleContentKeyUsage(pubkey, usage),
          onDecryptionFailure: failure => this.deferDecryption(failure),
          _onProcessing: pubkey => this.decryptionScheduler.activity(pubkey),
          isDecryptionPending: record => this.pendingDecryption.has(record),
          receivedChunkTtlMs: this.receivedChunkTtlMsFor(channel),
          receivedChunkIndexedDB: this._indexedDB,
          onSubscriptionState: state => this.handleSubscriptionState(pubkey, state),
          _onWatchScheduled,
          onError: err => {
            if (!isExpectedRecoveryPause(err)) this.onError?.(err)
          }
        })
      } catch (error) {
        if (signal?.aborted) continue
        const transient = isRetryableRelayFailure(error)
        const remote = error?.name !== 'Nip42AuthenticationError' && (error?.category === 'relay' || isReplaceableRelayFailure(error))
        if (!transient && !remote) throw error
        this.onError?.(error)
        if (!transient) continue
        if (!this.watchRecoveries.has(pubkey)) {
          const task = this.recoveryTask(async signal => {
            signal.throwIfAborted()
            if (this.closePromise || this.pauseReasons.size || !this.desiredChannels.has(pubkey)) return
            await this.watch([pubkey])
            if (!this.stopByChannel.has(pubkey)) throw error
          }, { network: true, retryable: isRetryableRelayFailure })
          this.watchRecoveries.set(pubkey, task)
        }
        this.watchRecoveries.get(pubkey).start({ retryAt: error.retryAt })
        continue
      }
      this.watchRecoveries.get(pubkey)?.stop()
      this.watchRecoveries.delete(pubkey)
      if (this.closePromise || this.pauseReasons.size || !this.desiredChannels.has(pubkey) || revision !== (this.watchRevisionByChannel.get(pubkey) || 0)) {
        await stop?.()
        this.assertOpen()
        continue
      }
      this.stopByChannel.set(pubkey, stop)
      this.decryptionReadyChannels ??= new Set()
      if (!this.decryptionReadyChannels.has(pubkey)) {
        this.decryptionReadyChannels.add(pubkey)
        this.retryPendingDecryptions().catch(error => this.onError?.(error))
      }
      this.watchRevisionByChannel.set(pubkey, revision)
      this.updateChannelState(pubkey, {
        lastWatchedAt: nowSeconds(),
        mode: channel.mode,
        relays: watchRelays,
        seeders: channel.seeders,
        offlineRecoverySeconds: channel.offlineRecoverySeconds
      })
      this.debug('watch-ready', {
        channelRef,
        relays: watchRelays,
        mode: channel.mode,
        seeders: channel.seeders,
        seederCount: channel.seeders.length
      })
      if (scheduleReloadGap) {
        this.closeOpenOfflineRanges([pubkey])
        this.scheduleReloadGap(pubkey)
      }
    }
    this.ensureNetworkWatchers()
    this.ensureRelayListWatcher()
    return this
  }

  async handleSubscriptionState (pubkey, { state, relay, since, until, error }) {
    if (this.closePromise || this.pauseReasons.size || !this.desiredChannels.has(pubkey)) return
    if (!this.offlineRecoverySecondsFor(pubkey)) return
    let interrupted = this.liveInterruptions.get(pubkey)
    if (state === 'interrupted') {
      if (!interrupted) { interrupted = new Map(); this.liveInterruptions.set(pubkey, interrupted) }
      const start = Math.min(interrupted.get(relay) ?? Infinity, since)
      interrupted.set(relay, start)
      this.watchRecoveries.get(pubkey)?.stop()
      this.watchRecoveries.delete(pubkey)
      this.cancelReloadGap(pubkey)
      for (const controller of this.recoveryControllers) {
        if (controller.channelPubkey === pubkey) { controller.liveInterrupted = true; controller.abort() }
      }
      this.recordInterruption([pubkey], start)
      this.addOfflineRange(pubkey, Math.max(0, start - this.offlineSkewSeconds), nowSeconds())
      const diagnosticRelay = safeDiagnosticRelay(relay)
      this.debugOnce(`subscription-interrupted:${diagnosticRelay || ''}:${start}:${safeDiagnosticToken(error?.code) || ''}`, 'subscription-interrupted', {
        channelRef: this.channelDebugRef(pubkey),
        relay: diagnosticRelay,
        rangeStart: start,
        ...subscriptionErrorDiagnostic(error)
      })
      // This rejection prevents the session from reopening the shared relay.
      await this.flushStateWrites()
    } else if (state === 'ready' && interrupted?.has(relay)) {
      const start = interrupted.get(relay)
      this.addOfflineRange(pubkey, Math.max(0, start - this.offlineSkewSeconds), until)
      if (interrupted.size === 1) this.closeOpenOfflineRanges([pubkey])
      await this.flushStateWrites()
      if (this.closePromise || this.pauseReasons.size || !this.desiredChannels.has(pubkey) || this.liveInterruptions.get(pubkey) !== interrupted) return
      interrupted.delete(relay)
      if (!interrupted.size) this.liveInterruptions.delete(pubkey)
      this.debugOnce(`subscription-recovered:${safeDiagnosticRelay(relay) || ''}:${start}`, 'subscription-recovered', {
        channelRef: this.channelDebugRef(pubkey),
        relay: safeDiagnosticRelay(relay),
        rangeStart: start,
        rangeEnd: until,
        remainingInterruptedRelays: interrupted.size
      })
      this.scheduleLiveRecovery(pubkey)
    }
  }

  cancelLiveRecovery (pubkey) {
    const work = this.liveRecoveryTimers.get(pubkey)
    if (work?.timer != null) this._clearTimeout(work.timer)
    this.liveRecoveryTimers.delete(pubkey)
  }

  async checkRecoveryOnline () {
    const now = Date.now()
    if (now - this.recoveryOnline.at < RECOVERY_ONLINE_CACHE_MS) return this.recoveryOnline.value
    let value = true
    try {
      if (globalThis.navigator?.onLine === false) value = false
      else if (this._isOnline !== isOnline || typeof globalThis.document !== 'undefined') {
        value = (await this._isOnline()) !== false
      }
    } catch { value = false }
    this.recoveryOnline = { at: Date.now(), value }
    return value
  }

  recoveryRangeKey (channelPubkey, range) {
    return `${channelPubkey}:${range.start}:${range.end}`
  }

  recoveryRangeRecord (channelPubkey, range) {
    const key = this.recoveryRangeKey(channelPubkey, range)
    let record = this.recoveryRanges.get(key)
    if (!record) {
      record = {
        key,
        channelPubkey,
        start: range.start,
        end: range.end,
        covered: [],
        asked: [],
        oldestCreatedAt: null,
        relays: new Map(),
        tier: '',
        everEose: false,
        everEoseWithEvents: false,
        attempts: 0,
        lastErrors: []
      }
      this.recoveryRanges.set(key, record)
    }
    return record
  }

  reconcileRecoveryRelays (record, relays) {
    const current = new Set(relays)
    for (const relay of [...record.relays.keys()]) {
      if (!current.has(relay)) record.relays.delete(relay)
    }
    for (const relay of current) {
      if (record.relays.has(relay)) continue
      record.relays.set(relay, {
        pending: [{ start: record.start, end: record.end }],
        covered: [],
        attempts: 0,
        dead: false,
        eose: false,
        events: 0,
        error: null,
        consecutiveFailures: 0,
        latencyMs: null,
        lastEoseAt: 0,
        lastErrorAt: 0
      })
    }
  }

  orderedRecoveryRelays (record) {
    return [...record.relays.entries()]
      .filter(([, state]) => !state.dead && !state.eose && state.pending?.length)
      .sort((a, b) => {
        const failures = (a[1].consecutiveFailures || 0) - (b[1].consecutiveFailures || 0)
        if (failures) return failures
        const latency = (a[1].latencyMs ?? Infinity) - (b[1].latencyMs ?? Infinity)
        if (latency) return latency
        return (b[1].lastEoseAt || 0) - (a[1].lastEoseAt || 0)
      })
  }

  recoveryRelayPlan (record) {
    const plan = {}
    const ordered = this.orderedRecoveryRelays(record)
    for (const [relay, state] of ordered) {
      plan[relay] = state.pending
    }
    return ordered.length ? plan : null
  }

  hasActiveRecoveryRelays (channelPubkey) {
    for (const record of this.recoveryRanges.values()) {
      if (record.channelPubkey !== channelPubkey) continue
      if (this.recoveryRecordActive(record)) return true
    }
    return false
  }

  recoveryRecordActive (record) {
    for (const state of record.relays.values()) {
      if (!state.dead && !state.eose && state.pending?.length) return true
    }
    return false
  }

  unhandledRecoveryRanges (record, range) {
    return record
      ? subtractRanges(range, record.asked)
      : [range]
  }

  hasPendingRecovery (channelPubkey) {
    return (this.readState().channels[channelPubkey]?.offlineRanges || []).length > 0
  }

  dropRecoveryRanges (channelPubkey) {
    for (const [key, record] of this.recoveryRanges) {
      if (record.channelPubkey === channelPubkey) this.recoveryRanges.delete(key)
    }
  }

  pruneRecoveryRanges (channelPubkey, ranges) {
    const keep = new Set((ranges || []).map(range => this.recoveryRangeKey(channelPubkey, range)))
    for (const [key, record] of this.recoveryRanges) {
      if (record.channelPubkey === channelPubkey && !keep.has(key)) this.recoveryRanges.delete(key)
    }
  }

  dropRecoveryState (channelPubkey) {
    this.dropRecoveryRanges(channelPubkey)
    this.recoveryPriority.delete(channelPubkey)
  }

  recoveryPriorities (channelPubkey) {
    const entries = this.recoveryPriority.get(channelPubkey) || []
    if (!entries.length) return []
    const now = Date.now()
    const active = entries.filter(entry => entry.expiresAt > now)
    if (active.length !== entries.length) {
      if (active.length) this.recoveryPriority.set(channelPubkey, active)
      else this.recoveryPriority.delete(channelPubkey)
    }
    return active
  }

  async prioritizeRange (channelPubkey, { since, until, type = 'unread-page', ttlMs } = {}) {
    if (typeof channelPubkey !== 'string' || !/^[0-9a-f]{64}$/i.test(channelPubkey)) throw new ValidationError('INVALID_CHANNEL_PUBKEY')
    if (type !== 'unread-page' && type !== 'tail') throw new ValidationError('INVALID_PRIORITY_TYPE')
    if (since !== undefined && !Number.isSafeInteger(since)) throw new ValidationError('INVALID_PRIORITY_RANGE')
    if (until !== undefined && !Number.isSafeInteger(until)) throw new ValidationError('INVALID_PRIORITY_RANGE')
    if (type === 'unread-page' && since === undefined) throw new ValidationError('PRIORITY_SINCE_REQUIRED')

    const now = nowSeconds()
    const ranges = (this.readState().channels[channelPubkey]?.offlineRanges || []).slice()
    if (!ranges.length) return false

    let start = since
    let end = until
    if (type === 'unread-page') {
      const range = ranges.filter(candidate => candidate.end >= start).sort((a, b) => a.start - b.start)[0]
      if (!range) return false
      start = Math.max(start, range.start)
      if (end === undefined) end = Math.min(range.end, now)
    } else {
      const range = ranges.sort((a, b) => b.end - a.end)[0]
      if (end === undefined) end = Math.min(range.end, now)
      if (start === undefined) start = Math.max(range.start, end - this.priorityTailSeconds)
    }

    const recoverySeconds = this.offlineRecoverySecondsFor(channelPubkey)
    if (recoverySeconds) {
      start = Math.max(start, now - recoverySeconds)
      end = Math.min(end, now)
    }
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || end < start) return false

    const ttl = Number.isSafeInteger(ttlMs) && ttlMs > 0 ? ttlMs : this.priorityTtlMs
    const entries = this.recoveryPriority.get(channelPubkey) || []
    const createdAt = Date.now()
    if (!entries.some(entry => entry.start === start && entry.end === end && entry.type === type)) {
      entries.push({ start, end, type, createdAt, expiresAt: createdAt + ttl })
      this.recoveryPriority.set(channelPubkey, entries)
    }
    if (this.deferColdRecovery && this.stopByChannel.has(channelPubkey) && !this.pauseReasons.size) {
      this.scheduleOfflineRecovery(channelPubkey, { startDelayMs: 0 })
    }
    return true
  }

  updateRecoveryRecord (record, history, { completeRelays = new Set((history.relays || []).map(entry => entry.relay)) } = {}) {
    record.covered = mergeRanges([
      ...record.covered,
      ...(history.relays || []).flatMap(entry => entry.covered || [])
    ])
    if (history.oldestCreatedAt != null) {
      record.oldestCreatedAt = record.oldestCreatedAt == null
        ? history.oldestCreatedAt
        : Math.min(record.oldestCreatedAt, history.oldestCreatedAt)
    }
    const byRelay = new Map((history.relays || []).map(entry => [entry.relay, entry]))
    for (const [relay, state] of record.relays) {
      const entry = byRelay.get(relay)
      if (!entry) continue
      const relayErrors = [...(entry.errors || [])]
      if (entry.error) relayErrors.push(entry.error)
      state.error = relayErrors[0] || null
      const done = entry.status === 'eose' && !(entry.pending?.length) && completeRelays.has(relay)
      state.covered = mergeRanges([...(state.covered || []), ...(entry.covered || [])])
      state.eose = done
      state.pending = done
        ? []
        : subtractRanges({ start: record.start, end: record.end }, this.recoveryCoverage(record, state))
      state.events += entry.events || 0
      if (Number.isFinite(entry.elapsedMs)) {
        state.latencyMs = state.latencyMs == null
          ? entry.elapsedMs
          : Math.round(state.latencyMs * 0.7 + entry.elapsedMs * 0.3)
      }
      if (done) {
        state.attempts = 0
        state.consecutiveFailures = 0
        state.lastEoseAt = nowSeconds()
      } else if (entry.status === 'eose') {
        state.consecutiveFailures = 0
        state.lastEoseAt = nowSeconds()
      } else {
        state.consecutiveFailures = (state.consecutiveFailures || 0) + 1
        state.lastErrorAt = nowSeconds()
      }
      if (entry.status === 'eose') {
        record.everEose = true
        if (state.events > 0) record.everEoseWithEvents = true
      }
    }
    record.tier = record.everEoseWithEvents ? 'partial' : record.everEose ? 'emptyEose' : 'allFailed'
    record.lastErrors = (history.relays || []).flatMap(entry => [...(entry.errors || []), ...(entry.error ? [entry.error] : [])])
  }

  recoveryCoverage (record, relayState = null) {
    return mergeRanges([
      ...(relayState ? relayState.covered : record.covered),
      ...record.asked
    ])
  }

  applyRelayCoverage (record, ranges) {
    if (!ranges?.length) return
    record.covered = mergeRanges([...record.covered, ...ranges])
    for (const state of record.relays.values()) {
      if (state.eose) continue
      state.pending = subtractRanges({ start: record.start, end: record.end }, this.recoveryCoverage(record, state))
    }
  }

  async persistAskedCoverage (channelPubkey, ranges) {
    const state = this.readState()
    const current = state.channels[channelPubkey]
    if (!current || !ranges.length) return
    current.offlineRanges = mergeRanges((current.offlineRanges || [])
      .flatMap(range => subtractRanges(range, ranges)))
    current.askedThrough = Math.max(
      Number.isSafeInteger(current.askedThrough) ? current.askedThrough : 0,
      Math.max(...ranges.map(range => range.end))
    )
    state.channels[channelPubkey] = current
    await this.writeState(state)
  }

  async applyAskedCoverage (record, ranges) {
    if (!ranges?.length) return
    record.asked = mergeRanges([...record.asked, ...ranges])
    for (const state of record.relays.values()) {
      if (state.eose) continue
      state.pending = subtractRanges(
        { start: record.start, end: record.end },
        this.recoveryCoverage(record, state)
      )
    }
    await this.persistAskedCoverage(record.channelPubkey, ranges)
  }

  activeRecoverySeeders (channelPubkey) {
    // Priority/tail recovery is the only path that requires recent presence.
    if (!this.offlineRecoverySecondsFor(channelPubkey)) return []
    const channel = this.channels.get(channelPubkey)
    if (!channel?.signer) return []
    const activity = this.readState().channels[channelPubkey]?.seederActivity || {}
    const cutoff = nowSeconds() - this.seederOnlineSeconds
    const candidates = new Set([...(channel.seeders || []), ...Object.keys(activity)])
    return [...candidates].filter(seeder => {
      if (!seeder || seeder === this.userPubkey) return false
      const entry = activity[seeder]
      const recent = Math.max(entry?.announcedAt || 0, entry?.lastActiveAt || 0)
      return recent >= cutoff
    })
  }

  prunePriorityEntries (channelPubkey) {
    const entries = this.recoveryPriorities(channelPubkey)
    if (!entries.length) return
    const records = [...this.recoveryRanges.values()].filter(record => record.channelPubkey === channelPubkey)
    const next = entries.filter(entry => {
      let intersects = false
      for (const record of records) {
        const parts = intersectRanges(
          [{ start: entry.start, end: entry.end }],
          [{ start: record.start, end: record.end }]
        )
        if (!parts.length) continue
        intersects = true
        if (subtractRanges(parts[0], this.recoveryCoverage(record)).length) return true
      }
      return !intersects
    })
    if (next.length) this.recoveryPriority.set(channelPubkey, next)
    else this.recoveryPriority.delete(channelPubkey)
  }

  applyRecoveryRetryBudget (record) {
    const limit = RECOVERY_RELAY_RETRY_LIMITS[record.tier] ?? RECOVERY_RELAY_RETRY_LIMITS.allFailed
    for (const state of record.relays.values()) {
      if (state.eose || state.dead || !state.pending?.length) continue
      state.attempts++
      if (state.attempts >= limit || isPermanentRecoveryError(state.error)) state.dead = true
    }
    record.attempts++
  }

  recoveryIncompleteError (record, history, range) {
    const errors = []
    for (const entry of history.relays || []) {
      for (const reason of entry.errors || []) errors.push({ relay: entry.relay, reason })
      if (entry.error) errors.push({ relay: entry.relay, reason: entry.error })
    }
    const error = incompleteFetchError({
      errors,
      report: (history.relays || []).map(entry => ({
        relay: entry.relay,
        status: entry.status,
        ...(entry.error ? { error: entry.error } : {})
      })),
      receivedEventCount: history.receivedEventCount || 0,
      elapsedMs: history.elapsedMs || 0,
      request: {
        relays: [...record.relays.keys()],
        channelPubkeys: [record.channelPubkey],
        receiverPubkey: this.userPubkey,
        since: range.start,
        until: range.end,
        limit: 16,
        timeoutMs: 5000
      }
    })
    error.operation = 'private-channel.fetchHistory'
    return error
  }

  isPartialRecoveryHistory (history) {
    return Boolean(history) && !Array.isArray(history) &&
      Array.isArray(history.relays) &&
      history.pendingByRelay !== undefined &&
      typeof history.anyEose === 'boolean'
  }

  async finalizeRecoveryRange ({ channelPubkey, range, record }) {
    if (this.pauseReasons.size) throw this.pausedError()
    if (!await this.checkRecoveryOnline()) return { complete: false, failures: [], offline: true }
    const uncovered = subtractRanges({ start: range.start, end: range.end }, this.recoveryCoverage(record))
    const oldest = record.oldestCreatedAt
    const leftEdge = oldest != null && oldest > range.start
      ? [{ start: range.start, end: Math.min(oldest, range.end) }]
      : []
    const seedRanges = mergeRanges([...uncovered, ...leftEdge])
      .flatMap(seedRange => subtractRanges(seedRange, record.asked))
    const failures = []
    const remaining = []
    for (const seedRange of seedRanges) {
      if (this.pauseReasons.size) throw this.pausedError()
      const attempt = await this.#askSeedersForMissingRangeAttempt(channelPubkey, seedRange.start, seedRange.end)
      failures.push(...attempt.failures.map(failure => failure.error))
      if (!attempt.asks.length) {
        remaining.push(seedRange)
        continue
      }
      await this.applyAskedCoverage(record, [seedRange])
    }
    record.lastErrors = failures
    return { complete: remaining.length === 0, failures, remaining }
  }

  scheduleLiveRecovery (pubkey) {
    return this.scheduleOfflineRecovery(pubkey)
  }

  scheduleOfflineRecovery (pubkey, { startDelayMs = 0 } = {}) {
    const current = this.liveRecoveryTimers.get(pubkey)
    if (current) { current.again = true; return }
    const work = { delay: 1000, timer: null, again: false }
    this.liveRecoveryTimers.set(pubkey, work)
    const isCurrent = () => this.liveRecoveryTimers.get(pubkey) === work && !this.closePromise &&
      !this.pauseReasons.size && this.desiredChannels.has(pubkey)
    const schedule = delay => {
      work.timer = this._setTimeout(async () => {
        work.timer = null
        if (!isCurrent()) return
        work.again = false
        let errors
        try {
          // A ready notification may overtake cancellation of the previous scan.
          // Let that scan retain its range, then start a fresh recovery attempt.
          await this.recoveries.get(pubkey)
          if (!isCurrent()) return
          errors = await this.recoverOfflineRanges([pubkey])
        } catch (error) {
          this.onError?.(error)
          errors = [error]
        }
        if (!isCurrent()) return
        const pending = this.readState().channels[pubkey]?.offlineRanges?.length
        let retry = null
        if (pending) {
          retry = recoveryRetryDelay(errors, Math.min(30000, work.delay * (0.8 + Math.random() * 0.4)))
          if (retry === null && this.hasActiveRecoveryRelays(pubkey)) retry = Math.min(30000, work.delay)
        }
        if (work.again || retry !== null) {
          schedule(work.again ? 0 : retry)
          work.delay = Math.min(30000, work.delay * 2)
        } else this.liveRecoveryTimers.delete(pubkey)
      }, delay)
      work.timer?.unref?.()
    }
    schedule(startDelayMs)
  }

  recordInterruption (channels, at = nowSeconds()) {
    const now = nowSeconds()
    const eventTime = Number.isSafeInteger(at) && at >= 0 ? Math.min(at, now) : now
    const state = this.readState()
    for (const pubkey of channels) {
      if (!this.offlineRecoverySecondsFor(pubkey)) continue
      const current = state.channels[pubkey] || {}
      const start = Math.max(0, eventTime - this.offlineSkewSeconds)
      current.openOfflineStart = Math.min(current.openOfflineStart ?? start, start)
      state.channels[pubkey] = current
    }
    this.writeState(state)
  }

  stopWatches (channels = [...this.stopByChannel.keys()], { reason } = {}) {
    const closing = []
    for (const pubkey of channels) {
      this.channelBackground.get(pubkey)?.controller.abort(reason)
      this.channelBackground.delete(pubkey)
      this.cancelReloadGap(pubkey)
      this.cancelLiveRecovery(pubkey)
      this.liveInterruptions.delete(pubkey)
      this.watchRevisionByChannel.set(pubkey, (this.watchRevisionByChannel.get(pubkey) || 0) + 1)
      const close = this.stopByChannel.get(pubkey)?.()
      if (close?.then) closing.push(close)
      this.stopByChannel.delete(pubkey)
      this.stopPresencePublisher(pubkey)
    }
    this.ensureRelayListWatcher()
    return Promise.allSettled(closing)
  }

  unwatch (channels) {
    const pubkeys = channels ? uniq(Array.isArray(channels) ? channels : [channels]) : [...this.desiredChannels]
    this.discardSeederPresence(pubkeys)
    for (const extension of this.extensions) extension.unwatch?.(pubkeys)
    for (const pubkey of pubkeys) {
      this.desiredChannels.delete(pubkey)
      this.decryptionScheduler.remove(pubkey)
    }
    for (const [key, pending] of this.pendingStorageWrites) if (pubkeys.includes(pending.record.channelPubkey)) this.pendingStorageWrites.delete(key)
    this.syncPauseRecovery()
    for (const pubkey of pubkeys) this.dropRecoveryState(pubkey)
    this.recordInterruption(pubkeys)
    for (const controller of this.recoveryControllers) {
      if (pubkeys.includes(controller.channelPubkey)) controller.abort()
    }
    return Promise.all([this.stopWatches(pubkeys), this.flushStateWrites()])
  }

  readStatus () {
    return { closed: Boolean(this.closePromise), paused: this.pauseReasons.size > 0, pauseReasons: [...this.pauseReasons].sort() }
  }

  notifyStatus () {
    const status = this.readStatus()
    const fingerprint = JSON.stringify(status)
    if (fingerprint !== this.statusFingerprint) {
      this.statusFingerprint = fingerprint
      try { this.onStateChanged?.(status) } catch (error) { this.onError?.(error) }
    }
    this.syncPauseRecovery()
  }

  pausedError () {
    return Object.assign(new Error('PRIVATE_MESSENGER_PAUSED'), {
      code: 'PRIVATE_MESSENGER_PAUSED',
      pauseReasons: this.readStatus().pauseReasons
    })
  }

  recoveryTask (attempt, { network = false, retryable = isRecoverableStorageFailure } = {}) {
    return createPauseRecovery({
      attempt, retryable, onError: error => this.onError?.(error),
      ...(network ? { online: () => this.checkPauseOnline(), onOnline: this._onOnline } : {}),
      setTimer: this._setTimeout, clearTimer: this._clearTimeout, random: this._random
    })
  }

  checkPauseOnline () {
    if (!this.pauseOnlineWork) {
      const controller = new AbortController()
      this.pauseOnlineController = controller
      const work = Promise.resolve().then(() => this._isOnline({ signal: controller.signal })).finally(() => {
        if (this.pauseOnlineWork === work) { this.pauseOnlineWork = null; this.pauseOnlineController = null }
      })
      this.pauseOnlineWork = work
    }
    return this.pauseOnlineWork
  }

  syncPauseRecovery () {
    if (!this.pauseRecoveries) return
    const blocked = this.closePromise || !this.desiredChannels.size ||
      [...this.pauseReasons].some(reason => !['network', 'storage', 'capacity', 'session-storage'].includes(reason))
    for (const [reason, task] of this.pauseRecoveries) {
      if (blocked || !this.automaticPauses.has(reason) || !this.pauseReasons.has(reason)) task.stop()
    }
    if (blocked) {
      this.pauseOnlineController?.abort()
      this.pauseOnlineWork = null; this.pauseOnlineController = null
      return
    }
    for (const reason of this.automaticPauses) {
      if (!this.pauseReasons.has(reason)) continue
      let task = this.pauseRecoveries.get(reason)
      if (!task) {
        task = this.recoveryTask(async signal => {
          if (reason === 'storage') await this.retryStorageWrites(signal)
          await this.flushStateWrites()
          signal.throwIfAborted()
          await this.resume(reason)
        }, {
          network: reason === 'network', retryable: error => {
            const retry = reason === 'network' ? isRetryableRelayFailure(error) : isRecoverableStorageFailure(error)
            if (!retry) this.automaticPauses.delete(reason)
            return retry
          }
        })
        this.pauseRecoveries.set(reason, task)
      }
      task.start()
    }
  }

  async retryStorageWrites (signal) {
    for (const [key, pending] of this.pendingStorageWrites) {
      signal.throwIfAborted()
      const pubkey = pending.record.channelPubkey
      if (!this.channels.has(pubkey) || !this.desiredChannels.has(pubkey)) { this.pendingStorageWrites.delete(key); continue }
      try {
        if (pending.record.coalescingKey) {
          await this.queue.coalesceBy(COALESCING_INDEX, pending.record, {
            compare: compareCoalescingItems,
            keep: pending.record.coalescingKeep
          })
        } else if (!pending.dedupeKey || !await this.queue.someBy('byChannelTypeEventId', pending.dedupeKey)) {
          await this.queue.enqueue(pending.record)
        }
      } catch (error) { if (error?.name !== 'ConstraintError') throw error }
      signal.throwIfAborted()
      this.pendingStorageWrites.delete(key)
      this.markSeen(pubkey, pending.at || nowSeconds())
      this.wakeDeliveries()
      this.onMessageQueued?.()
    }
  }

  pauseInternally (reason) {
    if (!this.pauseReasons.has(reason) || this.automaticPauses.has(reason)) this.automaticPauses.add(reason)
    return this.applyPause(reason)
  }

  pause (reason) {
    // An explicit caller takes ownership, even if this cause already exists.
    this.automaticPauses.delete(reason)
    return this.applyPause(reason)
  }

  applyPause (reason) {
    if (typeof reason !== 'string' || !reason.trim()) throw new ValidationError('PAUSE_REASON_REQUIRED')
    this.assertOpen()
    if (reason !== 'capacity') this.discardSeederPresence()
    this.pauseReasons.add(reason)
    this.pauseRevisions.set(reason, (this.pauseRevisions.get(reason) || 0) + 1)
    const pausedError = this.pausedError()
    this.notifyStatus()
    if (reason !== 'capacity') {
      this.decryptionRetry?.controller.abort(pausedError)
      this.sendRoutingPause.abort(pausedError)
      for (const extension of this.extensions) extension.pause?.()
    }
    this.recordInterruption(this.desiredChannels)
    for (const controller of this.recoveryControllers) controller.abort(pausedError)
    return Promise.all([this.stopWatches([...this.desiredChannels], { reason: pausedError }), this.flushStateWrites()])
  }

  async resume (reason, { waitForBackground = false } = {}) {
    if (typeof reason !== 'string' || !reason.trim()) throw new ValidationError('PAUSE_REASON_REQUIRED')
    if (typeof waitForBackground !== 'boolean') throw new ValidationError('INVALID_WAIT_FOR_BACKGROUND')
    this.assertOpen()
    const revision = this.pauseRevisions.get(reason)
    // Repair durable state before announcing that publication can resume.
    if (reason === 'storage' && this.pendingStorageWrites.size) await this.retryStorageWrites(this.sendRoutingLifetime.signal)
    await this.flushStateWrites()
    this.assertOpen()
    if (revision !== this.pauseRevisions.get(reason)) return
    const removed = this.pauseReasons.delete(reason)
    this.automaticPauses.delete(reason)
    if (!this.pauseReasons.size && this.sendRoutingPause.signal.aborted) this.sendRoutingPause = new AbortController()
    this.notifyStatus()
    if (removed) this.onMessageQueued?.()
    if (reason === 'capacity' && removed) {
      clearInterval(this.capacityTimer)
      this.capacityTimer = null
      this.capacityRequiredBytes = 0
      this.capacityResumeAtBytes = 0
    }
    if (this.pauseReasons.size) return
    const channels = [...this.desiredChannels]
    if (removed) {
      this.closeOpenOfflineRanges(channels)
      await this.flushStateWrites()
    }
    if (this.pauseReasons.size || this.closePromise) return
    const jobs = removed ? this.startChannelBackground(channels, { recover: true }) : [...this.channelBackground.values()].map(job => job.work)
    if (removed) this.retryPendingDecryptions().catch(error => this.onError?.(error))
    if (removed && reason !== 'capacity') {
      for (const extension of this.extensions) {
        const work = Promise.resolve().then(() => { if (!this.pauseReasons.size && !this.closePromise) return extension.resume?.() })
        work.catch(error => this.onError?.(error))
        jobs.push(work)
      }
    }
    if (waitForBackground) await Promise.all(jobs)
  }

  startChannelBackground (channels, { recover = false } = {}) {
    const jobs = []
    for (const pubkey of channels) {
      if (this.closePromise || this.pauseReasons.size || !this.desiredChannels.has(pubkey)) continue
      let job = this.channelBackground.get(pubkey)
      if (job) { jobs.push(job.work); continue }
      const controller = new AbortController()
      const channel = this.channels.get(pubkey)
      const releaseActivity = this.decryptionScheduler.activity(pubkey)
      job = { controller, work: null }
      this.channelBackground.set(pubkey, job)
      const active = () => this.initialized && !controller.signal.aborted && !this.closePromise && !this.pauseReasons.size && this.channels.get(pubkey) === channel && this.desiredChannels.has(pubkey)
      let phase = 'subscribe'
      let stopAbort
      const cancelled = new Promise(resolve => {
        stopAbort = resolve
        controller.signal.addEventListener('abort', stopAbort, { once: true })
      })
      const work = Promise.resolve().then(async () => {
        if (!this.initialized) await this.initSettledPromise
        if (!active()) return
        let release = await this.channelSetupAdmission.acquire(controller.signal)
        const releaseSetup = () => {
          const current = release
          release = null
          current?.()
        }
        try {
          if (!active()) return
          await this.watch([pubkey], {
            scheduleReloadGap: !recover,
            signal: controller.signal,
            _onWatchScheduled: releaseSetup
          })
        } finally { releaseSetup() }
        if (!active()) return
        phase = 'presence'
        if (doesModeStoreRecoverySeeds(channel.mode)) await this.startPresencePublisher(pubkey)
        if (!active()) return
        phase = 'history'
        if (recover) await this.recoverOfflineRanges([pubkey])
        if (!active()) return
        if (recover && this.hasPendingRecovery(pubkey)) this.scheduleOfflineRecovery(pubkey, { startDelayMs: 1000 })
      }).catch(error => {
        if (!active()) return
        const diagnostic = Object.assign(new Error(error?.message || 'PRIVATE_MESSENGER_BACKGROUND_FAILED', { cause: error }), {
          name: error?.name || 'Error', ...(error?.code ? { code: error.code } : {}),
          ...(error?.category ? { category: error.category } : {}),
          operation: 'private-messenger.background', phase
        })
        this.onError?.(diagnostic)
        throw error
      })
      job.work = Promise.race([work, cancelled]).finally(() => {
        releaseActivity()
        controller.signal.removeEventListener('abort', stopAbort)
        if (this.channelBackground.get(pubkey) === job) this.channelBackground.delete(pubkey)
      })
      job.work.catch(() => {})
      jobs.push(job.work)
    }
    return jobs
  }

  #admitInboundPeer (pubkey, inboundType, message) {
    if (!this.admitInboundPeer) return true
    const type = inboundType || 'message'
    const context = {
      type,
      channelPubkey: pubkey,
      senderPubkey: inboundSenderPubkey(message),
      code: messageCode(message) || message?.recordType || '',
      bytes: inboundMessageBytes(message),
      now: this._now()
    }
    let admitted
    try {
      admitted = this.admitInboundPeer(
        { ...message, type, channelPubkey: pubkey },
        context
      )
      if (admitted != null && typeof admitted.then === 'function') {
        throw new Error('INBOUND_PEER_ADMISSION_MUST_BE_SYNCHRONOUS')
      }
    } catch (cause) {
      this.onError?.(inboundPeerAdmissionError(cause))
      return true
    }
    if (admitted === false) {
      this.debug('inbound-peer-dropped', {
        type,
        code: context.code
      })
      return false
    }
    if (admitted !== true) {
      this.onError?.(inboundPeerAdmissionError(new ValidationError('INVALID_INBOUND_PEER_ADMISSION')))
    }
    return true
  }

  receive (pubkey, operation, message = {}, { trackActivity = true, inboundType = 'message' } = {}) {
    if (this.closePromise) {
      if (this.storageActive) this.recordInterruption([pubkey], messageTime(message))
      return Promise.reject(new Error('PRIVATE_MESSENGER_CLOSED'))
    }
    const releaseActivity = trackActivity ? this.decryptionScheduler.activity(pubkey) : () => {}
    return this.queueIncoming(async () => {
      if (this.pauseReasons.size || !this.desiredChannels.has(pubkey)) {
        this.recordInterruption([pubkey], messageTime(message))
        throw this.pausedError()
      }
      if (!this.#admitInboundPeer(pubkey, inboundType, message)) return
      return operation()
    }).finally(releaseActivity)
  }

  nip65WatchChannelPubkeys () {
    return [...this.channels.values()]
      .filter(channel => channel.usesNip65WatchRelays && this.stopByChannel.has(channel.pubkey))
      .map(channel => channel.pubkey)
  }

  ensureRelayListWatcher () {
    const channelPubkeys = this.nip65WatchChannelPubkeys()
    if (!channelPubkeys.length) {
      this.stopRelayListWatcher?.()
      this.stopRelayListWatcher = null
      this.relayListWatcherPubkey = ''
      return
    }
    if (this.stopRelayListWatcher && this.relayListWatcherPubkey === this.userPubkey) return
    this.stopRelayListWatcher?.()
    if (typeof window === 'undefined' && this._subscribeRelayListUpdates === subscribeRelayListUpdates) return
    this.relayListWatcherPubkey = this.userPubkey
    this.stopRelayListWatcher = this._subscribeRelayListUpdates([this.userPubkey], {
      relayType: 'read',
      onChange: () => this.refreshNip65WatchRelays()
    })
  }

  refreshNip65WatchRelays () {
    if (!this.relayListRefreshPromise) {
      this.relayListRefreshPromise = Promise.resolve()
        .then(() => this.refreshNip65WatchRelaysNow())
        .catch(err => this.onError?.(err))
        .finally(() => { this.relayListRefreshPromise = null })
    }
    return this.relayListRefreshPromise
  }

  async refreshNip65WatchRelaysNow () {
    const channelPubkeys = this.nip65WatchChannelPubkeys()
    if (!channelPubkeys.length) {
      this.ensureRelayListWatcher()
      return
    }
    const until = nowSeconds()
    for (const pubkey of channelPubkeys) {
      const lastSeenAt = this.readState().channels[pubkey]?.lastSeenAt
      if (lastSeenAt) this.addOfflineRange(pubkey, Math.max(0, lastSeenAt - this.offlineSkewSeconds), until)
    }
    await this.watch(channelPubkeys, { scheduleReloadGap: false })
    await this.recoverOfflineRanges(channelPubkeys)
    for (const pubkey of channelPubkeys) {
      if (this.hasPendingRecovery(pubkey)) this.scheduleOfflineRecovery(pubkey, { startDelayMs: 1000 })
    }
  }

  async dispatchInboundRumor (type, channelPubkey, message, { source = 'live' } = {}) {
    if (type === 'nym') {
      await this.enqueueRumor('nym', channelPubkey, message)
      return
    }
    const senderPubkey = message.senderPubkey ?? message.meta?.senderPubkey ?? message.meta?.router?.tags?.find(tag => tag[0] === 'f')?.[1]
    const provenance = message.provenance ?? message.meta?.provenance ?? (senderPubkey ? deliveryInfo(message.event, senderPubkey).provenance : undefined)
    const isHearsay = provenance === 'hearsay'
    const code = messageCode(message)

    if (type === 'ask') {
      if (isHearsay) return this.enqueueRumor('message', channelPubkey, message)
      if (source !== 'deferred') this.trackSeederActivity(channelPubkey, message)
      if (source === 'live') {
        for (const extension of this.extensions) {
          if (!extension.handleAsk) continue
          const capacityEgress = this.createCapacityEgress()
          try {
            if (await extension.handleAsk(channelPubkey, message, { capacityEgress })) return
            capacityEgress.release()
          } catch (error) {
            capacityEgress.release(error)
            throw error
          }
        }
        if (doesModeStoreRecoverySeeds(this.channels.get(channelPubkey)?.mode) && code === MISSING_MESSAGES_ASK_CODE) {
          const capacityEgress = this.createCapacityEgress()
          try {
            await this.replyWithStoredSeeds(channelPubkey, message, { messenger: capacityEgress.messenger })
          } finally {
            capacityEgress.release()
          }
          return
        }
      } else if (code === MISSING_MESSAGES_ASK_CODE) {
        return
      }
      await this.enqueueRumor('ask', channelPubkey, message)
      return
    }

    if (type === 'reply') {
      if (isHearsay) return this.enqueueRumor('message', channelPubkey, message)
      if (source !== 'deferred') this.trackSeederActivity(channelPubkey, message)
      if (code === MISSING_MESSAGES_REPLY_CODE) {
        if (source !== 'seed-reply') await this.consumeMissingMessagesReply(channelPubkey, message)
        return
      }
      await this.enqueueRumor('reply', channelPubkey, message)
      return
    }

    if (type === 'tell') {
      if (source !== 'deferred') this.trackSeederActivity(channelPubkey, message)
      await this.enqueueRumor('tell', channelPubkey, message)
      return
    }

    if (type === 'yell') {
      if (isHearsay) return this.enqueueRumor('message', channelPubkey, message)
      if (code === SEEDER_PRESENCE_CODE) {
        if (source !== 'deferred') this.trackSeederActivity(channelPubkey, message)
        return
      }
      if (source !== 'deferred') this.trackSeederActivity(channelPubkey, message)
      await this.enqueueRumor('yell', channelPubkey, message)
      return
    }

    if (source === 'live' && eventType(message.event) !== 'message' && !isHearsay && (!message.senderPubkey || message.senderPubkey === message.event.pubkey)) return
    if (source !== 'deferred') this.trackSeederActivity(channelPubkey, message)
    await this.enqueueRumor('message', channelPubkey, message)
  }

  handleAsk (channelPubkey, message) {
    return this.dispatchInboundRumor('ask', channelPubkey, message, { source: 'live' })
  }

  handleReply (channelPubkey, message) {
    return this.dispatchInboundRumor('reply', channelPubkey, message, { source: 'live' })
  }

  handleTell (channelPubkey, message) {
    return this.dispatchInboundRumor('tell', channelPubkey, message, { source: 'live' })
  }

  handleYell (channelPubkey, message) {
    return this.dispatchInboundRumor('yell', channelPubkey, message, { source: 'live' })
  }

  handleNym (channelPubkey, message) {
    return this.dispatchInboundRumor('nym', channelPubkey, message, { source: 'live' })
  }

  handleMessage (channelPubkey, message) {
    return this.dispatchInboundRumor('message', channelPubkey, message, { source: 'live' })
  }

  #deliveryPriority (type, channelPubkey, message) {
    const protocolPriority = protocolDeliveryPriority(message)
    if (!this.resolveInboundPriority) return protocolPriority
    let resolved
    try {
      resolved = this.resolveInboundPriority(
        { ...message, type, channelPubkey },
        { type, channelPubkey }
      )
      if (resolved != null && typeof resolved?.then === 'function') {
        throw new Error('INBOUND_PRIORITY_MUST_BE_SYNCHRONOUS')
      }
    } catch (cause) {
      this.onError?.(inboundPriorityError(cause))
      return protocolPriority
    }
    if (resolved == null) return protocolPriority
    if (typeof resolved === 'string' && DELIVERY_PRIORITY_NAMES.has(resolved)) {
      return Math.min(protocolPriority, DELIVERY_PRIORITY[resolved])
    }
    this.onError?.(inboundPriorityError(new ValidationError('INVALID_INBOUND_PRIORITY')))
    return protocolPriority
  }

  #coalescingMetadata (type, channelPubkey, message, info) {
    const supportsIdempotencyTag = DEDUPE_TYPES.has(type)
    const tagged = supportsIdempotencyTag
      ? readIdempotencyKey(message.event)
      : { key: null, reason: '' }
    if (tagged.reason && tagged.reason !== 'missing') {
      this.debug('idempotency-tag-ignored', {
        type,
        code: messageCode(message) || '',
        reason: tagged.reason
      })
    }
    const timestamped = TIMESTAMPED_PRIVATE_MESSAGE_KINDS.has(message.event?.kind)
    const milliseconds = timestamped
      ? readMilliseconds(message.event)
      : { milliseconds: 0, reason: '' }
    if (milliseconds.reason && milliseconds.reason !== 'missing') {
      this.debug('milliseconds-tag-ignored', {
        type,
        code: messageCode(message) || '',
        reason: milliseconds.reason
      })
    }
    const messageCreatedAtMs = eventCreatedAtMs(message.event, {
      readMillisecondsTag: timestamped
    })
    const protocolResolved = missingMessagesAskCoalescingHint(message)

    let resolved = null
    if (this.resolveInboundCoalescing) {
      try {
        resolved = this.resolveInboundCoalescing(
          { ...message, type, channelPubkey },
          {
            idempotencyKey: tagged.key,
            eventCreatedAtMs: messageCreatedAtMs
          }
        )
        if (resolved != null && typeof resolved?.then === 'function') {
          throw new Error('COALESCING_RESOLVER_MUST_BE_SYNCHRONOUS')
        }
      } catch (cause) {
        this.onError?.(coalescingError(cause))
        resolved = null
      }
    }

    let digest = null
    let keep = 'latest'
    let sequence = null
    let policy = 'semantic'
    if (resolved != null) {
      if (isPlainObject(resolved) && typeof resolved.key === 'string' &&
          COALESCING_DIGEST.test(resolved.key) &&
          (resolved.keep == null || COALESCING_KEEP.has(resolved.keep)) &&
          (resolved.sequence == null ||
            (Number.isSafeInteger(resolved.sequence) && resolved.sequence >= 0))) {
        digest = resolved.key
        keep = resolved.keep || 'latest'
        sequence = resolved.sequence ?? null
      } else {
        this.onError?.(coalescingError(new ValidationError('INVALID_INBOUND_COALESCING_RESULT')))
      }
    }
    if (!digest && protocolResolved) {
      digest = protocolResolved.key
      keep = protocolResolved.keep
      policy = 'protocol'
    } else if (!digest && tagged.key) {
      digest = idempotencyDigest(tagged.key)
      policy = 'idempotency'
    }

    const senderPubkey = info.senderPubkey || message.event?.pubkey || ''
    const code = messageCode(message)
    if (digest && (!channelPubkey || !senderPubkey || typeof code !== 'string' || !info.provenance)) {
      this.onError?.(coalescingError(new ValidationError('INVALID_INBOUND_COALESCING_SCOPE')))
      digest = null
    }
    if (digest) {
      return {
        coalescingKey: JSON.stringify([
          channelPubkey,
          senderPubkey,
          type,
          code,
          info.provenance,
          digest
        ]),
        coalescingKeep: keep,
        coalescingOrder: coalescingOrder(message, {
          policy,
          sequence,
          eventCreatedAtMs: messageCreatedAtMs
        })
      }
    }

    return automaticCoalescingMetadata(type, channelPubkey, message, info)
  }

  async enqueueRumor (type, channelPubkey, message) {
    const channel = this.channels.get(channelPubkey)
    if (channel?.mode === 'watchtower' && type !== 'ask') return
    const info = deliveryInfo(message.event, message.senderPubkey ?? message.meta?.senderPubkey ?? message.meta?.router?.tags?.find(tag => tag[0] === 'f')?.[1])
    if (type === 'yell' && info.provenance !== 'hearsay' && messageCode(message) === SEEDER_PRESENCE_CODE) return
    const eventId = message.event?.id || ''
    // Exact copies are dropped; stronger provenance participates in coalescing below.
    const dedupeKey = eventId ? [channelPubkey, type, eventId, info.provenance] : null
    if (dedupeKey && await this.queue.someBy('byChannelTypeEventId', dedupeKey)) {
      this.markSeen(channelPubkey, message.outer?.created_at || message.event?.created_at || nowSeconds())
      this.debug('dedupe', debugMessageInfo(type, channelPubkey, message))
      return
    }
    if (this.pauseReasons.has('capacity')) throw this.pausedError()
    const capacity = await this.queue.getCapacity()
    if (capacity.usedBytes >= inboxCapacityLimits(capacity.maxBytes).highWaterBytes) {
      throw await this.beginCapacityPressure(capacity, {
        channelPubkey,
        interruptionAt: messageTime(message)
      })
    }
    const record = {
      type,
      channelPubkey,
      receivedAt: nowSeconds(),
      deliveryPriority: this.#deliveryPriority(type, channelPubkey, message),
      event: message.event,
      ...info,
      payload: message.payload,
      question: message.question || null,
      questionId: message.questionId || null,
      outer: message.outer || null,
      meta: message.meta || null
    }
    Object.assign(record, this.#coalescingMetadata(type, channelPubkey, message, info) || {})
    let coalesced = null
    try {
      coalesced = record.coalescingKey
        ? await this.queue.coalesceBy(COALESCING_INDEX, record, {
          compare: compareCoalescingItems,
          keep: record.coalescingKeep
        })
        : null
      if (!coalesced) await this.queue.enqueue(record)
      if (coalesced?.status === 'ignored') {
        this.markSeen(channelPubkey, message.outer?.created_at || message.event?.created_at || nowSeconds())
        this.debug('message-coalescing-ignored', {
          code: messageCode(message) || '',
          policy: record.coalescingOrder?.policy || 'legacy',
          keep: record.coalescingKeep,
          payloadBytes: encoder.encode(JSON.stringify(record)).byteLength
        })
        return
      }
      if (coalesced) {
        this.debug('message-coalesced', {
          code: messageCode(message) || '',
          policy: record.coalescingOrder?.policy || 'legacy',
          keep: record.coalescingKeep,
          status: coalesced.status,
          removedUnreserved: coalesced.removed,
          payloadBytes: encoder.encode(JSON.stringify(record)).byteLength
        })
      }
    } catch (err) {
      // The unique index closes the small cross-instance race after `someBy`.
      if (dedupeKey && err?.name === 'ConstraintError') {
        this.markSeen(channelPubkey, message.outer?.created_at || message.event?.created_at || nowSeconds())
        this.debug('dedupe', debugMessageInfo(type, channelPubkey, message))
        return
      }
      this.recordInterruption([channelPubkey], message.outer?.created_at || message.event?.created_at || nowSeconds())
      // Do not await stop from inside its own transport callback.
      const atCapacity = isQueueCapacityError(err)
      if (!atCapacity && isRecoverableStorageFailure(err)) {
        const storageKey = record.coalescingKey || JSON.stringify(dedupeKey || [channelPubkey, type])
        this.pendingStorageWrites.set(storageKey, {
          record,
          dedupeKey,
          at: message.outer?.created_at || message.event?.created_at
        })
      }
      if (atCapacity) {
        await annotateQueueCapacityError(err, 'inbox', () => this.queue.getCapacity())
        this.applyCapacityRecoveryTarget(err)
        const pause = this.pauseReasons.has('capacity') ? null : this.pause('capacity')
        Object.assign(err, { pauseReasons: this.readStatus().pauseReasons })
        pause?.catch(error => this.onError?.(error))
        this.startCapacityMonitor()
      } else {
        ;(isRecoverableStorageFailure(err) ? this.pauseInternally('storage') : this.pause('storage')).catch(error => this.onError?.(error))
      }
      await this.flushStateWrites()
      throw err
    }
    this.markSeen(channelPubkey, message.outer?.created_at || message.event?.created_at || nowSeconds())
    this.wakeDeliveries()
    if (!record.coalescingKey || coalesced?.status === 'inserted') {
      this.debug('message-received', {
        channelRef: this.channelDebugRef(channelPubkey),
        ...debugMessageInfo(type, channelPubkey, message)
      })
    }
    this.onMessageQueued?.()
  }

  outgoingSeedHandler (channelPubkey) {
    if (!doesModeStoreRecoverySeeds(this.channels.get(channelPubkey)?.mode) || !this.offlineRecoverySecondsFor(channelPubkey)) return undefined
    return seed => this.enqueueSeed(channelPubkey, seed)
  }

  shouldSeedInbound (channelPubkey, seed) {
    if (!seed) return false
    if (seed.router && !privateChannel.isRouterSeedable(seed.router)) return false
    if (seed.event) {
      let payload = null
      try { payload = privateMessage.parseRumorContent(seed.event) } catch {}
      const code = isPlainObject(payload) && typeof payload.code === 'string' ? payload.code : ''
      if (code && NON_SEEDABLE_PROTOCOL_CODES.has(code)) return false
      if (this.resolveInboundSeedable) {
        try {
          const decision = this.resolveInboundSeedable({
            event: seed.event,
            outer: seed.outer,
            router: seed.router,
            channelPubkey,
            code,
            payload
          })
          if (decision === false) return false
          if (decision !== true && decision != null) {
            this.onError?.(new ValidationError('INVALID_RESOLVE_INBOUND_SEEDABLE_RESULT'))
          }
        } catch (error) {
          this.onError?.(error)
        }
      }
    }
    return true
  }

  async enqueueSeed (channelPubkey, seed) {
    if (!this.offlineRecoverySecondsFor(channelPubkey)) return
    if (!this.shouldSeedInbound(channelPubkey, seed)) return
    if (this.seedStorage) {
      const receivedAt = nowSeconds()
      const rows = seed.recordType === NYM_CARRIER_SEED_RECORD_TYPE || seed.carriers?.length
        ? [{ recordType: NYM_CARRIER_SEED_RECORD_TYPE, carriers: compactSeedNymCarriers(seed.carriers) }]
        : compactSeedRouterRows(seed)
      const records = rows.map(row => {
        const time = seedRecordTime(row) || receivedAt
        return { ...row, channelPubkey, receivedAt, expiresAt: time + this.offlineRecoverySecondsFor(channelPubkey) }
      })
      if (typeof this.seedStorage.putMany === 'function') await this.seedStorage.putMany(records)
      else {
        for (const row of records) await this.seedStorage.put(row)
      }
      return
    }
    try {
      return await this.runSeedQueueOperation(() => this.enqueueQueueSeed(channelPubkey, seed))
    } catch (error) {
      await annotateQueueCapacityError(error, 'seeds', () => this.seedQueue?.getCapacity?.())
      throw error
    }
  }

  async enqueueQueueSeed (channelPubkey, seed) {
    this.assertOpen()
    if (!this.channels.has(channelPubkey) || !this.offlineRecoverySecondsFor(channelPubkey)) return
    const receivedAt = nowSeconds()
    if (seed.recordType === NYM_CARRIER_SEED_RECORD_TYPE || seed.carriers?.length) {
      const carriers = compactSeedNymCarriers(seed.carriers)
      const recordTime = nymCarrierRecordTime({ carriers }) || seed.outer?.created_at || receivedAt
      const key = nymCarrierSeedKey({ channelPubkey, carriers })
      const seedKey = key ? `nym:${key}` : ''
      for (let attempt = 0; attempt < SEED_QUEUE_UPSERT_ATTEMPTS; attempt++) {
        if (seedKey && await this.seedQueue.someBy('bySeedKey', seedKey)) break
        try {
          await this.seedQueue.enqueue({
            type: 'seed',
            recordType: NYM_CARRIER_SEED_RECORD_TYPE,
            channelPubkey,
            receivedAt,
            carriers,
            meta: { channelPubkey: seed.channelPubkey },
            [SEED_KEY]: seedKey || undefined,
            [SEED_TIME]: recordTime
          })
          break
        } catch (error) {
          if (error?.name !== 'ConstraintError') throw error
          if (attempt === SEED_QUEUE_UPSERT_ATTEMPTS - 1) throw error
        }
      }
      await this.pruneStoredSeeds(channelPubkey)
      return
    }

    const rows = compactSeedRouterRows(seed)
    for (const row of rows) {
      const rowTime = row.lastSeenAt || row.router?.created_at || receivedAt
      const rowKey = routerSeedRowKey({ ...row, channelPubkey })
      const seedKey = `router:${rowKey}`
      for (let attempt = 0; attempt < SEED_QUEUE_UPSERT_ATTEMPTS; attempt++) {
        const [previous] = await this.seedQueue.removeBy('bySeedKey', seedKey)
        const firstSeenAt = Math.min(previous?.firstSeenAt ?? rowTime, row.firstSeenAt ?? rowTime)
        const lastSeenAt = Math.max(previous?.lastSeenAt ?? rowTime, row.lastSeenAt ?? rowTime)
        try {
          await this.seedQueue.enqueue({
            ...row,
            type: 'seed',
            recordType: ROUTER_SEED_RECORD_TYPE,
            channelPubkey,
            receivedAt,
            firstSeenAt,
            lastSeenAt,
            meta: { channelPubkey: seed.channelPubkey },
            [SEED_KEY]: seedKey,
            [SEED_TIME]: lastSeenAt || rowTime
          })
          break
        } catch (error) {
          if (error?.name !== 'ConstraintError') throw error
          if (attempt === SEED_QUEUE_UPSERT_ATTEMPTS - 1) throw error
        }
      }
    }
    await this.pruneStoredSeeds(channelPubkey)
  }

  checkCapacity () {
    if (this.capacityCheck) return this.capacityCheck
    const work = (async () => {
      if (this.closePromise || !this.pauseReasons.has('capacity')) return
      const { usedBytes, maxBytes } = await this.queue.getCapacity()
      const resumeAtBytes = this.capacityResumeAtBytes ||
        Math.min(
          inboxCapacityLimits(maxBytes).resumeAtBytes,
          Math.max(0, maxBytes - this.capacityRequiredBytes)
        )
      if (!this.closePromise && usedBytes <= resumeAtBytes) await this.resume('capacity')
    })()
    this.capacityCheck = work
    work.then(() => { this.capacityCheck = null }, () => { this.capacityCheck = null })
    return work
  }

  applyCapacityRecoveryTarget (capacity) {
    const limits = inboxCapacityLimits(capacity?.maxBytes)
    const requiredBytes = Number.isSafeInteger(capacity?.requiredBytes) && capacity.requiredBytes >= 0
      ? capacity.requiredBytes
      : 0
    this.capacityRequiredBytes = Math.max(this.capacityRequiredBytes, requiredBytes)
    this.capacityResumeAtBytes = Math.min(
      limits.resumeAtBytes,
      Math.max(0, limits.maxBytes - requiredBytes)
    )
  }

  startCapacityMonitor () {
    if (this.capacityTimer) return
    this.capacityTimer = setInterval(() => this.checkCapacity().catch(error => this.onError?.(error)), 1000)
    this.capacityTimer.unref?.()
  }

  async inboxCapacitySummary () {
    const buckets = new Map()
    const codeBuckets = new Map()
    const channels = new Set()
    const now = nowSeconds()
    let count = 0
    let bytes = 0
    for await (const item of this.queue.storedItems()) {
      const type = ['message', 'ask', 'reply', 'tell', 'yell', 'nym'].includes(item?.type) ? item.type : 'other'
      const receivedAt = Number.isSafeInteger(item?.receivedAt) && item.receivedAt >= 0 ? item.receivedAt : null
      const ageSeconds = receivedAt == null ? null : Math.max(0, now - receivedAt)
      let ageBucket = 'unknown'
      if (ageSeconds != null) {
        if (ageSeconds < 3600) ageBucket = '<1h'
        else if (ageSeconds < 86400) ageBucket = '1-24h'
        else if (ageSeconds < 7 * 86400) ageBucket = '1-7d'
        else ageBucket = '>7d'
      }
      const key = `${type}:${ageBucket}`
      const itemBytes = encoder.encode(JSON.stringify(item)).length
      const bucket = buckets.get(key) || { type, ageBucket, count: 0, bytes: 0 }
      bucket.count++
      bucket.bytes += itemBytes
      buckets.set(key, bucket)
      const code = safeDiagnosticToken(messageCode(item))
      if (code) {
        const codeKey = `${type}:${code}`
        const codeBucket = codeBuckets.get(codeKey) || { type, code, count: 0, bytes: 0 }
        codeBucket.count++
        codeBucket.bytes += itemBytes
        codeBuckets.set(codeKey, codeBucket)
      }
      if (typeof item?.channelPubkey === 'string' && item.channelPubkey) channels.add(item.channelPubkey)
      count++
      bytes += itemBytes
    }
    return {
      count,
      bytes,
      channelCount: channels.size,
      buckets: [...buckets.values()].sort((a, b) =>
        a.type.localeCompare(b.type) || a.ageBucket.localeCompare(b.ageBucket)
      ),
      ...(codeBuckets.size
        ? {
            codes: [...codeBuckets.values()]
              .sort((a, b) => a.type.localeCompare(b.type) || a.code.localeCompare(b.code))
              .slice(0, 32)
          }
        : {})
    }
  }

  async beginCapacityPressure (capacity, { channelPubkey, interruptionAt = nowSeconds() } = {}) {
    if (channelPubkey) this.recordInterruption([channelPubkey], interruptionAt)
    this.applyCapacityRecoveryTarget(capacity)
    const pause = this.pauseReasons.has('capacity') ? null : this.pause('capacity')
    pause?.catch(error => this.onError?.(error))
    this.startCapacityMonitor()
    this.wakeDeliveries()
    this.onMessageQueued?.()
    let summary
    try { summary = await this.inboxCapacitySummary() } catch {}
    return Object.assign(new Error('PRIVATE_MESSENGER_CAPACITY_PRESSURE'), {
      code: 'PRIVATE_MESSENGER_CAPACITY_PRESSURE',
      queue: 'inbox',
      usedBytes: capacity?.usedBytes,
      highWaterBytes: inboxCapacityLimits(capacity?.maxBytes).highWaterBytes,
      resumeAtBytes: this.capacityResumeAtBytes,
      maxBytes: capacity?.maxBytes,
      pauseReasons: this.readStatus().pauseReasons,
      ...(summary ? { summary } : {})
    })
  }

  wakeDeliveries () {
    for (const wake of this.deliveryWaiters) wake()
    this.deliveryWaiters.clear()
  }

  // A cancellable iterator, including while next() is waiting on an empty queue.
  messages (options = {}) {
    normalizeReservePriorities(options?.priorities)
    let cancelled = false
    const held = new Set()
    let tail = Promise.resolve()
    const next = async () => {
      while (true) {
        if (cancelled || this.closePromise) break
        const delivery = await this.nextMessage({ priorities: options?.priorities })
        if (delivery) {
          if (cancelled || this.closePromise) { await delivery.nack(); break }
          held.add(delivery)
          delivery.settled.then(() => held.delete(delivery))
          return { value: delivery, done: false }
        }
        await new Promise(resolve => {
          const wake = () => { clearTimeout(timer); this.deliveryWaiters.delete(wake); resolve() }
          const timer = setTimeout(wake, 250)
          this.deliveryWaiters.add(wake)
          if (cancelled || this.closePromise) wake()
        })
      }
      return { done: true }
    }
    return {
      [Symbol.asyncIterator] () { return this },
      next: () => { const work = tail.then(next); tail = work.catch(() => {}); return work },
      return: async () => {
        cancelled = true
        this.wakeDeliveries()
        await tail
        await Promise.all([...held].map(delivery => delivery.nack()))
        return { done: true }
      }
    }
  }

  get supportsPriorityLanes () {
    return true
  }

  nextMessage (options = {}) {
    const priorities = normalizeReservePriorities(options?.priorities)
    const work = this.reserveMessage({ priorities })
    this.deliveryReads.add(work)
    work.then(() => this.deliveryReads.delete(work), () => this.deliveryReads.delete(work))
    return work
  }

  async reserveMessage ({ priorities = DEFAULT_RESERVE_PRIORITIES } = {}) {
    this.assertOpen()
    this.touchStorageActivity().catch(err => this.onError?.(err))
    await this.queueOperationTail
    const reservation = await this.queue.reserve({
      nackCoalescingIndex: COALESCING_INDEX,
      priorityIndex: DELIVERY_PRIORITY_INDEX,
      priorities
    })
    if (!reservation) return null
    if (this.closePromise) { await reservation.nack(); return null }
    const capacityEgress = this.createCapacityEgress()
    let finish
    const settled = new Promise(resolve => { finish = resolve })
    const done = reason => {
      clearInterval(timer)
      capacityEgress.release(reason)
      this.deliveries.delete(delivery)
      finish()
      this.wakeDeliveries()
    }
    const settle = async (method, options) => {
      const result = await reservation[method](options)
      done(result ? undefined : ownershipLostError(reservation.lastFailure?.code))
      if (method === 'ack' && result && !this.closePromise && this.pauseReasons.has('capacity')) {
        this.checkCapacity().catch(err => this.onError?.(err))
      }
      return result
    }
    const delivery = {
      message: withoutQueueMetadata(reservation.item),
      ack: () => settle('ack'),
      nack: options => settle('nack', options),
      checkpoint: async progress => {
        const result = await reservation.checkpoint(progress)
        if (!result) done(ownershipLostError(reservation.lastFailure?.code))
        return result
      },
      capacityEgress: capacityEgress.messenger,
      ownershipSignal: capacityEgress.token.controller.signal,
      get progress () { return reservation.progress },
      get lastFailure () { return reservation.lastFailure }
    }
    Object.defineProperty(delivery, 'settled', { value: settled })
    this.deliveries.add(delivery)
    const timer = setInterval(() => {
      reservation.renew().then(
        ok => { if (!ok) done(ownershipLostError(reservation.lastFailure?.code)) },
        err => { done(err); this.onError?.(err) }
      )
    }, 10000)
    timer.unref?.()
    return delivery
  }

  async ask (options = {}) {
    const {
      channelPubkey = this.defaultChannelPubkey(), receiverPubkey, relays, relayToReceivers,
      message, code, payload, error, content, idempotencyKey, deletionPubkey, useBulkPacing = false,
      seedable = true
    } = options
    assertSeedableOption(seedable)
    const effectiveSeedable = seedable && !NON_SEEDABLE_PROTOCOL_CODES.has(resolvedMessageCode(message, code))
    const capacityEgress = this.capacityEgressFor(options)
    const normalizedIdempotencyKey = normalizeIdempotencyKey(idempotencyKey) || undefined
    const channel = this.requireWritableChannel(channelPubkey, { capacityEgress })
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys: [receiverPubkey], relays, relayToReceivers, capacityEgress, seedable: effectiveSeedable })
      this.debugSend('ask', channelPubkey, { code, receiverPubkey })
      return await this._privateMessage.ask({
        senderSigner: this.userSigner,
        imkcSigner: this.contentKeySigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        receiverPubkey,
        ...routing,
        expirationSeconds: this.eventExpirationSecondsFor(channel),
        temporaryStorageArea: this.temporaryStorageArea,
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        message,
        code,
        payload,
        error,
        content,
        idempotencyKey: normalizedIdempotencyKey,
        useBulkPacing,
        seedable: effectiveSeedable,
        onPreparedSeed: effectiveSeedable ? this.outgoingSeedHandler(channelPubkey) : undefined,
        _getIykcProofs: this.contentKeyLookup()
      })
    } finally { releaseActivity() }
  }

  async reply (options = {}) {
    const {
      channelPubkey = this.defaultChannelPubkey(), question, receiverPubkey, relays, relayToReceivers,
      message, code, payload, error, content, idempotencyKey, deletionPubkey, expiresAt, useBulkPacing = false,
      seedable = true
    } = options
    assertSeedableOption(seedable)
    const effectiveSeedable = seedable && !NON_SEEDABLE_PROTOCOL_CODES.has(resolvedMessageCode(message, code))
    const capacityEgress = this.capacityEgressFor(options)
    const normalizedIdempotencyKey = normalizeIdempotencyKey(idempotencyKey) || undefined
    const channel = this.requireWritableChannel(channelPubkey, { capacityEgress })
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const expirationSeconds = replyExpirationSeconds(
        this.eventExpirationSecondsFor(channel),
        expiresAt,
        this._now()
      )
      const resolvedReceiverPubkey = receiverPubkey || question?.pubkey || ''
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys: [resolvedReceiverPubkey], relays, relayToReceivers, capacityEgress, seedable: effectiveSeedable })
      this.debugSend('reply', channelPubkey, { code, receiverPubkey: receiverPubkey || question?.pubkey || '' })
      return await this._privateMessage.reply({
        senderSigner: this.userSigner,
        imkcSigner: this.contentKeySigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        question,
        receiverPubkey,
        ...routing,
        expirationSeconds,
        temporaryStorageArea: this.temporaryStorageArea,
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        message,
        code,
        payload,
        error,
        content,
        idempotencyKey: normalizedIdempotencyKey,
        useBulkPacing,
        seedable: effectiveSeedable,
        onPreparedSeed: effectiveSeedable ? this.outgoingSeedHandler(channelPubkey) : undefined,
        _getIykcProofs: this.contentKeyLookup()
      })
    } finally { releaseActivity() }
  }

  async tell (options = {}) {
    const {
      channelPubkey = this.defaultChannelPubkey(), receiverPubkey, relays, relayToReceivers,
      message, code, payload, error, content, idempotencyKey, deletionPubkey, useBulkPacing = false,
      seedable = true
    } = options
    assertSeedableOption(seedable)
    const effectiveSeedable = seedable && !NON_SEEDABLE_PROTOCOL_CODES.has(resolvedMessageCode(message, code))
    const capacityEgress = this.capacityEgressFor(options)
    const normalizedIdempotencyKey = normalizeIdempotencyKey(idempotencyKey) || undefined
    const channel = this.requireWritableChannel(channelPubkey, { capacityEgress })
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys: [receiverPubkey], relays, relayToReceivers, capacityEgress, seedable: effectiveSeedable })
      this.debugSend('tell', channelPubkey, { code, receiverPubkey })
      return await this._privateMessage.tell({
        senderSigner: this.userSigner,
        imkcSigner: this.contentKeySigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        receiverPubkey,
        ...routing,
        expirationSeconds: this.eventExpirationSecondsFor(channel),
        temporaryStorageArea: this.temporaryStorageArea,
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        message,
        code,
        payload,
        error,
        content,
        idempotencyKey: normalizedIdempotencyKey,
        useBulkPacing,
        seedable: effectiveSeedable,
        onPreparedSeed: effectiveSeedable ? this.outgoingSeedHandler(channelPubkey) : undefined,
        _getIykcProofs: this.contentKeyLookup()
      })
    } finally { releaseActivity() }
  }

  async yell (options = {}) {
    const {
      channelPubkey = this.defaultChannelPubkey(), receiverPubkeys, relays, relayToReceivers,
      message, code, payload, error, content, idempotencyKey, deletionPubkey, createdAt, createdAtMs,
      onPreparedSeed, preparedPublication, preparedPublications, useBulkPacing = false,
      seedable = true
    } = options
    assertSeedableOption(seedable)
    const effectiveSeedable = seedable && !NON_SEEDABLE_PROTOCOL_CODES.has(resolvedMessageCode(message, code))
    const capacityEgress = this.capacityEgressFor(options)
    const normalizedIdempotencyKey = normalizeIdempotencyKey(idempotencyKey) || undefined
    const channel = this.requireWritableChannel(channelPubkey, { capacityEgress })
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
      const receivers = uniq(receiverPubkeys?.length
        ? receiverPubkeys
        : prepared.flatMap(publication => publication.receiverPubkeys || []))
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys: receivers, relays, relayToReceivers, capacityEgress, seedable: effectiveSeedable })
      this.debugSend('yell', channelPubkey, { code, receiverPubkeys: receivers })
      return await this._privateMessage.yell({
        senderSigner: this.userSigner,
        imkcSigner: this.contentKeySigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        receiverPubkeys: receivers,
        ...routing,
        expirationSeconds: this.eventExpirationSecondsFor(channel),
        temporaryStorageArea: this.temporaryStorageArea,
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        message,
        code,
        payload,
        error,
        content,
        idempotencyKey: normalizedIdempotencyKey,
        createdAt,
        createdAtMs,
        useBulkPacing,
        seedable: effectiveSeedable,
        onPreparedSeed: effectiveSeedable ? (onPreparedSeed || this.outgoingSeedHandler(channelPubkey)) : undefined,
        preparedPublications: prepared.length ? prepared : undefined,
        _getIykcProofs: this.contentKeyLookup()
      })
    } finally { releaseActivity() }
  }

  async broadcastRumor ({ channelPubkey = this.defaultChannelPubkey(), receiverPubkeys, relays, relayToReceivers, rumor, deletionPubkey, signal, attemptStartedAt, onPreparedSeed, preparedPublication, preparedPublications, onDebug, useBulkPacing = false, seedable = true, capacityEgress, [CAPACITY_EGRESS]: scopedCapacityEgress }) {
    assertSeedableOption(seedable)
    const capacityEgressToken = this.capacityEgressFor({ capacityEgress: scopedCapacityEgress || capacityEgress })
    const channel = this.requireWritableChannel(channelPubkey, { capacityEgress: capacityEgressToken })
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
      const receivers = uniq(receiverPubkeys?.length
        ? receiverPubkeys
        : prepared.flatMap(publication => publication.receiverPubkeys || []))
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys: receivers, relays, relayToReceivers, signal, attemptStartedAt, onDebug, capacityEgress: capacityEgressToken, seedable })
      this.debugSend('broadcastRumor', channelPubkey, { receiverPubkeys: receivers })
      return await this._privateMessage.broadcastRumor({
        senderSigner: this.userSigner,
        imkcSigner: this.contentKeySigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        receiverPubkeys: receivers,
        ...routing,
        expirationSeconds: this.eventExpirationSecondsFor(channel),
        temporaryStorageArea: this.temporaryStorageArea,
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        rumor,
        useBulkPacing,
        seedable,
        onPreparedSeed: seedable ? (onPreparedSeed || this.outgoingSeedHandler(channelPubkey)) : undefined,
        preparedPublications: prepared.length ? prepared : undefined,
        _getIykcProofs: this.contentKeyLookup()
      })
    } finally { releaseActivity() }
  }

  async broadcastEvent ({ channelPubkey = this.defaultChannelPubkey(), receiverPubkeys, relays, relayToReceivers, event, deletionPubkey, signal, attemptStartedAt, onPreparedSeed, preparedPublication, preparedPublications, onDebug, useBulkPacing = false, seedable = true, capacityEgress, [CAPACITY_EGRESS]: scopedCapacityEgress }) {
    assertSeedableOption(seedable)
    const capacityEgressToken = this.capacityEgressFor({ capacityEgress: scopedCapacityEgress || capacityEgress })
    const channel = this.requireWritableChannel(channelPubkey, { capacityEgress: capacityEgressToken })
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
      const receivers = uniq(receiverPubkeys?.length
        ? receiverPubkeys
        : prepared.flatMap(publication => publication.receiverPubkeys || []))
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys: receivers, relays, relayToReceivers, signal, attemptStartedAt, onDebug, capacityEgress: capacityEgressToken, seedable })
      this.debugSend('broadcastEvent', channelPubkey, { receiverPubkeys: receivers })
      return await this._privateMessage.broadcastEvent({
        senderSigner: this.userSigner,
        imkcSigner: this.contentKeySigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        receiverPubkeys: receivers,
        ...routing,
        expirationSeconds: this.eventExpirationSecondsFor(channel),
        temporaryStorageArea: this.temporaryStorageArea,
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        event,
        useBulkPacing,
        seedable,
        onPreparedSeed: seedable ? (onPreparedSeed || this.outgoingSeedHandler(channelPubkey)) : undefined,
        preparedPublications: prepared.length ? prepared : undefined,
        _getIykcProofs: this.contentKeyLookup()
      })
    } finally { releaseActivity() }
  }

  async broadcastNymRumor ({ channelPubkey = this.defaultChannelPubkey(), receiverPubkeys, relays, relayToReceivers, rumor, nymSigner, deletionPubkey, useBulkPacing = false }) {
    const channel = this.requireWritableChannel(channelPubkey)
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const resolvedNymSigner = this.requireNymSigner(channel, nymSigner)
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys, relays, relayToReceivers })
      this.debugSend('broadcastNymRumor', channelPubkey, { receiverPubkeys })
      return await this._privateMessage.broadcastNymRumor({
        nymSigner: resolvedNymSigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        ...routing,
        expirationSeconds: this.eventExpirationSecondsFor(channel),
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        rumor,
        useBulkPacing
      })
    } finally { releaseActivity() }
  }

  async broadcastNymEvent ({ channelPubkey = this.defaultChannelPubkey(), receiverPubkeys, relays, relayToReceivers, event, nymSigner, deletionPubkey, useBulkPacing = false }) {
    const channel = this.requireWritableChannel(channelPubkey)
    const releaseActivity = this.decryptionScheduler.activity(channelPubkey)
    try {
      const resolvedNymSigner = this.requireNymSigner(channel, nymSigner)
      const routing = await this.resolveSendRouting({ channel, receiverPubkeys, relays, relayToReceivers })
      this.debugSend('broadcastNymEvent', channelPubkey, { receiverPubkeys })
      return await this._privateMessage.broadcastNymEvent({
        nymSigner: resolvedNymSigner,
        privateChannelSigner: channel.signer,
        privateChannelReaderPubkey: channel.readerPubkey,
        ...routing,
        expirationSeconds: this.eventExpirationSecondsFor(channel),
        deletionPubkey,
        autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
        event,
        useBulkPacing
      })
    } finally { releaseActivity() }
  }

  async publishSeederPresence (channelPubkey = this.defaultChannelPubkey(), { signal } = {}) {
    const channel = this.requireWritableChannel(channelPubkey)
    if (!this.offlineRecoverySecondsFor(channel)) return null
    const receiverPubkeys = uniq([...this.knownSeeders(channelPubkey), this.userPubkey])
    const routing = await this.resolveSendRouting({ channel, receiverPubkeys, signal, seedable: false })
    this.debugSend('yell', channelPubkey, { code: SEEDER_PRESENCE_CODE, receiverPubkeys })
    return this._privateMessage.yell({
      senderSigner: backgroundSigner(this.userSigner, this._waitForForeground, signal),
      imkcSigner: backgroundSigner(this.contentKeySigner, this._waitForForeground, signal),
      privateChannelSigner: backgroundSigner(channel.signer, this._waitForForeground, signal),
      privateChannelReaderPubkey: channel.readerPubkey,
      receiverPubkeys,
      ...routing,
      expirationSeconds: this.eventExpirationSecondsFor(channel),
      temporaryStorageArea: this.temporaryStorageArea,
      autoDeletionCapability: this.autoDeletionCapabilityFor(channel),
      code: SEEDER_PRESENCE_CODE,
      payload: {},
      useBulkPacing: true,
      seedable: false,
      _getIykcProofs: this.contentKeyLookup()
    })
  }

  async startPresencePublisher (channelPubkey) {
    if (this.pauseReasons.size || !this.desiredChannels.has(channelPubkey) || !this.offlineRecoverySecondsFor(channelPubkey)) return
    if (this.presenceTimers.has(channelPubkey)) return
    if (this.presenceJobs.has(channelPubkey)) return this.presenceJobs.get(channelPubkey).work
    const job = { controller: new AbortController(), work: null }
    const active = () => this.presenceJobs.get(channelPubkey) === job && !this.pauseReasons.size && !this.closePromise && this.desiredChannels.has(channelPubkey)
    let publishing = false
    const publish = async () => {
      if (!active() || publishing) return
      publishing = true
      let release
      try {
        release = await this.presenceAdmission.acquire(job.controller.signal)
        job.controller.signal.addEventListener('abort', release, { once: true })
        if (active()) await this.publishSeederPresence(channelPubkey, { signal: job.controller.signal })
      } catch (error) {
        if (active()) this.onError?.(Object.assign(new Error(error?.message, { cause: error }), { operation: 'private-messenger.background', phase: 'presence' }))
      } finally {
        if (release) { job.controller.signal.removeEventListener('abort', release); release() }
        publishing = false
      }
    }
    const work = Promise.resolve().then(async () => {
      await publish()
      if (!active()) return
      const timer = this._setInterval(publish, this.seederPresenceIntervalMs)
      timer?.unref?.()
      this.presenceTimers.set(channelPubkey, timer)
    })
    job.work = work
    this.presenceJobs.set(channelPubkey, job)
    return work
  }

  stopPresencePublisher (channelPubkey) {
    this.presenceJobs.get(channelPubkey)?.controller.abort()
    this.presenceJobs.delete(channelPubkey)
    const timer = this.presenceTimers.get(channelPubkey)
    if (timer) this._clearInterval(timer)
    this.presenceTimers.delete(channelPubkey)
  }

  async reconcilePresencePublishers () {
    const starts = []
    for (const pubkey of [...this.presenceTimers.keys()]) {
      if (this.pauseReasons.size || !this.desiredChannels.has(pubkey) || !doesModeStoreRecoverySeeds(this.channels.get(pubkey)?.mode) || !this.offlineRecoverySecondsFor(pubkey)) this.stopPresencePublisher(pubkey)
    }
    for (const [pubkey, channel] of this.channels) {
      if (!this.pauseReasons.size && this.desiredChannels.has(pubkey) && doesModeStoreRecoverySeeds(channel.mode) && this.offlineRecoverySecondsFor(channel)) starts.push(this.startPresencePublisher(pubkey))
      else this.stopPresencePublisher(pubkey)
    }
    await Promise.all(starts)
  }

  createMissingMessageReplyPacker (options) {
    return createMissingMessageReplyPacker({ messenger: this, ...options })
  }

  createEventReplyPacker (options) {
    return createEventReplyPacker({ messenger: this, ...options })
  }

  defaultChannelPubkey () {
    return this.channels.keys().next().value
  }

  requireChannel (pubkey) {
    const channel = this.channels.get(pubkey)
    if (!channel) throw new ValidationError('UNKNOWN_CHANNEL')
    return channel
  }

  capacityEgressFor (options) {
    const token = options?.[CAPACITY_EGRESS] || options?.capacityEgress
    if (!token) return null
    if (!token.active || token.controller?.signal?.aborted) throw expiredCapacityEgress()
    return token
  }

  createCapacityEgress () {
    const token = { active: true, controller: new AbortController() }
    const scopedMethod = method => options => {
      if (!token.active) return Promise.reject(expiredCapacityEgress())
      return this[method]({ ...(options || {}), [CAPACITY_EGRESS]: token })
    }
    return {
      messenger: Object.freeze({
        ask: scopedMethod('ask'),
        reply: scopedMethod('reply'),
        tell: scopedMethod('tell'),
        yell: scopedMethod('yell'),
        broadcastRumor: scopedMethod('broadcastRumor'),
        broadcastEvent: scopedMethod('broadcastEvent')
      }),
      token,
      release (reason = expiredCapacityEgress()) {
        if (!token.active) return
        token.active = false
        token.controller.abort(reason)
      }
    }
  }

  sendingPaused () {
    return [...this.pauseReasons].some(reason => reason !== 'capacity')
  }

  requireWritableChannel (pubkey, { capacityEgress } = {}) {
    this.capacityEgressFor({ capacityEgress })
    const allowCapacity = Boolean(capacityEgress)
    this.assertOpen()
    if (this.sendingPaused()) throw this.pausedError()
    if (this.pauseReasons.has('capacity') && !allowCapacity) throw capacityPausedError()
    const channel = this.requireChannel(pubkey)
    if (!channel.signer) throw new ValidationError('PRIVATE_CHANNEL_WRITER_REQUIRED')
    return channel
  }

  autoDeletionCapabilityFor (channel) {
    return channel.autoDeletionCapability ?? this.autoDeletionCapability
  }

  requestedOfflineRecoverySecondsFor (channelOrPubkey) {
    const channel = typeof channelOrPubkey === 'string'
      ? this.channels.get(channelOrPubkey)
      : channelOrPubkey
    if (channel?.offlineRecoverySeconds !== undefined) return channel.offlineRecoverySeconds
    const pubkey = typeof channelOrPubkey === 'string' ? channelOrPubkey : channelOrPubkey?.pubkey
    const persisted = pubkey ? this.state.channels[pubkey]?.offlineRecoverySeconds : undefined
    return persisted === undefined
      ? this.offlineRecoverySeconds
      : normalizeOfflineRecoverySeconds(persisted)
  }

  offlineRecoverySecondsFor (channelOrPubkey) {
    return Math.min(
      this.requestedOfflineRecoverySecondsFor(channelOrPubkey),
      this.staleChannelSeconds,
      this.identityStorageRetentionSeconds
    )
  }

  staleChannelSecondsForCleanup () {
    return Math.min(this.staleChannelSeconds, this.identityStorageRetentionSeconds)
  }

  eventExpirationSecondsFor (channel) {
    return this.offlineRecoverySecondsFor(channel) || privateChannel.EXPIRATION_SECONDS
  }

  receivedChunkTtlMsFor (channel) {
    const seconds = this.offlineRecoverySecondsFor(channel)
    return seconds ? seconds * 1000 : DEFAULT_RECEIVED_CHUNK_TTL_MS
  }

  async applyRecoveryPolicies (channels, { prune = true } = {}) {
    return this.runQueueOperation(async () => {
      const state = this.readState()
      const now = nowSeconds()
      for (const channel of channels) {
        const current = state.channels[channel.pubkey] || {}
        const requestedSeconds = channel.offlineRecoverySeconds
        const effectiveSeconds = this.offlineRecoverySecondsFor(channel)
        current.offlineRecoverySeconds = requestedSeconds
        if (!effectiveSeconds) {
          delete current.openOfflineStart
          current.offlineRanges = []
        } else {
          const cutoff = now - effectiveSeconds
          current.offlineRanges = mergeRanges((current.offlineRanges || [])
            .filter(range => range.end >= cutoff)
            .map(range => ({ ...range, start: Math.max(range.start, cutoff) })))
          if (current.openOfflineStart) current.openOfflineStart = Math.max(current.openOfflineStart, cutoff)
        }
        state.channels[channel.pubkey] = current
      }
      this.writeState(state)
      await this.flushStateWrites()
      for (const channel of channels) {
        if (!this.offlineRecoverySecondsFor(channel)) this.dropRecoveryState(channel.pubkey)
      }
      if (prune) for (const channel of channels) await this.pruneStoredSeeds(channel.pubkey)
    })
  }

  requireNymSigner (channel, override) {
    const signer = override || channel?.nymSigner || this.nymSigner
    if (!signer?.getPublicKey) throw new ValidationError('NYM_SIGNER_REQUIRED')
    return signer
  }

  contentKeyLookup () {
    return this.useContentKeys ? undefined : noContentKeys
  }

  recordRecoveryWindow (pubkey) {
    const seconds = this.offlineRecoverySecondsFor(pubkey)
    if (!seconds) return
    const now = nowSeconds()
    const current = this.readState().channels[pubkey] || {}
    const checkpoint = Math.max(
      current.lastSeenAt || 0,
      current.recoveredThrough || 0,
      current.askedThrough || 0
    )
    const since = current.askedThrough
      ? Math.max(current.askedThrough + 1, checkpoint - this.offlineSkewSeconds)
      : checkpoint
        ? checkpoint - this.offlineSkewSeconds
        : now - seconds
    this.addOfflineRange(pubkey, Math.max(0, now - seconds, since), now)
  }

  scheduleReloadGap (pubkey) {
    this.cancelReloadGap(pubkey)
    if (!this.offlineRecoverySecondsFor(pubkey)) return
    const current = this.readState().channels[pubkey]
    const start = current?.openOfflineStart ?? current?.lastSeenAt
    if ((start == null && !current?.offlineRanges?.length) || this.pauseReasons.size) return
    const revision = this.watchRevisionByChannel.get(pubkey) || 0
    const token = {}
    const timer = this._setTimeout(async () => {
      const scheduled = this.reloadGapTimers.get(pubkey)
      if (scheduled?.token !== token) return
      this.reloadGapTimers.delete(pubkey)
      if (this.closePromise || !this.channels.has(pubkey) || !this.stopByChannel.has(pubkey)) return
      if ((this.watchRevisionByChannel.get(pubkey) || 0) !== revision) return
      if (start != null) this.addOfflineRange(pubkey, Math.max(0, start - this.offlineSkewSeconds), nowSeconds())
      const priority = this.recoveryPriorities(pubkey)
      const backgroundOnly = this.deferColdRecovery && priority.length === 0
      if (backgroundOnly) {
        const ranges = this.readState().channels[pubkey]?.offlineRanges || []
        const range = ranges.toSorted((left, right) => right.end - left.end)[0]
        if (range) {
          const end = Math.min(range.end, nowSeconds())
          const entry = {
            start: Math.max(range.start, end - this.priorityTailSeconds),
            end,
            type: 'tail',
            background: true,
            createdAt: Date.now(),
            expiresAt: Date.now() + this.priorityTtlMs
          }
          this.recoveryPriority.set(pubkey, [entry])
        }
      }
      try { await this.recoverOfflineRanges([pubkey], { priorityOnly: backgroundOnly }) } catch (err) {
        if (!isExpectedRecoveryPause(err)) this.onError?.(err)
      }
      if (!backgroundOnly && !this.closePromise && !this.pauseReasons.size && this.desiredChannels.has(pubkey) && this.hasPendingRecovery(pubkey)) {
        this.scheduleOfflineRecovery(pubkey, { startDelayMs: 1000 })
      }
    }, this.reloadGapDelayMs)
    this.reloadGapTimers.set(pubkey, { timer, token, revision })
  }

  cancelReloadGap (pubkey) {
    const scheduled = this.reloadGapTimers.get(pubkey)
    if (!scheduled) return
    this.reloadGapTimers.delete(pubkey)
    this._clearTimeout(scheduled.timer)
  }

  ensureNetworkWatchers () {
    if (typeof window === 'undefined') return
    if (!this.stopOffline) {
      const offline = () => { this.pauseInternally('network').catch(err => this.onError?.(err)) }
      window.addEventListener('offline', offline)
      this.stopOffline = () => window.removeEventListener('offline', offline)
    }
    if (!this.stopOnline) {
      const online = () => { this.syncPauseRecovery(); this.pauseRecoveries.get('network')?.wake() }
      window.addEventListener('online', online)
      this.stopOnline = () => window.removeEventListener('online', online)
    }
  }

  async askSeedersForMissingRange (channelPubkey, since, until, { priority = 'lower' } = {}) {
    const { asks } = await this.#askSeedersForMissingRangeAttempt(channelPubkey, since, until, { priority })
    return asks
  }

  async #askSeedersForMissingRangeAttempt (channelPubkey, since, until, { seeders, priority = 'lower' } = {}) {
    if (this.pauseReasons.size) throw this.pausedError()
    if (!this.offlineRecoverySecondsFor(channelPubkey)) return { asks: [], failures: [] }
    if (!this.channels.get(channelPubkey)?.signer) return { asks: [], failures: [] }
    const candidates = seeders ?? this.recoverySeeders(channelPubkey)
    if (!candidates.length || until < since) return { asks: [], failures: [] }

    const asks = []
    const failures = []
    for (const seeder of candidates) {
      if (this.pauseReasons.size) throw this.pausedError()
      try {
        const ask = await this.ask({
          channelPubkey,
          receiverPubkey: seeder,
          code: MISSING_MESSAGES_ASK_CODE,
          payload: {
            since,
            until,
            ...(priority === 'normal' ? {} : { priority })
          },
          useBulkPacing: priority !== 'normal',
          seedable: false
        })
        await assertMessagePublished(ask, ask.question)
        asks.push(ask)
      } catch (err) {
        const error = sanitizePublicationError(err, {
          operation: 'seeder-recovery-ask',
          channelPubkey,
          seederPubkey: seeder,
          since,
          until
        })
        failures.push({ seeder, error })
        console.warn('private-messenger seeder recovery ask failed', JSON.stringify(publicationFailureDiagnostic(error)))
      }
    }
    return { asks, failures }
  }

  async askSeedersForRelayLeftEdge (channelPubkey, range, fetchedEvents) {
    const { asks } = await this.#askSeedersForRelayLeftEdgeAttempt(channelPubkey, range, oldestCreatedAt(fetchedEvents))
    return asks
  }

  async #askSeedersForRelayLeftEdgeAttempt (channelPubkey, range, oldest) {
    const until = oldest == null ? range.end : Math.min(range.end, oldest)
    if (until < range.start) return { asks: [], failures: [] }
    return this.#askSeedersForMissingRangeAttempt(channelPubkey, range.start, until)
  }

  async replyWithStoredSeeds (channelPubkey, message, { messenger = this } = {}) {
    const payload = isPlainObject(message.payload?.payload) ? message.payload.payload : {}
    const since = Number.isFinite(payload.since) ? payload.since : undefined
    const until = Number.isFinite(payload.until) ? payload.until : undefined
    const priority = payload.priority === 'lower' || payload.priority === 'lowest'
      ? payload.priority
      : 'normal'
    const packer = createMissingMessageReplyPacker({
      messenger,
      channelPubkey,
      question: message.event,
      receiverPubkey: message.event?.pubkey,
      since,
      until,
      priority,
      sendEmptyReply: !this.offlineRecoverySecondsFor(channelPubkey)
    })

    if (this.offlineRecoverySecondsFor(channelPubkey)) {
      const seen = new Set()
      const key = seed => seed.router ? routerSeedRowKey(seed) : nymCarrierSeedKey(seed)
      const sendStored = async seeds => {
        let present
        if (typeof this.seedStorage?.hasMany === 'function') present = await this.seedStorage.hasMany(seeds)
        else {
          present = []
          for (const seed of seeds) present.push(await this.seedStorage.has(seed))
        }
        if (!Array.isArray(present) || present.length !== seeds.length) throw new ValidationError('INVALID_RECOVERY_STORAGE_RESULT')
        for (let index = 0; index < seeds.length; index++) if (present[index]) await packer.update(seeds[index])
      }
      const pending = this._pendingSeedRecords({ channelPubkey, receiverPubkey: message.event?.pubkey, since, until })
      for (const seed of pending) {
        if (seed.channelPubkey !== channelPubkey || (seed.receiverPubkey && seed.receiverPubkey !== message.event?.pubkey) || seed.expiresAt <= nowSeconds()) continue
        if (since !== undefined && (seed.lastSeenAt || seed.router.created_at) < since) continue
        if (until !== undefined && (seed.firstSeenAt || seed.router.created_at) > until) continue
        seen.add(key(seed)); await packer.update(seed)
      }
      const stored = []
      for await (const seed of this.seedStorage ? this.seedStorage.iterate({ channelPubkey, receiverPubkey: message.event?.pubkey, since, until }) : this.seedQueue.storedItemsBy('byChannel', channelPubkey)) {
        if (seen.has(key(seed)) || seedRecordTime(seed) < nowSeconds() - this.offlineRecoverySecondsFor(channelPubkey)) continue
        if (!this.seedStorage) {
          await packer.update(seed)
          continue
        }
        stored.push(seed)
        if (stored.length === RECOVERY_STORAGE_BATCH_SIZE) await sendStored(stored.splice(0))
      }
      if (stored.length) await sendStored(stored)
    }
    await packer.finalize()
  }

  async consumeMissingMessagesReply (channelPubkey, message) {
    const payload = message.payload?.payload
    const jsonl = typeof payload?.jsonl === 'string' ? payload.jsonl : ''
    if (!jsonl) return

    for (const line of splitJsonl(jsonl)) {
      const record = parseJson(line, null)
      if (!record) continue
      const pendingRecord = record.recordType === ROUTER_SEED_RECORD_TYPE && isPrivateChannelRouter(record.router)
        ? { format: 'routerRow_v1', channelPubkey, router: record.router, outer: { id: '', created_at: record.lastSeenAt || record.router.created_at } }
        : null
      if (pendingRecord && await this.pendingDecryption.has(pendingRecord)) continue
      let recovered
      try { recovered = await this.messageFromBackfillRecord(channelPubkey, record) } catch (cause) {
        const error = decryptionError(cause, { channelPubkey })
        if (!isDeferredDecryptionError(error) || record.recordType !== ROUTER_SEED_RECORD_TYPE) throw error
        await this.deferDecryption({
          error, record: pendingRecord
        })
        continue
      }
      if (!recovered) continue
      await this.dispatchInboundRumor(recovered.type, channelPubkey, {
        event: recovered.event,
        outer: recovered.outer,
        ...deliveryInfo(recovered.event, recovered.meta?.senderPubkey),
        meta: { ...(recovered.meta || {}), channelPubkey, recoveredFromSeeder: message.event?.pubkey || '' },
        payload: recovered.payload
      }, { source: 'seed-reply' })
    }
  }

  async messageFromBackfillRecord (channelPubkey, record) {
    if (record?.recordType === NYM_CARRIER_SEED_RECORD_TYPE) {
      const event = this._privateChannel.eventFromNymCarriers(record.carriers)
      return {
        type: 'nym',
        event,
        outer: { id: '', created_at: nymCarrierRecordTime(record) },
        meta: { channelPubkey, carriers: record.carriers, ...deliveryInfo(event, record.carriers[0]?.pubkey) },
        payload: parseEventContent(event)
      }
    }

    const routerRecord = record?.recordType === ROUTER_SEED_RECORD_TYPE ? record.router : null
    if (!isPrivateChannelRouter(routerRecord)) return null
    if (!this._privateChannel.unwrapEvent) throw new ValidationError('PRIVATE_CHANNEL_UNWRAP_UNSUPPORTED')

    const channel = this.requireChannel(channelPubkey)
    const router = {
      kind: privateChannel.ROUTER_KIND,
      pubkey: routerRecord.pubkey,
      created_at: routerRecord.created_at || nowSeconds(),
      tags: (routerRecord.tags || []).filter(tag => tag[0] !== 'c').concat([['c', '0', '1']]),
      content: routerRecord.content
    }
    const encryptSigner = channel.readerSigner && channel.readerSigner !== channel.signer ? channel.readerSigner : channel.signer
    const encryptPeerPubkey = encryptSigner === channel.signer ? channel.readerPubkey : channelPubkey
    const outer = {
      kind: privateChannel.PRIVATE_BROADCAST_KIND,
      pubkey: channelPubkey,
      created_at: router.created_at,
      tags: [],
      content: await encryptSigner.nip44v3Encrypt(
        encryptPeerPubkey,
        privateChannel.PRIVATE_BROADCAST_KIND,
        '',
        textToBase64(JSON.stringify(router))
      )
    }
    const event = await this._privateChannel.unwrapEvent({
      receiverSigner: this.userSigner,
      iykcSigner: this.contentKeySigner,
      privateChannelSigner: channel.signer,
      privateChannelReaderSigner: channel.readerSigner,
      privateChannelReaderPubkey: channel.readerPubkey,
      event: outer,
      receiverPubkey: this.userPubkey
    })
    if (!event) return null
    return {
      type: eventType(event),
      event,
      outer,
      meta: { channelPubkey, ...deliveryInfo(event, router.tags.find(tag => tag[0] === 'f')?.[1]) },
      payload: parseEventContent(event)
    }
  }

  async recoverOfflineRanges (channels = [...this.stopByChannel.keys()], { priorityOnly = false } = {}) {
    const failures = []
    for (const pubkey of uniq(channels)) {
      if (this.pauseReasons.size || this.closePromise || !this.desiredChannels.has(pubkey)) continue
      let work = this.recoveries.get(pubkey)
      if (!work) {
        work = this.recoverChannelRanges([pubkey], { priorityOnly })
        this.recoveries.set(pubkey, work)
      }
      try { failures.push(...await work) } finally { if (this.recoveries.get(pubkey) === work) this.recoveries.delete(pubkey) }
    }
    return failures
  }

  recoveryFetchOptions ({ channelPubkey, channel, relays, since, until, signal, partial = false, resume = null }) {
    return {
      _acquirePage: pageSignal => this.recoveryAdmission.acquire(pageSignal),
      signal,
      receivedChunkScope: this.storageLeaseId,
      receiverSigner: this.userSigner,
      iykcSigner: this.contentKeySigner,
      privateChannelSigner: channel.signer,
      privateChannelReaderSigner: channel.readerSigner,
      privateChannelReaderPubkey: channel.readerPubkey,
      privateChannelPubkeys: [channelPubkey],
      receiverPubkey: this.userPubkey,
      relays,
      since: Math.max(0, since),
      until,
      partial,
      resume,
      mode: channel.mode,
      modeByPubkey: { [channelPubkey]: channel.mode },
      receivedChunkTtlMs: this.receivedChunkTtlMsFor(channel),
      receivedChunkIndexedDB: this._indexedDB,
      onEvent: (event, outer, meta) => {
        const type = eventType(event)
        const message = { event, outer, meta, payload: parseEventContent(event) }
        const sender = meta?.senderPubkey ?? meta?.router?.tags?.find(tag => tag[0] === 'f')?.[1]
        if (type === 'yell' && messageCode(message) === SEEDER_PRESENCE_CODE && (!sender || deliveryInfo(event, sender).provenance !== 'hearsay')) {
          return this.receiveSeederPresence(channelPubkey, message)
        }
        return this.receive(channelPubkey, () => this.dispatchInboundRumor(type, channelPubkey, message, { source: 'recovery' }), { event, outer }, { inboundType: type })
      },
      onNymEvent: (event, outer, meta) => this.receive(channelPubkey, () => this.dispatchInboundRumor('nym', channelPubkey, { event, outer, meta, payload: parseEventContent(event) }, { source: 'recovery' }), { event, outer }, { inboundType: 'nym' }),
      onSeedEvent: seed => this.receive(channelPubkey, () => this.enqueueSeed(channelPubkey, seed), seed, { inboundType: 'seed' }),
      onContentKeyUsage: usage => this.handleContentKeyUsage(channelPubkey, usage),
      onDecryptionFailure: failure => this.deferDecryption(failure),
      _onProcessing: pubkey => this.decryptionScheduler.activity(pubkey),
      isDecryptionPending: record => this.pendingDecryption.has(record),
      onError: err => { throw err }
    }
  }

  async hedgedPriorityFetch ({ channelPubkey, channel, candidates, since, until }) {
    const launched = []
    let hedgeTimer = null
    let secondStarted = false
    const launch = candidate => {
      if (this.pauseReasons.size || this.closePromise) {
        return Promise.resolve({ ok: false, relay: candidate.relay, error: this.pausedError() })
      }
      const controller = new AbortController()
      controller.channelPubkey = channelPubkey
      this.recoveryControllers.add(controller)
      const promise = this._privateChannel
        .fetchHistory(this.recoveryFetchOptions({
          channelPubkey,
          channel,
          relays: [candidate.relay],
          since,
          until,
          signal: controller.signal,
          partial: true,
          resume: { [candidate.relay]: candidate.pending }
        }))
        .finally(() => this.recoveryControllers.delete(controller))
        .then(
          history => ({ ok: true, relay: candidate.relay, controller, history }),
          error => ({ ok: false, relay: candidate.relay, controller, error })
        )
      promise.catch(() => {})
      launched.push({ promise, controller })
      return promise
    }
    try {
      const first = launch(candidates[0])
      const hedge = candidates.length > 1
        ? new Promise(resolve => {
          hedgeTimer = this._setTimeout(() => {
            secondStarted = true
            resolve(launch(candidates[1]))
          }, this.priorityHedgeDelayMs)
        })
        : null
      let settled = hedge ? await Promise.race([first, hedge]) : await first
      if (this.pauseReasons.size || this.closePromise) return null
      if (!settled.ok) {
        if (secondStarted && launched.length > 1) settled = await launched[launched.length - 1].promise
        else if (candidates.length > 1) settled = await launch(candidates[1])
      }
      if (this.pauseReasons.size || this.closePromise) return null
      if (!settled.ok) return null
      for (const entry of launched) {
        if (entry.controller === settled.controller) continue
        try { entry.controller.abort() } catch { /* aborted */ }
      }
      return settled
    } finally {
      if (hedgeTimer) this._clearTimeout(hedgeTimer)
    }
  }

  async askPrioritySeeders (channelPubkey, intervals, { priority = 'normal' } = {}) {
    if (!intervals.length) return []
    if (this.pauseReasons.size) throw this.pausedError()
    if (!await this.checkRecoveryOnline()) return []
    const seeders = this.activeRecoverySeeders(channelPubkey)
    if (!seeders.length) return []
    const failures = []
    const asked = []
    for (const interval of mergeRanges(intervals)) {
      if (this.pauseReasons.size) throw this.pausedError()
      const attempt = await this.#askSeedersForMissingRangeAttempt(channelPubkey, interval.start, interval.end, {
        seeders,
        priority
      })
      failures.push(...attempt.failures.map(failure => failure.error))
      if (attempt.asks.length) asked.push(interval)
    }
    if (asked.length) {
      for (const record of this.recoveryRanges.values()) {
        if (record.channelPubkey !== channelPubkey) continue
        const applied = intersectRanges(asked, [{ start: record.start, end: record.end }])
        if (applied.length) await this.applyAskedCoverage(record, applied)
      }
    }
    return failures
  }

  async runPriorityLane (channelPubkey, channel, ranges) {
    const priorities = this.recoveryPriorities(channelPubkey)
    if (!priorities.length) return
    const windowsFor = background => mergeRanges(
      priorities
        .filter(entry => Boolean(entry.background) === background)
        .map(entry => ({ start: entry.start, end: entry.end }))
    )
    const normalWindows = windowsFor(false)
    const backgroundWindows = windowsFor(true)
    const fetchRelays = await this.resolveWatchRelays(channel)
    for (const range of ranges) {
      if (this.pauseReasons.size || this.closePromise) throw this.pausedError()
      const record = this.recoveryRangeRecord(channelPubkey, range)
      this.reconcileRecoveryRelays(record, fetchRelays)
      const priorityIntervals = intersectRanges(
        priorities.map(entry => ({ start: entry.start, end: entry.end })),
        [{ start: range.start, end: range.end }]
      )
      if (!priorityIntervals.length) continue
      const pending = subtractRanges({ start: range.start, end: range.end }, this.recoveryCoverage(record))
      const wanted = intersectRanges(priorityIntervals, pending)
      if (!wanted.length) continue
      const candidates = this.orderedRecoveryRelays(record)
        .map(([relay, state]) => ({ relay, pending: intersectRanges(state.pending, wanted) }))
        .filter(candidate => candidate.pending.length)
        .slice(0, this.priorityHedgeRelays)
      if (candidates.length) {
        const winner = await this.hedgedPriorityFetch({
          channelPubkey,
          channel,
          candidates,
          since: wanted[0].start,
          until: wanted[wanted.length - 1].end
        })
        if (winner?.history) {
          if (this.isPartialRecoveryHistory(winner.history)) this.updateRecoveryRecord(record, winner.history, { completeRelays: new Set() })
          else this.applyRelayCoverage(record, wanted)
        }
      }
      if (this.pauseReasons.size || this.closePromise) throw this.pausedError()
      const currentUncovered = () => intersectRanges(
        wanted,
        subtractRanges({ start: range.start, end: range.end }, this.recoveryCoverage(record))
      )
      const normalUncovered = intersectRanges(currentUncovered(), normalWindows)
      if (normalUncovered.length) await this.askPrioritySeeders(channelPubkey, normalUncovered, { priority: 'normal' })
      const backgroundUncovered = intersectRanges(currentUncovered(), backgroundWindows)
      if (backgroundUncovered.length) await this.askPrioritySeeders(channelPubkey, backgroundUncovered, { priority: 'lower' })
    }
    this.prunePriorityEntries(channelPubkey)
  }

  async recoverChannelRanges (channels, { priorityOnly = false } = {}) {
    const failures = []
    const state = this.readState()
    const now = nowSeconds()
    const online = await this.checkRecoveryOnline()

    for (const pubkey of uniq(channels)) {
      const channel = this.channels.get(pubkey)
      const current = state.channels[pubkey]
      if (!channel || !current?.offlineRanges?.length) {
        this.dropRecoveryState(pubkey)
        continue
      }
      const recoverySeconds = this.offlineRecoverySecondsFor(channel)
      if (!recoverySeconds) {
        this.dropRecoveryState(pubkey)
        continue
      }
      const minStart = now - recoverySeconds
      const processedRanges = new Set(current.offlineRanges.map(range => `${range.start}:${range.end}`))

      if (online) {
        try { await this.runPriorityLane(pubkey, channel, current.offlineRanges) } catch (error) {
          if (!isExpectedRecoveryPause(error)) this.onError?.(error)
        }
      }

      if (priorityOnly) continue

      const remaining = []
      let recoveredThrough = current.recoveredThrough || 0
      for (const range of current.offlineRanges) {
        if (range.end < minStart) continue
        if (!online) { remaining.push(range); continue }
        const watchRevision = this.watchRevisionByChannel.get(pubkey) || 0
        const controller = new AbortController()
        controller.channelPubkey = pubkey
        this.recoveryControllers.add(controller)
        try {
          if (this.pauseReasons.size || this.closePromise || !this.desiredChannels.has(pubkey)) throw this.pausedError()
          const fetchRelays = await this.resolveWatchRelays(channel)
          controller.signal.throwIfAborted()
          const record = this.recoveryRangeRecord(pubkey, range)
          this.reconcileRecoveryRelays(record, fetchRelays)
          const plan = this.recoveryRelayPlan(record)
          if (plan) {
            const history = await this._privateChannel.fetchHistory(this.recoveryFetchOptions({
              channelPubkey: pubkey,
              channel,
              relays: Object.keys(plan),
              since: range.start,
              until: range.end,
              signal: controller.signal,
              partial: true,
              resume: plan
            }))
            controller.signal.throwIfAborted()
            if (this.isPartialRecoveryHistory(history)) {
              this.updateRecoveryRecord(record, history)
              this.applyRecoveryRetryBudget(record)
              if ((history.relays || []).some(entry => entry.status !== 'eose' || entry.pending?.length)) {
                const error = this.recoveryIncompleteError(record, history, range)
                this.onError?.(error)
                failures.push(error)
              }
            } else {
              // Legacy fetch seam (tests/custom channels): resolves only when
              // the whole range was read, so treat it as fully relay-covered.
              this.applyRelayCoverage(record, [{ start: range.start, end: range.end }])
              if (history?.oldestCreatedAt != null) {
                record.oldestCreatedAt = record.oldestCreatedAt == null
                  ? history.oldestCreatedAt
                  : Math.min(record.oldestCreatedAt, history.oldestCreatedAt)
              }
              for (const state of record.relays.values()) {
                state.eose = true
                state.pending = []
              }
              record.tier = 'partial'
              record.lastErrors = []
            }
          }
          const lifecycleChanged = controller.signal.aborted || this.closePromise || !this.channels.has(pubkey) || !this.stopByChannel.has(pubkey) ||
            (this.watchRevisionByChannel.get(pubkey) || 0) !== watchRevision
          if (lifecycleChanged) {
            remaining.push(...this.unhandledRecoveryRanges(record, range))
            continue
          }
          if (this.recoveryRecordActive(record)) {
            remaining.push(...this.unhandledRecoveryRanges(record, range))
            continue
          }
          const recoveryStartedAt = this._now()
          this.debug('range-recovery-start', {
            channelRef: this.channelDebugRef(pubkey),
            rangeStart: range.start,
            rangeEnd: range.end,
            tier: record.tier || 'bulk'
          })
          const result = await this.finalizeRecoveryRange({ channelPubkey: pubkey, range, record })
          this.debug('recovery-range-complete', {
            channelRef: this.channelDebugRef(pubkey),
            rangeStart: range.start,
            rangeEnd: range.end,
            complete: result.complete === true,
            failureCount: result.failures.length,
            pendingRelayCount: [...record.relays.values()].filter(state => state.pending.length && !state.dead).length,
            elapsedMs: Math.max(0, Math.round(this._now() - recoveryStartedAt))
          })
          failures.push(...result.failures)
          if (result.complete) recoveredThrough = Math.max(recoveredThrough, range.end)
          else remaining.push(...(result.remaining || this.unhandledRecoveryRanges(record, range)))
        } catch (err) {
          const expectedPause = isExpectedRecoveryPause(err, controller)
          const record = this.recoveryRanges.get(this.recoveryRangeKey(pubkey, range))
          if (!expectedPause && record && isPermanentRecoveryError(err)) {
            for (const state of record.relays.values()) state.dead = true
          }
          if (!expectedPause && !(controller.liveInterrupted && err === controller.signal.reason)) this.onError?.(err)
          if (!expectedPause) failures.push(err)
          remaining.push(...this.unhandledRecoveryRanges(record, range))
        } finally { this.recoveryControllers.delete(controller) }
      }
      const fresh = this.readState()
      const concurrentRanges = (fresh.channels[pubkey]?.offlineRanges || [])
        .filter(range => !processedRanges.has(`${range.start}:${range.end}`))
      fresh.channels[pubkey] = {
        ...(fresh.channels[pubkey] || {}),
        recoveredThrough: Math.max(fresh.channels[pubkey]?.recoveredThrough || 0, recoveredThrough),
        offlineRanges: mergeRanges(concurrentRanges.concat(remaining))
      }
      this.pruneRecoveryRanges(pubkey, remaining)
      this.writeState(fresh)
      await this.flushStateWrites()
    }
    return failures
  }

  async clearChannel (pubkey) {
    await this.unwatch(pubkey)
    await this._privateMessage.clearChannelState?.(pubkey)
    this.dropRecoveryState(pubkey)
    return this.runQueueOperation(async () => {
      this.channelDebugRefs.delete(pubkey)
      this.channels.delete(pubkey)
      this.decryptionReadyChannels?.delete(pubkey)
      this.removeChannelState(pubkey)
      await this.flushStateWrites()
      await this.queue.removeBy('byChannel', pubkey)
      await this.pendingDecryption?.clearChannel(pubkey)
      await (this.seedStorage ? this.seedStorage.removeLocal({ channelPubkey: pubkey }) : this.seedQueue.removeBy('byChannel', pubkey))
      await this.touchStorageActivity({ force: true })
      this.ensureRelayListWatcher()
    })
  }

  async clearQueue () {
    return this.runQueueOperation(() => this.queue.clear())
  }

  async deferDecryption (failure) {
    this.assertOpen()
    const pubkey = failure.record.channelPubkey
    if (this.sendingPaused() || !this.channels.has(pubkey)) throw this.pausedError()
    try { return await this.pendingDecryption.save(failure) } catch (error) {
      this.recordInterruption([pubkey], failure.record.outer?.created_at)
      if (isRecoverableStorageFailure(error)) this.pauseInternally('storage').catch(err => this.onError?.(err))
      throw error
    }
  }

  setPendingDecryptionReady (ready) {
    if (typeof ready !== 'boolean') throw new ValidationError('INVALID_PENDING_DECRYPTION_READY')
    this.pendingDecryptionReady = ready
    this.decryptionScheduler.setReady(ready)
  }

  setPendingDecryptionPriority (pubkey) {
    if (pubkey !== null && !/^[0-9a-f]{64}$/.test(pubkey || '')) throw new ValidationError('INVALID_PENDING_DECRYPTION_PRIORITY')
    this.decryptionScheduler.priority(pubkey)
  }

  retryPendingDecryptions ({ force = false } = {}) {
    if (typeof force !== 'boolean') throw new ValidationError('INVALID_FORCE')
    if (this.closePromise || this.sendingPaused() || !this.initialized) return Promise.resolve()
    if (this.decryptionRetry && !this.decryptionRetry.controller.signal.aborted) {
      // Before a pass reads its snapshot, new requests belong to that pass.
      if (this.decryptionRetry.started) this.decryptionRetry.again = true
      this.decryptionRetry.force ||= force
      return this.decryptionRetry.work
    }
    const job = { controller: new AbortController(), again: false, force, started: false, work: null }
    const previous = this.decryptionRetry?.work
    this.decryptionRetry = job
    const { signal } = job.controller
    const run = async () => {
      do {
        await this.decryptionScheduler.waitReady(signal)
        signal.throwIfAborted()
        job.again = false
        job.started = true
        const force = job.force
        job.force = false
        const replay = async (channelPubkey, records, callbacks = {}) => {
          const channel = this.channels.get(channelPubkey)
          if (!channel || !this.desiredChannels.has(channelPubkey)) return
          const current = () => {
            signal.throwIfAborted()
            if (this.sendingPaused() || this.channels.get(channelPubkey) !== channel || !this.desiredChannels.has(channelPubkey)) throw new Error('PRIVATE_CHANNEL_CHANGED')
          }
          try {
            await this._privateChannel.replayDeferredDecryptions({
              records, signal, receiverSigner: this.userSigner, receiverPubkey: this.userPubkey,
              privateChannelSigner: channel.signer, privateChannelReaderSigner: channel.readerSigner,
              privateChannelReaderPubkey: channel.readerPubkey, mode: channel.mode,
              receivedChunkScope: `${this.prefix}:pending`, receivedChunkIndexedDB: this._indexedDB,
              _runRecord: async (record, process) => {
                let done = false
                while (!done) {
                  current()
                  done = await this.decryptionScheduler.run(channelPubkey, () => {
                    const attempt = async () => {
                      current()
                      if (!this.pendingDecryptionReady) return false
                      if (await this.pendingDecryption.current(record, { force })) await process()
                      return true
                    }
                    const locks = globalThis.navigator?.locks
                    return locks?.request ? locks.request(`${this.prefix}:pending-decryption:retry`, { signal }, attempt) : attempt()
                  }, signal)
                }
              },
              onEvent: (event, outer, meta) => {
                current()
                const type = eventType(event)
                const message = { event, outer, meta, payload: parseEventContent(event) }
                return this.receive(channelPubkey, () => this.dispatchInboundRumor(type, channelPubkey, message, { source: 'deferred' }), { event, outer }, { trackActivity: false, inboundType: type })
              },
              onNymEvent: (event, outer, meta) => {
                current()
                return this.receive(channelPubkey, () => this.dispatchInboundRumor('nym', channelPubkey, { event, outer, meta, payload: parseEventContent(event) }, { source: 'deferred' }), { event, outer }, { trackActivity: false, inboundType: 'nym' })
              },
              onSeedEvent: seed => { current(); return this.receive(channelPubkey, () => this.enqueueSeed(channelPubkey, seed), seed, { trackActivity: false, inboundType: 'seed' }) },
              onRecovered: async record => {
                current()
                await callbacks.onRecovered?.(record)
                return this.pendingDecryption.recovered(record)
              },
              onFailure: async (record, error) => {
                current()
                if (await callbacks.onFailure?.(record, error) === false) return
                return this.pendingDecryption.failed(record, error)
              }
            })
          } catch (error) {
            if (this.channels.get(channelPubkey) === channel && this.desiredChannels.has(channelPubkey)) throw error
          } finally { this.decryptionScheduler.finish(channelPubkey) }
        }

        const records = await this.pendingDecryption.records({ force })
        const probes = new Map()
        for (const record of records) {
          const channelPubkey = record.channelPubkey
          if (!this.channels.has(channelPubkey) || !this.desiredChannels.has(channelPubkey)) continue
          const missingGroup = pendingMissingContentKeyGroup(record)
          if (missingGroup && !probes.has(missingGroup)) probes.set(missingGroup, record)
        }

        const unavailableGroups = new Set()
        const probed = new Set()
        let probeError
        for (const [groupKey, candidate] of probes) {
          signal.throwIfAborted()
          const current = await this.pendingDecryption.current(candidate, { force })
          if (!current || pendingMissingContentKeyGroup(current) !== groupKey) continue
          probed.add(current.id)
          let missing = false
          await replay(current.channelPubkey, [current], {
            onFailure: async (_record, error) => {
              const failedGroup = pendingMissingContentKeyGroup({
                code: error.code,
                receiverPubkey: error.receiverPubkey,
                ownContentPubkey: error.ownContentPubkey,
                hasOwnContentKey: error.hasOwnContentKey
              })
              if (failedGroup === groupKey) missing = true
              if (isDeferredDecryptionError(error)) {
                await this.pendingDecryption.failed(current, error)
                return false
              }
              probeError ||= error
              return false
            }
          })
          if (missing) unavailableGroups.add(groupKey)
        }

        const remaining = []
        for (const record of records) {
          if (!this.channels.has(record.channelPubkey) || !this.desiredChannels.has(record.channelPubkey)) continue
          if (probed.has(record.id)) continue
          const groupKey = pendingContentKeyGroup(record)
          if (groupKey && unavailableGroups.has(groupKey)) continue
          remaining.push(record)
        }
        const groups = new Map()
        for (const record of remaining) {
          if (!groups.has(record.channelPubkey)) groups.set(record.channelPubkey, [])
          groups.get(record.channelPubkey).push(record)
        }
        const results = await Promise.allSettled([...groups].map(([channelPubkey, channelRecords]) =>
          replay(channelPubkey, channelRecords)))
        const failed = results.find(result => result.status === 'rejected')
        if (failed) throw failed.reason
        if (probeError) throw probeError
        job.started = false
      } while (job.again)
    }
    job.work = Promise.resolve(previous).catch(() => {}).then(run).catch(error => {
      if (!signal.aborted) throw error
    }).finally(() => {
      if (this.decryptionRetry === job) this.decryptionRetry = null
    })
    return job.work
  }

  async cleanupStaleChannels ({ storageSnapshot } = {}) {
    if (!this.prefix) return
    storageSnapshot ||= await this.readStoragePolicySnapshot()
    if (!storageSnapshot) return
    const activeChannelPubkeys = new Set(storageSnapshot.activeChannelPubkeys || [])
    return this.runQueueOperation(async () => {
      await this.flushStateWrites()
      const state = { channels: await this.stateStore.load() }
      const cutoff = nowSeconds() - this.staleChannelSecondsForCleanup()
      const stalePubkeys = []
      for (const [pubkey, channel] of Object.entries(state.channels)) {
        if (activeChannelPubkeys.has(pubkey)) continue
        if ((channel.lastWatchedAt || 0) >= cutoff) continue
        delete state.channels[pubkey]
        stalePubkeys.push(pubkey)
        await this.queue?.removeBy('byChannel', pubkey)
        await (this.seedStorage ? this.seedStorage.removeLocal({ channelPubkey: pubkey }) : this.seedQueue?.removeBy('byChannel', pubkey))
      }
      for (const pubkey of stalePubkeys) this.dropRecoveryState(pubkey)
      this.discardSeederPresence(stalePubkeys)
      this.state = state
      if (stalePubkeys.length) await this.removeChannelStates(stalePubkeys)
    })
  }

  async pruneStoredSeeds (channelPubkey) {
    if (this.seedStorage) { await this.seedStorage.prune({ now: nowSeconds() }); return }
    if (!this.seedQueue) return
    const keyRange = globalThis.IDBKeyRange
    if (!channelPubkey) {
      const pubkeys = new Set([...Object.keys(this.state.channels), ...this.channels.keys()])
      for (const pubkey of pubkeys) await this.pruneStoredSeeds(pubkey)
      await this.seedQueue.removeWhere(item => !pubkeys.has(item.channelPubkey))
      return
    }
    const recoverySeconds = this.offlineRecoverySecondsFor(channelPubkey)
    if (!recoverySeconds) {
      await this.seedQueue.removeBy('byChannel', channelPubkey)
      return
    }
    const cutoff = nowSeconds() - recoverySeconds
    if (cutoff <= 0) return
    if (keyRange?.bound) {
      await this.seedQueue.removeBy('byChannelTime', keyRange.bound([channelPubkey, 0], [channelPubkey, cutoff], false, true))
      return
    }
    await this.seedQueue.removeWhere(item => {
      if (item.channelPubkey !== channelPubkey) return false
      return (seedRecordTime(item) || item.receivedAt || 0) < cutoff
    })
  }

  close () {
    this.decryptionRetry?.controller.abort(new Error('PRIVATE_MESSENGER_CLOSED'))
    this.decryptionScheduler.close()
    this.stopDecryptionForeground?.()
    if (this.closePromise) return this.closePromise
    this.discardSeederPresence()
    const initSettledPromise = this.initSettledPromise
    this.sendRoutingLifetime.abort()
    this.publicationRelayHealth.clear()
    this.pendingStorageWrites.clear()
    for (const task of this.pauseRecoveries.values()) task.stop()
    for (const task of this.watchRecoveries.values()) task.stop()
    let unwatchPromise
    try {
      unwatchPromise = Promise.resolve(this.unwatch())
    } catch (err) {
      unwatchPromise = Promise.reject(err)
    }
    for (const pubkey of [...this.presenceTimers.keys()]) this.stopPresencePublisher(pubkey)
    this.stopRelayListWatcher?.()
    this.stopRelayListWatcher = null
    this.relayListWatcherPubkey = ''
    this.stopOffline?.()
    this.stopOnline?.()
    this.stopOffline = null
    this.stopOnline = null
    this.stopStorageMaintenance()
    this.stopStoragePolicyBroadcast()
    clearInterval(this.capacityTimer)
    this.capacityTimer = null
    this.wakeDeliveries()

    this.closePromise = (async () => {
      let unwatchError
      try { await unwatchPromise } catch (err) { unwatchError = err }
      await initSettledPromise
      await this.updateTail.catch(() => {})
      await Promise.all([...this.extensions].map(extension => extension.close?.()))
      await this.stampActiveChannelActivity()
      await this.queueOperationTail
      await Promise.allSettled([...this.recoveries.values()])
      await Promise.allSettled([...this.deliveryReads])
      await Promise.all([...this.deliveries].map(delivery => delivery.nack()))
      await this.stateWriteTail
      await Promise.allSettled([this.decryptionRetry?.work])
      try { await this.storageTouchPromise } catch {}
      await this.storageMaintenancePromise
      try { await this.storagePolicyRefreshTail } catch {}
      await Promise.all([
        this.queue?.close?.(),
        this.pendingDecryption?.close(),
        this.seedQueue?.close?.(),
        this.stateStore?.close?.()
      ])
      if (this.storageActive) {
        await releasePrivateMessengerStorage({
          userPubkey: this.userPubkey,
          leaseId: this.storageLeaseId,
          indexedDB: this._indexedDB
        })
      }
      this.storageActive = false
      if (this.identityStorageRetentionSeconds === 0) {
        await PrivateMessenger.maintainStorage({
          indexedDB: this._indexedDB,
          temporaryStorageArea: this.temporaryStorageArea
        })
      }
      this.recoveryRanges.clear()
      this.recoveryPriority.clear()
      if (unwatchError) throw unwatchError
    })()
    this.notifyStatus()
    return this.closePromise
  }
}

function eventType (event) {
  if (event.kind === privateMessage.ASK_KIND) return 'ask'
  if (event.kind === privateMessage.REPLY_KIND) return 'reply'
  if (event.kind === privateMessage.TELL_KIND) return event.tags?.some(t => t[0] === 'r') ? 'tell' : 'yell'
  return 'message'
}

function parseEventContent (event) {
  return privateMessage.parseRumorContent(event)
}

function messageCode (message) {
  return isPlainObject(message.payload) && Object.prototype.hasOwnProperty.call(message.payload, 'code')
    ? message.payload.code
    : null
}

function automaticCoalescingMetadata (type, channelPubkey, message, info) {
  const identity = automaticEventIdentity(message.event)
  if (!identity || !channelPubkey || !type || !info.provenance) return null
  const eventIdPriority = PROVENANCE_PRIORITY[info.provenance] ?? 0
  return {
    coalescingKey: JSON.stringify([
      channelPubkey,
      type,
      'nostr-identity',
      identity.kind,
      identity.digest
    ]),
    coalescingKeep: 'latest',
    coalescingOrder: identity.kind === 'address'
      ? {
          policy: 'event-address',
          eventIdPriority,
          inner: Number.isSafeInteger(message.event?.created_at) ? message.event.created_at : 0,
          eventId: message.event.id
        }
      : {
          policy: 'event-id',
          eventIdPriority
        }
  }
}

function automaticEventIdentity (event) {
  if (!event || typeof event.id !== 'string' || !event.id) return null
  if (!isEphemeralEvent(event)) {
    const firstD = event.tags?.find(tag => Array.isArray(tag) && tag[0] === 'd')
    let coordinate = null
    if (typeof firstD?.[1] === 'string') {
      coordinate = firstD[1]
    } else {
      const classes = classifyEvent(event)
      if (classes.includes('replaceable') || classes.includes('addressable')) coordinate = ''
    }
    if (coordinate !== null && Number.isSafeInteger(event.kind) && event.kind >= 0 && typeof event.pubkey === 'string') {
      return {
        kind: 'address',
        digest: coalescingDigest(['nostr-address:v1', event.kind, event.pubkey, coordinate])
      }
    }
  }
  return {
    kind: 'event-id',
    digest: coalescingDigest(['nostr-event-id:v1', event.id])
  }
}

function coalescingOrder (message, {
  policy = 'semantic',
  sequence = null,
  eventCreatedAtMs = 0
} = {}) {
  const order = {
    policy,
    eventTimeMs: eventCreatedAtMs,
    outer: Number.isSafeInteger(message?.outer?.created_at) ? message.outer.created_at : 0,
    inner: Number.isSafeInteger(message?.event?.created_at) ? message.event.created_at : 0,
    eventId: message?.event?.id || ''
  }
  if (sequence != null) order.sequence = sequence
  return order
}

function compareCoalescingOrder (left, right) {
  if (left?.policy === 'event-id' || right?.policy === 'event-id') {
    return compareEventIdCoalescingOrder(left, right)
  }
  if (left?.policy === 'event-address' || right?.policy === 'event-address') {
    return compareAddressCoalescingOrder(left, right)
  }
  return compareLegacyCoalescingOrder(left, right)
}

function compareEventIdCoalescingOrder (left, right) {
  return (left?.eventIdPriority || 0) - (right?.eventIdPriority || 0)
}

function compareAddressCoalescingOrder (left, right) {
  const leftId = left?.eventId || ''
  const rightId = right?.eventId || ''
  if (leftId === rightId) {
    return (left?.eventIdPriority || 0) - (right?.eventIdPriority || 0)
  }
  const trust = ((left?.eventIdPriority || 0) > 0 ? 1 : 0) - ((right?.eventIdPriority || 0) > 0 ? 1 : 0)
  if (trust) return trust
  const leftTime = Number.isSafeInteger(left?.inner) ? left.inner : 0
  const rightTime = Number.isSafeInteger(right?.inner) ? right.inner : 0
  if (leftTime !== rightTime) return leftTime < rightTime ? -1 : 1
  return leftId < rightId ? 1 : -1
}

function compareLegacyCoalescingOrder (left, right) {
  if (Number.isSafeInteger(left?.sequence) && Number.isSafeInteger(right?.sequence) &&
      left.sequence !== right.sequence) {
    return left.sequence < right.sequence ? -1 : 1
  }
  const leftTime = Number.isSafeInteger(left?.eventTimeMs)
    ? left.eventTimeMs
    : (Number.isSafeInteger(left?.inner) ? left.inner * 1000 : 0)
  const rightTime = Number.isSafeInteger(right?.eventTimeMs)
    ? right.eventTimeMs
    : (Number.isSafeInteger(right?.inner) ? right.inner * 1000 : 0)
  if (leftTime !== rightTime) return leftTime < rightTime ? -1 : 1
  if ((left?.outer || 0) !== (right?.outer || 0)) return (left?.outer || 0) - (right?.outer || 0)
  const leftId = left?.eventId || ''
  const rightId = right?.eventId || ''
  if (leftId === rightId) return 0
  return leftId < rightId ? -1 : 1
}

function compareCoalescingItems (left, right) {
  const leftPriority = left?.deliveryPriority ?? DELIVERY_PRIORITY.normal
  const rightPriority = right?.deliveryPriority ?? DELIVERY_PRIORITY.normal
  if (leftPriority !== rightPriority) return leftPriority - rightPriority
  return compareCoalescingOrder(left?.coalescingOrder, right?.coalescingOrder)
}

function idempotencyDigest (idempotencyKey) {
  return coalescingDigest(['idempotency', idempotencyKey])
}

function missingMessagesAskCoalescingHint (message) {
  if (messageCode(message) !== MISSING_MESSAGES_ASK_CODE) return null
  const payload = message?.payload?.payload
  const since = payload?.since
  const until = payload?.until
  if (!Number.isSafeInteger(since) || !Number.isSafeInteger(until) || until < since) return null
  const priority = payload.priority == null ? 'normal' : payload.priority
  if (!['normal', 'lower', 'lowest'].includes(priority)) return null
  return {
    key: coalescingDigest(['missing-messages-ask', since, until, priority]),
    keep: 'latest'
  }
}

function coalescingDigest (value) {
  return bytesToHex(sha256(encoder.encode(JSON.stringify(value))))
}

function coalescingError (cause) {
  return Object.assign(new Error('INVALID_INBOUND_COALESCING_KEY'), {
    code: 'INVALID_INBOUND_COALESCING_KEY',
    cause
  })
}

function inboundPriorityError (cause) {
  return Object.assign(new Error('INVALID_INBOUND_PRIORITY'), {
    code: 'INVALID_INBOUND_PRIORITY',
    cause
  })
}

function protocolDeliveryPriority (message) {
  const code = message?.payload?.code
  if (code === SEEDER_PRESENCE_CODE) return DELIVERY_PRIORITY.lowest
  if (code !== MISSING_MESSAGES_ASK_CODE && code !== MISSING_MESSAGES_REPLY_CODE) {
    return DELIVERY_PRIORITY.normal
  }
  const priority = message?.payload?.payload?.priority
  return priority === 'lower' || priority === 'lowest'
    ? DELIVERY_PRIORITY[priority]
    : DELIVERY_PRIORITY.normal
}

function safeDiagnosticToken (value) {
  return typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9:._-]{0,159}$/.test(value)
    ? value
    : undefined
}

function safeDiagnosticRelay (value) {
  if (typeof value !== 'string') return undefined
  try {
    const url = new URL(value)
    return ['ws:', 'wss:'].includes(url.protocol) ? `${url.protocol}//${url.host}` : undefined
  } catch {
    return undefined
  }
}

function subscriptionErrorDiagnostic (error) {
  if (!error || typeof error !== 'object') return {}
  const buffer = error.buffer && typeof error.buffer === 'object' ? error.buffer : null
  return {
    errorCode: safeDiagnosticToken(error.code),
    operation: safeDiagnosticToken(error.operation),
    phase: safeDiagnosticToken(error.phase),
    recoverySince: Number.isSafeInteger(error.recoverySince) && error.recoverySince >= 0 ? error.recoverySince : undefined,
    bufferStage: safeDiagnosticToken(buffer?.stage),
    queuedEvents: Number.isSafeInteger(buffer?.queuedEvents) ? buffer.queuedEvents : undefined,
    queuedBytes: Number.isSafeInteger(buffer?.queuedBytes) ? buffer.queuedBytes : undefined,
    oldestQueuedMs: Number.isFinite(buffer?.oldestQueuedMs) ? buffer.oldestQueuedMs : undefined,
    maxBytes: Number.isSafeInteger(buffer?.limits?.bytes) ? buffer.limits.bytes : undefined
  }
}

function debugMessageInfo (type, channelPubkey, message) {
  return {
    type,
    code: messageCode(message) || '',
    channelPubkey,
    senderPubkey: message.event?.pubkey || '',
    eventId: message.event?.id || '',
    outerId: message.outer?.id || '',
    outerCreatedAt: message.outer?.created_at || message.event?.created_at || 0
  }
}

function messageTime (message) {
  return message.outer?.created_at || message.event?.created_at || nowSeconds()
}

function inboundSenderPubkey (message) {
  return message?.senderPubkey ||
    message?.event?.pubkey ||
    message?.meta?.senderPubkey ||
    message?.router?.tags?.find(tag => tag[0] === 'f')?.[1] ||
    ''
}

function inboundMessageBytes (message) {
  const value = message?.event
    ? message.event
    : message?.recordType ? message : message?.router || message
  try {
    return encoder.encode(JSON.stringify(value)).byteLength
  } catch {
    return 0
  }
}

function inboundPeerAdmissionError (cause) {
  return Object.assign(new Error(cause?.message || 'INVALID_INBOUND_PEER_ADMISSION', { cause }), {
    code: 'INVALID_INBOUND_PEER_ADMISSION'
  })
}

function oldestCreatedAt (events) {
  let oldest = null
  for (const event of events || []) {
    if (!Number.isFinite(event?.created_at)) continue
    oldest = oldest == null ? event.created_at : Math.min(oldest, event.created_at)
  }
  return oldest
}

function relayMapReceivers (relayToReceivers) {
  if (!relayToReceivers) return []
  const values = relayToReceivers instanceof Map ? [...relayToReceivers.values()] : Object.values(relayToReceivers)
  return uniq(values.flat())
}

function relayMapRelays (relayToReceivers) {
  if (!relayToReceivers) return []
  const entries = relayToReceivers instanceof Map ? relayToReceivers.entries() : Object.entries(relayToReceivers)
  return uniq([...entries].map(([relay]) => relay))
}

function isPrivateChannelRouter (event) {
  return event?.kind === privateChannel.ROUTER_KIND &&
    typeof event.content === 'string' &&
    event.tags?.some(tag => tag[0] === 'c')
}

function nymCarrierRecordTime (record) {
  return record?.carriers?.reduce((max, carrier) => Math.max(max, carrier.created_at || 0), 0) || 0
}

function nymCarrierSeedKey (record) {
  const carriers = record?.carriers || []
  if (!carriers.length) return ''
  const ids = carriers.map(carrier => carrier.id || '').join(',')
  return `${record.channelPubkey || ''}:${carriers[0]?.pubkey || ''}:${ids}`
}

function withoutQueueMetadata (item) {
  if (!item) return null
  const value = { ...item }
  delete value.coalescingKey
  delete value.coalescingKeep
  delete value.coalescingOrder
  delete value.deliveryPriority
  delete value[SEED_KEY]
  delete value[SEED_TIME]
  return value
}

function seedRecordTime (record) {
  if (record?.recordType === NYM_CARRIER_SEED_RECORD_TYPE || record?.carriers?.length) return nymCarrierRecordTime(record)
  if (record?.recordType === ROUTER_SEED_RECORD_TYPE) return record.lastSeenAt || record.router?.created_at || 0
  return record?.router?.created_at || 0
}

function splitJsonl (jsonl) {
  return String(jsonl || '').split('\n').filter(Boolean)
}

export async function createPrivateMessenger (options) {
  return new PrivateMessenger(options).init(options)
}
