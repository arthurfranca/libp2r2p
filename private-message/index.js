import { normalizeRelayUrl } from '../url/index.js'
import { isValidEvent } from '../event/index.js'
import { ValidationError } from '../error/index.js'
import { generateKeypair, keypairFromSeckey } from '../key/index.js'
import * as privateChannel from '../private-channel/index.js'
import { normalizeRumor, deliveryInfo } from '../private-channel/helpers/rumor.js'
import { normalizePreparedPublications } from '../private-channel/helpers/prepared.js'
import { isRetryableReadFailure } from '../relay/helpers/read-retry.js'
import { appendIdempotencyTag } from './helpers/idempotency.js'
import { messageTimestamp, setMillisecondsTag } from './helpers/timestamp.js'

export const ASK_KIND = 7329
export const REPLY_KIND = 7330
export const TELL_KIND = 7331

const RESUBSCRIBE_GRACE_MS = 500
const PRIVATE_MESSAGE_KINDS = [ASK_KIND, REPLY_KIND, TELL_KIND]
const HEX_PUBKEY = /^[0-9a-f]{64}$/i

function nowSeconds () {
  return Math.floor(Date.now() / 1000)
}

function uniq (values) {
  return [...new Set((values || []).filter(Boolean))]
}

// The launcher's shared relay pool closes anonymous members with 1013 when its
// per-relay buckets are all busy. That is a transient pool condition, not a
// permanent relay rejection, so the shared subscription must keep the normal
// relay backoff instead of stopping until something else re-opens it.
function isRelayPoolCapacity (error) {
  for (let current = error, depth = 0; current && depth < 3; current = current.cause, depth++) {
    if (current.closeCode === 1013 || current.code === 'RELAY_POOL_CAPACITY') return true
    if (/relay pool capacity/i.test(current.message || '')) return true
  }
  return false
}

function normalizeDeletionPubkey (deletionPubkey) {
  if (deletionPubkey === undefined) return undefined
  if (typeof deletionPubkey !== 'string' || !HEX_PUBKEY.test(deletionPubkey)) {
    throw new ValidationError('INVALID_DELETION_PUBKEY')
  }
  return deletionPubkey.toLowerCase()
}

function resolveDeletionCapability ({ deletionPubkey, deletionSeckey, autoDeletionCapability = true, preparedPublications = [] }) {
  if (deletionSeckey !== undefined) throw new ValidationError('DELETION_SECKEY_NOT_ACCEPTED')
  if (typeof autoDeletionCapability !== 'boolean') throw new ValidationError('AUTO_DELETION_CAPABILITY_BOOLEAN_REQUIRED')

  const normalizedDeletionPubkey = normalizeDeletionPubkey(deletionPubkey)
  if (preparedPublications.length) {
    const capability = preparedPublications[0].deletionCapability
    if (!capability) throw new ValidationError('INVALID_PREPARED_PUBLICATION')
    for (const publication of preparedPublications) {
      const current = publication.deletionCapability
      if (!current || (current.deletionPubkey !== capability.deletionPubkey) ||
          (current.deletionSeckey !== capability.deletionSeckey) ||
          (current.deletionPubkey !== undefined && normalizeDeletionPubkey(current.deletionPubkey) !== current.deletionPubkey) ||
          (normalizedDeletionPubkey && normalizedDeletionPubkey !== capability.deletionPubkey) ||
          (capability.deletionSeckey !== undefined && keypairFromSeckey(capability.deletionSeckey).pubkey !== capability.deletionPubkey) ||
          publication.events?.some(event => event.tags.find(tag => tag[0] === 's')?.[1] !== capability.deletionPubkey)) {
        throw new ValidationError('INVALID_PREPARED_PUBLICATION')
      }
    }
    return { ...capability }
  }
  if (normalizedDeletionPubkey) return { deletionPubkey: normalizedDeletionPubkey }
  if (!autoDeletionCapability) return {}

  const { pubkey, seckey } = generateKeypair()
  return { deletionPubkey: pubkey, deletionSeckey: seckey }
}

function preparedSeedHandler (onPreparedSeed, deletion) {
  if (!onPreparedSeed) return undefined
  return (seed, options) => {
    seed.publication.deletionCapability = deletion
    return onPreparedSeed(seed, options)
  }
}

function withDelivery (result, reports, deletionSeckey) {
  const delivery = { reports }
  if (deletionSeckey !== undefined) delivery.deletionSeckey = deletionSeckey
  return {
    ...result,
    delivery
  }
}

function areSetsEqual (a, b) {
  if (a.size !== b.size) return false
  for (const value of a) if (!b.has(value)) return false
  return true
}

function normalizePayloadContent (payload) {
  if (payload == null || payload === '') return ''
  if (typeof payload === 'string') return payload
  return JSON.stringify(payload)
}

function normalizeMessage (message = {}) {
  if (typeof message === 'string') return { content: normalizePayloadContent(message), code: '', error: '' }
  const hasPayload = Object.prototype.hasOwnProperty.call(message, 'payload')
  const payload = hasPayload ? message.payload : message.content
  return {
    content: normalizePayloadContent(payload),
    code: message.code == null ? '' : String(message.code),
    error: message.error == null ? '' : String(message.error)
  }
}

function addHeaderTag (tags, { code, error }) {
  const out = cloneTags(tags)
  if (!code && !error) return out
  const header = ['h', code || '']
  if (error) header.push(error)
  return out.concat([header])
}

function makeMessageRumor ({ kind, tags, message, idempotencyKey }) {
  const normalized = normalizeMessage(message)
  return {
    kind,
    tags: addHeaderTag(appendIdempotencyTag(tags, idempotencyKey), normalized),
    content: normalized.content
  }
}

function parsePayloadContent (content) {
  if (content === '') return null
  try { return JSON.parse(content) } catch { return content }
}

function parseMessageContent (event) {
  const payload = parsePayloadContent(event.content)
  const header = event.tags?.find(tag => tag[0] === 'h') || []
  const message = {}
  if (payload !== null) message.payload = payload
  if (header[1]) message.code = header[1]
  if (header[2]) message.error = header[2]
  return message
}

export function parseRumorContent (event) {
  if (PRIVATE_MESSAGE_KINDS.includes(event.kind)) return parseMessageContent(event)
  return parsePayloadContent(event.content)
}

function cloneTags (tags) {
  if (!Array.isArray(tags)) return tags
  return tags.map(tag => Array.isArray(tag) ? [...tag] : tag)
}

async function makeOutgoingRumor ({ senderSigner, rumor, timestamped = false, createdAtMs }) {
  if (!senderSigner?.getPublicKey) throw new ValidationError('SENDER_SIGNER_REQUIRED')
  const senderPubkey = await senderSigner.getPublicKey()
  if (rumor.pubkey !== undefined && rumor.pubkey !== senderPubkey && rumor.created_at === undefined) {
    throw new ValidationError('FORWARDED_RUMOR_TIMESTAMP_REQUIRED')
  }
  const timestamp = messageTimestamp({ createdAt: rumor.created_at, createdAtMs })
  const tags = timestamped
    ? setMillisecondsTag(rumor.tags, timestamp.milliseconds)
    : cloneTags(rumor.tags)
  const event = normalizeRumor({ ...rumor, tags, created_at: timestamp.createdAt }, senderPubkey)
  const { id: _, pubkey, ...template } = event
  const wireEvent = pubkey === senderPubkey ? template : { ...template, pubkey }
  return { event, wireEvent }
}

function preparedInnerEventsMatch (publications, event) {
  return publications.length > 0 && publications.every(publication => (
    publication?.innerEventId && publication.innerEventId === event?.id
  ))
}

async function makeYellRumor ({ senderSigner, rumor, createdAtMs, prepared }) {
  const timestamped = await makeOutgoingRumor({ senderSigner, rumor, timestamped: true, createdAtMs })
  if (!prepared.length || preparedInnerEventsMatch(prepared, timestamped.event)) return timestamped

  const legacy = await makeOutgoingRumor({ senderSigner, rumor })
  if (preparedInnerEventsMatch(prepared, legacy.event)) return legacy
  if (createdAtMs == null) throw new ValidationError('CREATED_AT_MS_REQUIRED')
  throw new ValidationError('INVALID_PREPARED_PUBLICATION')
}

function assertValidSignedEvent (event) {
  if (!isValidEvent(event)) {
    throw new ValidationError('INVALID_SIGNED_EVENT')
  }
  return event
}

function readTag (event, name) {
  return event.tags?.find(tag => tag[0] === name)?.[1] || ''
}

async function ownPrivateChannelPubkey (signer) {
  if (!signer?.getPublicKey) throw new ValidationError('PRIVATE_CHANNEL_SIGNER_REQUIRED')
  return signer.getPublicKey()
}

// A session owns its callbacks and relay reads. Other consumers, including
// the other side of the same shared channel, cannot overwrite or stop them.
export function createPrivateMessageSession ({ _setTimeout = setTimeout, _clearTimeout = clearTimeout, _now = Date.now, _random = Math.random } = {}) {
  const watchesByChannel = new Map()
  const subsByRelay = new Map()
  const relayRecoveries = new Map()
  let nextWatchRevision = 1
  let requestSequence = 0
  const watchRequests = new Map()
  let identity
  let rebuildScheduled = false
  let rebuildOptions
  let rebuildWaiters = []
  const receivedChunkScope = globalThis.crypto.randomUUID()
  let subscribe = privateChannel.subscribe
  function assertWatching (channelPubkey) {
    if (!watchesByChannel.has(channelPubkey)) throw new Error('PRIVATE_MESSAGE_NOT_WATCHING')
  }

  function watchCallbacks (channelPubkey) {
    return watchesByChannel.get(channelPubkey)?.callbacks || {}
  }

  async function dispatchWatchedEvent (event, outer, meta) {
    const callbacks = watchCallbacks(meta.channelPubkey)
    const payload = parseRumorContent(event)
    const info = deliveryInfo(event, meta.senderPubkey ?? meta.router?.tags?.find(tag => tag[0] === 'f')?.[1])
    const message = { event, outer, meta, payload, ...info }
    if (info.provenance === 'hearsay' || (info.senderPubkey && info.senderPubkey !== event.pubkey)) {
      await callbacks.onMessage?.(message)
      return
    }

    if (event.kind === ASK_KIND) {
      await callbacks.onAsk?.({ ...message, question: event })
    } else if (event.kind === REPLY_KIND) {
      const questionId = readTag(event, 'q')
      await callbacks.onReply?.({ ...message, questionId, reply: event })
    } else if (event.kind === TELL_KIND) {
      const receiverTag = readTag(event, 'r')
      if (receiverTag) await callbacks.onTell?.({ ...message, tell: event })
      else await callbacks.onYell?.({ ...message, yell: event })
    }

    await callbacks.onMessage?.(message)
  }

  async function dispatchWatchedNymEvent (event, outer, meta) {
    const callbacks = watchCallbacks(meta.channelPubkey)
    await callbacks.onNym?.({
      event,
      outer,
      meta,
      payload: parseRumorContent(event),
      ...deliveryInfo(event, meta.senderPubkey ?? meta.carrier?.pubkey ?? event.pubkey),
      nym: event
    })
  }

  function dispatchSeedEvent (seed) {
    return watchCallbacks(seed.channelPubkey).onSeed?.(seed)
  }

  function dispatchContentKeyUsage (usage) {
    watchCallbacks(usage.channelPubkey).onContentKeyUsage?.(usage)
  }

  function handleChunk (chunk) {
    watchCallbacks(chunk.channelPubkey).onChunk?.(chunk)
  }

  function desiredRelayState () {
    const relayToChannels = new Map()
    for (const [channelPubkey, watch] of watchesByChannel) {
      for (const relay of watch.relays) {
        if (!relayToChannels.has(relay)) relayToChannels.set(relay, new Set())
        relayToChannels.get(relay).add(channelPubkey)
      }
    }
    return relayToChannels
  }

  function signersForChannels (channels) {
    const out = {}
    for (const channel of channels) {
      const signer = watchesByChannel.get(channel)?.privateChannelSigner
      if (signer) out[channel] = signer
    }
    return out
  }

  function readerSignersForChannels (channels) {
    const out = {}
    for (const channel of channels) {
      const signer = watchesByChannel.get(channel)?.privateChannelReaderSigner
      if (signer) out[channel] = signer
    }
    return out
  }

  function readerPubkeysForChannels (channels) {
    const out = {}
    for (const channel of channels) {
      const pubkey = watchesByChannel.get(channel)?.privateChannelReaderPubkey
      if (pubkey) out[channel] = pubkey
    }
    return out
  }

  function modesForChannels (channels) {
    const out = {}
    for (const channel of channels) out[channel] = watchesByChannel.get(channel)?.mode || 'leecher'
    return out
  }

  function maxWatchNumber (channels, field) {
    const values = channels
      .map(channel => watchesByChannel.get(channel)?.[field])
      .filter(value => Number.isFinite(value))
    return values.length ? Math.max(...values) : undefined
  }

  function watchNumbersForChannels (channels, field) {
    const out = {}
    for (const channel of channels) {
      const value = watchesByChannel.get(channel)?.[field]
      if (Number.isFinite(value)) out[channel] = value
    }
    return out
  }

  function watchRevisionsForChannels (channels) {
    return Object.fromEntries(channels.map(channel => [channel, watchesByChannel.get(channel)?.revision || 0]))
  }

  function doesSubscriptionMatch (current, channels) {
    if (!current || !areSetsEqual(current.channels, channels)) return false
    for (const channel of channels) {
      if (current.revisions?.[channel] !== watchesByChannel.get(channel)?.revision) return false
    }
    return true
  }

  function firstWatchValue (channels, field) {
    for (const channel of channels) {
      const value = watchesByChannel.get(channel)?.[field]
      if (value !== undefined) return value
    }
    return undefined
  }

  function closeSubscription (sub, gracefulClose) {
    if (gracefulClose) {
      setTimeout(() => Promise.resolve().then(() => sub.close()).catch(() => {}), RESUBSCRIBE_GRACE_MS)
      return null
    }
    try {
      return Promise.resolve(sub.close())
    } catch (err) {
      return Promise.reject(err)
    }
  }

  function reportSubscriptionError (channels, error) {
    try { watchCallbacks([...channels][0]).onError?.(error) } catch {}
  }

  function cancelRelayRecovery (relay) {
    const recovery = relayRecoveries.get(relay)
    if (recovery?.timer != null) _clearTimeout(recovery.timer)
    relayRecoveries.delete(relay)
  }

  async function notifyInterruption (relay, recovery) {
    const channels = desiredRelayState().get(relay) || []
    // Each consumer must persist its gap before this shared subscription restarts.
    // Keep acknowledgments on partial failure; new/replaced watches participate too.
    const outcomes = await Promise.allSettled([...channels].map(async channel => {
      const watch = watchesByChannel.get(channel)
      if (recovery.notified.get(channel) === watch) return
      await watch.callbacks.onSubscriptionState?.({ state: 'interrupted', relay, error: recovery.error, since: recovery.since })
      recovery.notified.set(channel, watch)
    }))
    const failed = outcomes.find(result => result.status === 'rejected')
    if (failed) throw failed.reason
    if (relayRecoveries.get(relay) === recovery && [...(desiredRelayState().get(relay) || [])].some(channel => recovery.notified.get(channel) !== watchesByChannel.get(channel))) {
      await notifyInterruption(relay, recovery)
    }
  }

  function scheduleRelayRecovery (relay, recovery) {
    if (relayRecoveries.get(relay) !== recovery || recovery.timer || !desiredRelayState().has(relay)) return
    const delay = Math.min(30000, recovery.delay * (0.8 + _random() * 0.4))
    recovery.delay = Math.min(30000, recovery.delay * 2)
    recovery.timer = _setTimeout(async () => {
      recovery.timer = null
      try {
        await notifyInterruption(relay, recovery)
        if (relayRecoveries.get(relay) !== recovery || !desiredRelayState().has(relay)) return
        await rebuildSubscriptions({ retryRelay: relay })
      } catch (error) {
        reportSubscriptionError(desiredRelayState().get(relay) || [], error)
        scheduleRelayRecovery(relay, recovery)
      }
    }, delay)
    recovery.timer?.unref?.()
  }

  function subscriptionEnded (relay, entry, result) {
    if (subsByRelay.get(relay) !== entry) return
    subsByRelay.delete(relay)
    if (result.status === 'closed' || !desiredRelayState().has(relay)) return
    const error = result.error || Object.assign(new Error('PRIVATE_CHANNEL_SUBSCRIPTION_ENDED'), { code: 'PRIVATE_CHANNEL_SUBSCRIPTION_ENDED', relay })
    const previous = relayRecoveries.get(relay)
    const recovery = {
      error,
      since: Math.min(entry.since, error.recoverySince ?? entry.since, previous?.since ?? Infinity),
      delay: entry.readyAt !== undefined && _now() - entry.readyAt >= 60000 ? 1000 : (previous?.delay || entry.retryDelay || 1000),
      notified: new Map(), timer: null
    }
    const permanent = /^(auth-required:|restricted:|blocked:|invalid:|pow:)/.test(error.message || '') || error.name === 'ValidationError'
    const retryable = error.code === 'RELAY_LIVE_BUFFER_FULL' ||
      isRelayPoolCapacity(error) ||
      isRetryableReadFailure(error) ||
      Boolean(previous)
    if (permanent || !retryable) {
      cancelRelayRecovery(relay)
      notifyInterruption(relay, recovery).catch(error => reportSubscriptionError(entry.channels, error))
      return
    }
    cancelRelayRecovery(relay)
    relayRecoveries.set(relay, recovery)
    // Start persistence immediately, without overlapping a later retry callback.
    recovery.preparing = notifyInterruption(relay, recovery).catch(error => reportSubscriptionError(entry.channels, error))
    recovery.preparing.finally(() => scheduleRelayRecovery(relay, recovery))
  }

  async function subscriptionReady (relay, entry, ready) {
    if (subsByRelay.get(relay) !== entry) return
    const recovery = relayRecoveries.get(relay)
    if (!ready?.relays?.includes(relay)) {
      const error = ready?.errors?.[0]?.reason || Object.assign(new Error('RELAY_LIVE_NOT_READY'), { code: 'RELAY_LIVE_NOT_READY', relay })
      subscriptionEnded(relay, entry, { status: 'failed', error })
      await entry.sub.close()
      return
    }
    entry.readyAt = _now()
    if (!recovery) return
    try {
      const until = Math.floor(_now() / 1000)
      await Promise.all([...entry.channels].map(async channel => {
        if (subsByRelay.get(relay) !== entry || !watchesByChannel.has(channel)) return
        await watchCallbacks(channel).onSubscriptionState?.({ state: 'ready', relay, since: recovery.since, until })
      }))
      if (subsByRelay.get(relay) === entry && relayRecoveries.get(relay) === recovery) {
        entry.retryDelay = recovery.delay
        cancelRelayRecovery(relay)
        await rebuildSubscriptions()
      }
    } catch (error) {
      reportSubscriptionError(entry.channels, error)
      subscriptionEnded(relay, entry, { status: 'failed', error })
      await entry.sub.close()
    }
  }

  function rebuildSubscriptions ({ _subscribe = privateChannel.subscribe, gracefulClose = true, retryRelay } = {}) {
    subscribe = _subscribe === privateChannel.subscribe ? subscribe : _subscribe
    _subscribe = subscribe
    const desired = desiredRelayState()
    const closing = []
    for (const relay of relayRecoveries.keys()) if (!desired.has(relay)) cancelRelayRecovery(relay)

    for (const [relay, current] of subsByRelay) {
      const nextChannels = desired.get(relay)
      if (nextChannels && doesSubscriptionMatch(current, nextChannels)) continue
      if (!nextChannels) {
        const close = closeSubscription(current.sub, gracefulClose)
        if (close) closing.push(close)
        subsByRelay.delete(relay)
      }
    }

    for (const [relay, channels] of desired) {
      const current = subsByRelay.get(relay)
      if (doesSubscriptionMatch(current, channels)) continue

      if (relayRecoveries.has(relay) && retryRelay !== relay) continue
      const since = nowSeconds()
      const channelList = [...channels]
      const firstWatch = watchesByChannel.get(channelList[0])
      const sub = _subscribe({
        receiverSigner: firstWatch.receiverSigner,
        iykcSigner: firstWatch.iykcSigner,
        privateChannelSigner: firstWatch.privateChannelSigner,
        privateChannelSignersByPubkey: signersForChannels(channelList),
        privateChannelReaderSigner: firstWatch.privateChannelReaderSigner,
        privateChannelReaderSignersByPubkey: readerSignersForChannels(channelList),
        privateChannelReaderPubkey: firstWatch.privateChannelReaderPubkey,
        privateChannelReaderPubkeysByPubkey: readerPubkeysForChannels(channelList),
        privateChannelPubkeys: channelList,
        receiverPubkey: firstWatch.receiverPubkey,
        relays: [relay],
        mode: firstWatch.mode,
        modeByPubkey: modesForChannels(channelList),
        receivedChunkScope,
        receivedChunkTtlMs: maxWatchNumber(channelList, 'receivedChunkTtlMs'),
        receivedChunkTtlMsByPubkey: watchNumbersForChannels(channelList, 'receivedChunkTtlMs'),
        receivedChunkMaxBytes: maxWatchNumber(channelList, 'receivedChunkMaxBytes'),
        receivedChunkIndexedDB: firstWatchValue(channelList, 'receivedChunkIndexedDB'),
        ignoredGroupTtlMs: maxWatchNumber(channelList, 'ignoredGroupTtlMs'),
        ignoredGroupMaxEntries: maxWatchNumber(channelList, 'ignoredGroupMaxEntries'),
        limit: 0,
        since,
        liveOnly: true,
        onChunk: handleChunk,
        onEvent: (event, outer, meta) => {
          return dispatchWatchedEvent(event, outer, meta)
        },
        onNymEvent: (event, outer, meta) => {
          return dispatchWatchedNymEvent(event, outer, meta)
        },
        onSeedEvent: (seed) => {
          return dispatchSeedEvent(seed)
        },
        onContentKeyUsage: dispatchContentKeyUsage,
        _onProcessing: pubkey => watchCallbacks(pubkey)._onProcessing?.(pubkey),
        isDecryptionPending: record => watchCallbacks(record.channelPubkey).isDecryptionPending?.(record),
        onDecryptionFailure: failure => watchCallbacks(failure.record.channelPubkey).onDecryptionFailure?.(failure),
        onError: err => reportSubscriptionError(channels, err)
      })

      const entry = {
        since,
        channels: new Set(channels),
        revisions: watchRevisionsForChannels(channelList),
        sub
      }
      subsByRelay.set(relay, entry)
      if (sub.done) sub.done.then(result => subscriptionEnded(relay, entry, result)).catch(error => reportSubscriptionError(channels, error))
      if (sub.ready) {
        sub.ready.then(ready => subscriptionReady(relay, entry, ready)).catch(error => {
          reportSubscriptionError(channels, error)
          subscriptionEnded(relay, entry, { status: 'failed', error })
          Promise.resolve(sub.close()).catch(() => {})
        })
      }
      if (current) {
        const close = closeSubscription(current.sub, gracefulClose)
        if (close) closing.push(close)
      }
    }
    return Promise.allSettled(closing)
  }

  function scheduleSubscriptionRebuild (options = {}) {
    rebuildOptions = { ...(rebuildOptions || {}), ...options }
    const result = new Promise((resolve, reject) => rebuildWaiters.push({ resolve, reject }))
    if (rebuildScheduled) return result
    rebuildScheduled = true
    Promise.resolve().then(async () => {
      rebuildScheduled = false
      const current = rebuildOptions || {}
      const waiters = rebuildWaiters
      rebuildOptions = undefined
      rebuildWaiters = []
      try {
        const value = await rebuildSubscriptions(current)
        for (const waiter of waiters) waiter.resolve(value)
      } catch (error) {
        for (const waiter of waiters) waiter.reject(error)
      }
    })
    return result
  }

  async function watch ({
    channels,
    relays,
    receiverSigner,
    iykcSigner,
    privateChannelSigner = receiverSigner,
    privateChannelReaderSigner = privateChannelSigner,
    privateChannelReaderPubkey,
    receiverPubkey,
    mode = 'leecher',
    onAsk,
    onReply,
    onTell,
    onYell,
    onNym,
    onMessage,
    onSeed,
    onChunk,
    onContentKeyUsage,
    onDecryptionFailure, isDecryptionPending, _onProcessing,
    onSubscriptionState,
    onError,
    receivedChunkTtlMs,
    receivedChunkMaxBytes,
    receivedChunkIndexedDB,
    ignoredGroupTtlMs,
    ignoredGroupMaxEntries,
    since = nowSeconds(),
    _onWatchScheduled,
    _subscribe = privateChannel.subscribe
  }) {
    if (!relays?.length) throw new ValidationError('NO_RELAYS')
    relays = uniq(relays.map(normalizeRelayUrl))
    const request = ++requestSequence
    const channelList = uniq(channels?.length ? channels : [await ownPrivateChannelPubkey(privateChannelSigner)])
    for (const channel of channelList) {
      if ((watchRequests.get(channel) || 0) < request) watchRequests.set(channel, request)
    }
    const ownPubkey = receiverPubkey || await receiverSigner?.getPublicKey?.()
    if (identity !== undefined && identity !== ownPubkey) throw new ValidationError('PRIVATE_MESSAGE_IDENTITY_MISMATCH')
    identity = ownPubkey
    const callbacks = { onAsk, onReply, onTell, onYell, onNym, onMessage, onSeed, onChunk, onContentKeyUsage, onDecryptionFailure, isDecryptionPending, _onProcessing, onSubscriptionState, onError }

    for (const channel of channelList) {
      if (watchRequests.get(channel) !== request) continue
      const next = {
        request,
        relays: uniq(relays),
        receiverSigner,
        iykcSigner,
        privateChannelSigner,
        privateChannelReaderSigner: privateChannelReaderSigner || privateChannelSigner,
        privateChannelReaderPubkey,
        receiverPubkey: ownPubkey,
        mode,
        receivedChunkTtlMs,
        receivedChunkMaxBytes,
        receivedChunkIndexedDB,
        ignoredGroupTtlMs,
        ignoredGroupMaxEntries,
        callbacks,
        since
      }
      const current = watchesByChannel.get(channel)
      const areSettingsEqual = Boolean(
        current &&
        current.receiverSigner === next.receiverSigner &&
        current.iykcSigner === next.iykcSigner &&
        current.privateChannelSigner === next.privateChannelSigner &&
        current.privateChannelReaderSigner === next.privateChannelReaderSigner &&
        current.privateChannelReaderPubkey === next.privateChannelReaderPubkey &&
        current.receiverPubkey === next.receiverPubkey &&
        current.mode === next.mode &&
        current.receivedChunkTtlMs === next.receivedChunkTtlMs &&
        current.receivedChunkMaxBytes === next.receivedChunkMaxBytes &&
        current.receivedChunkIndexedDB === next.receivedChunkIndexedDB &&
        current.ignoredGroupTtlMs === next.ignoredGroupTtlMs &&
        current.ignoredGroupMaxEntries === next.ignoredGroupMaxEntries
      )
      next.revision = areSettingsEqual ? current.revision : nextWatchRevision++
      if (areSettingsEqual && areSetsEqual(new Set(current.relays), new Set(next.relays))) {
        current.callbacks = callbacks
        current.request = request
        continue
      }
      watchesByChannel.set(channel, next)
    }

    _onWatchScheduled?.()
    await scheduleSubscriptionRebuild({ _subscribe })
    return () => {
      const owned = channelList.filter(channel => watchRequests.get(channel) === request)
      return unwatch(owned)
    }
  }

  function unwatch (channels) {
    const channelList = channels ? uniq(Array.isArray(channels) ? channels : [channels]) : [...watchRequests.keys()]
    for (const channel of channelList) {
      watchRequests.set(channel, ++requestSequence)
      watchesByChannel.delete(channel)
    }
    return scheduleSubscriptionRebuild({ gracefulClose: false })
  }

  function clearChannelState (channelPubkey) {
    if (watchesByChannel.has(channelPubkey)) return unwatch(channelPubkey)
    return Promise.resolve([])
  }

  return {
    watch, unwatch, clearChannelState,
    ask: options => ask({ ...options, _assertWatching: assertWatching }),
    reply, tell, yell, broadcastRumor, broadcastEvent, broadcastNymRumor, broadcastNymEvent
  }
}

const defaultSessions = new Map()
export async function watch (options) {
  const identity = options.receiverPubkey || await options.receiverSigner?.getPublicKey?.() || ''
  let session = defaultSessions.get(identity)
  if (!session) defaultSessions.set(identity, (session = createPrivateMessageSession()))
  return session.watch(options)
}
export async function unwatch (channels) {
  await Promise.all([...defaultSessions.values()].map(session => session.unwatch(channels)))
}
export async function clearChannelState (channelPubkey) {
  await Promise.all([...defaultSessions.values()].map(session => session.clearChannelState(channelPubkey)))
}

async function sendPrivateMessage ({
  senderSigner,
  imkcSigner,
  privateChannelSigner = senderSigner,
  privateChannelReaderPubkey,
  receivers,
  receiverTag,
  event,
  relays,
  relayToReceivers,
  recoveryRelays,
  expirationSeconds,
  temporaryStorageArea,
  deletionPubkey,
  _getIykcProofs,
  fileChunkIndex,
  seedable = true,
  onPreparedSeed,
  preparedPublications,
  useBulkPacing = false,
  _publish = privateChannel.publish
}) {
  if (!privateChannelSigner?.getPublicKey) throw new ValidationError('PRIVATE_CHANNEL_WRITER_REQUIRED')
  return _publish({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receivers, receiverTag, deletionPubkey, event, relays, relayToReceivers, recoveryRelays, expirationSeconds, temporaryStorageArea, fileChunkIndex, seedable, onPreparedSeed, preparedPublications: preparedPublications?.length ? preparedPublications : undefined, useBulkPacing, _getIykcProofs })
}

async function sendNymMessage ({
  nymSigner,
  privateChannelSigner,
  privateChannelReaderPubkey,
  event,
  relays,
  relayToReceivers,
  recoveryRelays,
  expirationSeconds,
  useBulkPacing = false,
  deletionPubkey,
  _publish = privateChannel.publishNymEvent
}) {
  if (!nymSigner?.getPublicKey) throw new ValidationError('NYM_SIGNER_REQUIRED')
  if (!privateChannelSigner?.getPublicKey) throw new ValidationError('PRIVATE_CHANNEL_WRITER_REQUIRED')
  return _publish({ nymSigner, privateChannelSigner, privateChannelReaderPubkey, deletionPubkey, event, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing })
}

export async function ask ({
  senderSigner,
  imkcSigner,
  privateChannelSigner = senderSigner,
  privateChannelReaderPubkey,
  receiverPubkey,
  relays,
  relayToReceivers,
  recoveryRelays,
  message,
  code,
  payload,
  error,
  content,
  idempotencyKey,
  expirationSeconds,
  useBulkPacing = false,
  temporaryStorageArea,
  _getIykcProofs,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  fileChunkIndex,
  seedable = true,
  onPreparedSeed,
  _publish = privateChannel.publish,
  _assertWatching
}) {
  if (!receiverPubkey) throw new ValidationError('RECEIVER_PUBKEY_REQUIRED')
  if (!privateChannelSigner?.getPublicKey) throw new ValidationError('PRIVATE_CHANNEL_WRITER_REQUIRED')
  const privateChannelPubkey = await ownPrivateChannelPubkey(privateChannelSigner)
  if (_assertWatching) _assertWatching(privateChannelPubkey)
  else {
    const identity = await senderSigner?.getPublicKey?.()
    const session = defaultSessions.get(identity)
    if (!session) throw new Error('PRIVATE_MESSAGE_NOT_WATCHING')
    return session.ask({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receiverPubkey, relays, relayToReceivers, recoveryRelays, message, code, payload, error, content, idempotencyKey, expirationSeconds, useBulkPacing, temporaryStorageArea, _getIykcProofs, deletionPubkey, deletionSeckey, autoDeletionCapability, fileChunkIndex, seedable, onPreparedSeed, _publish })
  }

  const { event: question, wireEvent } = await makeOutgoingRumor({
    senderSigner,
    timestamped: true,
    rumor: makeMessageRumor({
      kind: ASK_KIND,
      tags: [['r', receiverPubkey]],
      message: message || { code, payload, error, content },
      idempotencyKey
    })
  })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability })
  const reports = await sendPrivateMessage({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receivers: [receiverPubkey], receiverTag: receiverPubkey, deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, temporaryStorageArea, fileChunkIndex, seedable, onPreparedSeed, _getIykcProofs, _publish })

  return withDelivery({ question }, reports, deletion.deletionSeckey)
}

export async function reply ({
  senderSigner,
  imkcSigner,
  privateChannelSigner = senderSigner,
  privateChannelReaderPubkey,
  question,
  receiverPubkey = question?.pubkey,
  relays,
  relayToReceivers,
  recoveryRelays,
  message,
  code,
  payload,
  error,
  content,
  idempotencyKey,
  expirationSeconds,
  useBulkPacing = false,
  temporaryStorageArea,
  _getIykcProofs,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  fileChunkIndex,
  seedable = true,
  onPreparedSeed,
  _publish = privateChannel.publish
}) {
  if (!question?.id) throw new ValidationError('QUESTION_REQUIRED')
  if (!receiverPubkey) throw new ValidationError('RECEIVER_PUBKEY_REQUIRED')
  const { event, wireEvent } = await makeOutgoingRumor({
    senderSigner,
    timestamped: true,
    rumor: makeMessageRumor({
      kind: REPLY_KIND,
      tags: [['q', question.id], ['r', receiverPubkey]],
      message: message || { code, payload, error, content },
      idempotencyKey
    })
  })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability })
  const reports = await sendPrivateMessage({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receivers: [receiverPubkey], receiverTag: receiverPubkey, deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, temporaryStorageArea, fileChunkIndex, seedable, onPreparedSeed, _getIykcProofs, _publish })
  return withDelivery({ reply: event }, reports, deletion.deletionSeckey)
}

export async function tell ({
  senderSigner,
  imkcSigner,
  privateChannelSigner = senderSigner,
  privateChannelReaderPubkey,
  receiverPubkey,
  relays,
  relayToReceivers,
  recoveryRelays,
  message,
  code,
  payload,
  error,
  content,
  idempotencyKey,
  expirationSeconds,
  useBulkPacing = false,
  temporaryStorageArea,
  _getIykcProofs,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  fileChunkIndex,
  seedable = true,
  onPreparedSeed,
  _publish = privateChannel.publish
}) {
  if (!receiverPubkey) throw new ValidationError('RECEIVER_PUBKEY_REQUIRED')
  const { event, wireEvent } = await makeOutgoingRumor({
    senderSigner,
    timestamped: true,
    rumor: makeMessageRumor({
      kind: TELL_KIND,
      tags: [['r', receiverPubkey]],
      message: message || { code, payload, error, content },
      idempotencyKey
    })
  })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability })
  const reports = await sendPrivateMessage({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receivers: [receiverPubkey], receiverTag: receiverPubkey, deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, temporaryStorageArea, fileChunkIndex, seedable, onPreparedSeed, _getIykcProofs, _publish })
  return withDelivery({ tell: event }, reports, deletion.deletionSeckey)
}

export async function yell ({
  senderSigner,
  imkcSigner,
  privateChannelSigner = senderSigner,
  privateChannelReaderPubkey,
  receiverPubkeys,
  relays,
  relayToReceivers,
  recoveryRelays,
  message,
  code,
  payload,
  error,
  content,
  idempotencyKey,
  expirationSeconds,
  useBulkPacing = false,
  temporaryStorageArea,
  _getIykcProofs,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  fileChunkIndex,
  seedable = true,
  createdAt,
  createdAtMs,
  onPreparedSeed,
  preparedPublication,
  preparedPublications,
  _publish = privateChannel.publish
}) {
  const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
  const receivers = uniq(receiverPubkeys?.length
    ? receiverPubkeys
    : prepared.flatMap(publication => publication.receiverPubkeys || []))
  if (!receivers.length) throw new ValidationError('NO_RECEIVERS')
  const rumor = makeMessageRumor({
    kind: TELL_KIND,
    tags: [],
    message: message || { code, payload, error, content },
    idempotencyKey
  })
  if (createdAt !== undefined) rumor.created_at = createdAt
  const { event, wireEvent } = await makeYellRumor({
    senderSigner,
    rumor,
    createdAtMs,
    prepared
  })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability, preparedPublications: prepared })
  const reports = await sendPrivateMessage({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receivers, receiverTag: '', deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, temporaryStorageArea, fileChunkIndex, seedable, onPreparedSeed: preparedSeedHandler(onPreparedSeed, deletion), preparedPublications: prepared, _getIykcProofs, _publish })
  return withDelivery({ yell: event }, reports, deletion.deletionSeckey)
}

export async function broadcastRumor ({
  senderSigner,
  imkcSigner,
  privateChannelSigner = senderSigner,
  privateChannelReaderPubkey,
  receiverPubkeys,
  relays,
  relayToReceivers,
  recoveryRelays,
  rumor,
  expirationSeconds,
  useBulkPacing = false,
  temporaryStorageArea,
  _getIykcProofs,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  fileChunkIndex,
  seedable = true,
  onPreparedSeed,
  preparedPublication,
  preparedPublications,
  _publish = privateChannel.publish
}) {
  const receivers = uniq(receiverPubkeys)
  if (!receivers.length) throw new ValidationError('NO_RECEIVERS')
  const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
  const { event, wireEvent } = await makeOutgoingRumor({ senderSigner, rumor })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability, preparedPublications: prepared })
  const reports = await sendPrivateMessage({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receivers, receiverTag: '', deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, temporaryStorageArea, fileChunkIndex, seedable, onPreparedSeed: preparedSeedHandler(onPreparedSeed, deletion), preparedPublications: prepared, _getIykcProofs, _publish })
  return withDelivery({ rumor: event }, reports, deletion.deletionSeckey)
}

export async function broadcastEvent ({
  senderSigner,
  imkcSigner,
  privateChannelSigner = senderSigner,
  privateChannelReaderPubkey,
  receiverPubkeys,
  relays,
  relayToReceivers,
  recoveryRelays,
  event,
  expirationSeconds,
  useBulkPacing = false,
  temporaryStorageArea,
  _getIykcProofs,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  fileChunkIndex,
  seedable = true,
  onPreparedSeed,
  preparedPublication,
  preparedPublications,
  _publish = privateChannel.publish
}) {
  const receivers = uniq(receiverPubkeys)
  if (!receivers.length) throw new ValidationError('NO_RECEIVERS')
  const prepared = normalizePreparedPublications({ preparedPublication, preparedPublications })
  const wireEvent = assertValidSignedEvent({ ...event, tags: cloneTags(event?.tags) })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability, preparedPublications: prepared })
  const reports = await sendPrivateMessage({ senderSigner, imkcSigner, privateChannelSigner, privateChannelReaderPubkey, receivers, receiverTag: '', deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, temporaryStorageArea, fileChunkIndex, seedable, onPreparedSeed: preparedSeedHandler(onPreparedSeed, deletion), preparedPublications: prepared, _getIykcProofs, _publish })
  return withDelivery({ event: wireEvent }, reports, deletion.deletionSeckey)
}

export async function broadcastNymRumor ({
  nymSigner,
  privateChannelSigner,
  privateChannelReaderPubkey,
  relays,
  relayToReceivers,
  recoveryRelays,
  rumor,
  expirationSeconds,
  useBulkPacing = false,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  _publish = privateChannel.publishNymEvent
}) {
  if (!nymSigner?.getPublicKey) throw new ValidationError('NYM_SIGNER_REQUIRED')
  if (!nymSigner?.getPublicKey) throw new ValidationError('NYM_SIGNER_REQUIRED')
  if (rumor.pubkey !== undefined && rumor.pubkey !== await nymSigner.getPublicKey()) throw new ValidationError('NYM_RUMOR_AUTHOR_MISMATCH')
  const { event, wireEvent } = await makeOutgoingRumor({ senderSigner: nymSigner, rumor })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability })
  const reports = await sendNymMessage({ nymSigner, privateChannelSigner, privateChannelReaderPubkey, deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, _publish })
  return withDelivery({ rumor: event }, reports, deletion.deletionSeckey)
}

export async function broadcastNymEvent ({
  nymSigner,
  privateChannelSigner,
  privateChannelReaderPubkey,
  relays,
  relayToReceivers,
  recoveryRelays,
  event,
  expirationSeconds,
  useBulkPacing = false,
  deletionPubkey,
  deletionSeckey,
  autoDeletionCapability = true,
  _publish = privateChannel.publishNymEvent
}) {
  if (!nymSigner?.getPublicKey) throw new ValidationError('NYM_SIGNER_REQUIRED')
  const wireEvent = assertValidSignedEvent({ ...event, tags: cloneTags(event?.tags) })
  const deletion = resolveDeletionCapability({ deletionPubkey, deletionSeckey, autoDeletionCapability })
  const reports = await sendNymMessage({ nymSigner, privateChannelSigner, privateChannelReaderPubkey, deletionPubkey: deletion.deletionPubkey, event: wireEvent, relays, relayToReceivers, recoveryRelays, expirationSeconds, useBulkPacing, _publish })
  return withDelivery({ event: wireEvent }, reports, deletion.deletionSeckey)
}
