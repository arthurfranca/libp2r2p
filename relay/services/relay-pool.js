import { liveBufferError } from '../helpers/live-buffer-error.js'
import { ValidationError } from '../../error/index.js'
import { decodeHll, encodeHll, estimateHllCount, mergeHll } from '../helpers/hll.js'
import { createPublishSettlements, firstFulfillment, publishSummary } from '../helpers/publish.js'
import { ReadAdmission } from '../helpers/read-admission.js'
import { drainableStream } from '../helpers/drainable-stream.js'
import { maybeUnref } from '../helpers/timer.js'
import { categorizeRelayError, relayTimeoutError } from '../helpers/error.js'
import { ReadRetry, isRetryableReadFailure, needsConnectivityCheck, waitUntil } from '../helpers/read-retry.js'
import { DEFAULT_RATE_LIMIT_CAP_MS } from '../helpers/retry-advice.js'
import { debugRateLimitRetry } from '../helpers/retry-debug.js'
import { normalizeRelayUrl } from '../../url/index.js'
import { isValidEvent } from '../../event/index.js'
import { RelayConnection } from './relay-connection.js'

const CONNECTION_TIMEOUT_MS = 3000
const COUNT_TIMEOUT_MS = 5000
const COUNT_TIMEOUT_AFTER_FIRST_COUNT_MS = 500
const SEND_TIMEOUT_MS = 30000
const LIVE_OVERLAP_SECONDS = 600
const LIVE_PROGRESS_INTERVAL_MS = 60000
const DEFAULT_MAX_RATE_LIMIT_RETRY_WAIT_MS = 1500
const RECONNECT_GAP_PAGE_LIMIT = 100
const RECONNECT_GAP_MAX_LEAF_LIMIT = 512

// Returns a function that should be called for each received event (valid or invalid).
// Calls onSatisfied() and stops counting once the filter is fully satisfied per relay:
//   - limit: close after that many events have been received (counting invalid ones too,
//     since the relay counts them toward its own limit)
//   - ids: close once all requested ids have been seen
// Both conditions are independent; whichever triggers first wins.
function makeEarlyCloseChecker (filter, onSatisfied) {
  let count = 0
  const remainingIds = (filter.ids?.length > 0) ? new Set(filter.ids) : null
  const limit = filter.limit > 0 ? filter.limit : null
  let satisfied = false

  return (event) => {
    if (satisfied) return
    count++
    if (remainingIds && event?.id) remainingIds.delete(event.id)
    if ((limit !== null && count >= limit) || (remainingIds !== null && remainingIds.size === 0)) {
      satisfied = true
      onSatisfied()
    }
  }
}

function relayResultForSettlement (relay, settlement) {
  if (settlement.status === 'fulfilled') {
    return {
      relay,
      success: true,
      outcome: settlement.value || 'published'
    }
  }

  return {
    relay,
    success: false,
    outcome: settlement.outcome || 'failed',
    reason: settlement.reason
  }
}

function notifyRelayResult (onRelayResult, result) {
  if (!onRelayResult) return
  try {
    Promise.resolve(onRelayResult(result)).catch(error => {
      console.error('RelayPool onRelayResult failed:', error)
    })
  } catch (error) {
    console.error('RelayPool onRelayResult failed:', error)
  }
}

function requiresNip42Auth (reason) {
  const message = reason?.message || reason?.code || ''
  return message.startsWith('auth-required:') || message.startsWith('restricted:')
}

function requiresOuterRefresh (reason) {
  return requiresNip42Auth(reason) || (reason?.message || reason?.code || '').startsWith('invalid:')
}

function isDefinitiveOuterRejection (report) {
  return report?.success === false &&
    Array.isArray(report.errors) &&
    report.errors.length > 0 &&
    report.errors.every(({ reason }) => requiresOuterRefresh(reason))
}

function countResponseError () {
  return new Error('INVALID_COUNT_RESPONSE')
}

function countTimeoutError () {
  return relayTimeoutError('COUNT_TIMEOUT')
}

function getEventsTimeoutError () {
  return relayTimeoutError('GET_EVENTS_TIMEOUT')
}

function asError (error) {
  return error instanceof Error ? error : new Error(String(error))
}

function validateRateLimitCapMs (value) {
  if (!Number.isSafeInteger(value) || value < 1) throw new ValidationError('INVALID_RATE_LIMIT_CAP_MS')
  return value
}

function validateRateLimitRetries (value) {
  if (!Number.isSafeInteger(value) || value < 0) throw new ValidationError('INVALID_RATE_LIMIT_RETRIES')
  return value
}

function validateMaxRateLimitRetryWaitMs (value) {
  if (value !== null && (!Number.isSafeInteger(value) || value < 0)) {
    throw new ValidationError('INVALID_MAX_RATE_LIMIT_RETRY_WAIT_MS')
  }
  return value
}

function effectiveRetryAt (value) {
  const pending = [value]
  const seen = new Set()
  let retryAt = 0
  while (pending.length) {
    const current = pending.pop()
    if (!current || typeof current !== 'object' || seen.has(current)) continue
    seen.add(current)
    for (const key of ['retryAt', 'effectiveRetryAt']) {
      if (Number.isSafeInteger(current[key])) retryAt = Math.max(retryAt, current[key])
    }
    for (const key of ['cause', 'reason', 'error']) pending.push(current[key])
    for (const key of ['errors', 'reports', 'relays']) {
      if (Array.isArray(current[key])) pending.push(...current[key])
    }
  }
  return retryAt
}

function retryWaitAllowed (retryAt, maxWaitMs, now = Date.now()) {
  return maxWaitMs === null || Math.max(0, retryAt - now) <= maxWaitMs
}

function assertReadOptions (filter, timeouts) {
  if (!filter || typeof filter !== 'object' || Array.isArray(filter)) throw new ValidationError('INVALID_FILTER')
  for (const value of Object.values(timeouts)) {
    if (value !== null && (!Number.isFinite(value) || value < 0)) throw new ValidationError('INVALID_RELAY_TIMEOUT')
  }
}

function assertBufferOptions (options) {
  for (const value of [options.maxBufferedLiveEvents === undefined ? 1000 : options.maxBufferedLiveEvents, options.maxBufferedLiveBytes === undefined ? 8 * 1024 * 1024 : options.maxBufferedLiveBytes]) {
    if (!Number.isSafeInteger(value) || value < 1) throw new ValidationError('INVALID_RELAY_BUFFER_CAPACITY')
  }
}

function normalizedRelayUrls (relays) {
  const urls = []
  const seen = new Set()

  for (const relay of relays || []) {
    const normalizedUrl = normalizeRelayUrl(relay)
    if (seen.has(normalizedUrl)) continue
    seen.add(normalizedUrl)
    // Keep the caller's first spelling in reports and envelopes while using the
    // canonical spelling for pooled connection ownership.
    urls.push(relay)
  }

  return urls
}

function isCountResponse (payload) {
  return Number.isSafeInteger(payload?.count) && payload.count >= 0
}

class Nip42AuthenticationError extends Error {
  constructor (reason) {
    super(reason.message, { cause: reason })
    this.name = 'Nip42AuthenticationError'
    if (reason.category) this.category = reason.category
    if (reason.code !== undefined) this.code = reason.code
  }
}

// Interacts with Nostr relays
export class RelayPool {
  #relays = new Map()
  #relayTimeouts = new Map()
  #liveSubCounts = new Map() // url -> number of active live subscriptions
  #timeout = 30000 // 30 seconds
  #createRelay
  #WebSocket
  #admission
  #readRetry
  #options

  constructor ({
    _createRelay,
    _isOnline,
    _onOnline,
    WebSocket: WebSocketImpl,
    rateLimitCapMs = DEFAULT_RATE_LIMIT_CAP_MS,
    rateLimitRetries = 1,
    maxRateLimitRetryWaitMs = DEFAULT_MAX_RATE_LIMIT_RETRY_WAIT_MS,
    ...capacity
  } = {}) {
    this.#options = {
      rateLimitCapMs: validateRateLimitCapMs(rateLimitCapMs),
      rateLimitRetries: validateRateLimitRetries(rateLimitRetries),
      maxRateLimitRetryWaitMs: validateMaxRateLimitRetryWaitMs(maxRateLimitRetryWaitMs)
    }
    this.#WebSocket = WebSocketImpl
    this.#createRelay = _createRelay ?? (url => new RelayConnection(url, {
      ...(this.#WebSocket ? { WebSocket: this.#WebSocket } : {}),
      rateLimitCapMs: () => this.#options.rateLimitCapMs
    }))
    this.#admission = new ReadAdmission(capacity)
    this.#readRetry = new ReadRetry({ checkOnline: _isOnline, watchOnline: _onOnline })
  }

  getOptions () {
    return Object.freeze({ ...this.#options })
  }

  setOptions (partial = {}) {
    if (!partial || typeof partial !== 'object' || Array.isArray(partial)) throw new ValidationError('INVALID_RELAY_POOL_OPTIONS')
    const unknown = Object.keys(partial).find(key => !['rateLimitCapMs', 'rateLimitRetries', 'maxRateLimitRetryWaitMs'].includes(key))
    if (unknown) throw new ValidationError('UNKNOWN_RELAY_POOL_OPTION')
    const next = { ...this.#options }
    if (Object.hasOwn(partial, 'rateLimitCapMs')) next.rateLimitCapMs = validateRateLimitCapMs(partial.rateLimitCapMs)
    if (Object.hasOwn(partial, 'rateLimitRetries')) next.rateLimitRetries = validateRateLimitRetries(partial.rateLimitRetries)
    if (Object.hasOwn(partial, 'maxRateLimitRetryWaitMs')) {
      next.maxRateLimitRetryWaitMs = validateMaxRateLimitRetryWaitMs(partial.maxRateLimitRetryWaitMs)
    }
    this.#options = next
    for (const relay of this.#relays.values()) relay.setRateLimitCapMs?.(next.rateLimitCapMs)
    return this.getOptions()
  }

  #retryCount (value) {
    return validateRateLimitRetries(value === undefined ? this.#options.rateLimitRetries : value)
  }

  #maxRetryWait (value) {
    return validateMaxRateLimitRetryWaitMs(
      value === undefined ? this.#options.maxRateLimitRetryWaitMs : value
    )
  }

  // Injects the WebSocket implementation used by new pooled connections (e.g.
  // a launcher-owned relay multiplexer). Existing connections keep the
  // implementation they were created with.
  setWebSocket (WebSocketImpl) {
    if (typeof WebSocketImpl !== 'function') throw new ValidationError('INVALID_WEBSOCKET_IMPLEMENTATION')
    this.#WebSocket = WebSocketImpl
  }

  #scheduleIdleDisconnect (url) {
    clearTimeout(this.#relayTimeouts.get(url))
    this.#relayTimeouts.set(url, maybeUnref(setTimeout(() => {
      if (this.#admission.states.get(url)?.active) this.#scheduleIdleDisconnect(url)
      else this.disconnect(url)
    }, this.#timeout)))
  }

  // Opens a normalized pooled connection. Failed connects are evicted so a later
  // retry creates a fresh RelayConnection instead of reusing broken socket state.
  async #getRelay (url) {
    const normalizedUrl = normalizeRelayUrl(url)
    let relay = this.#relays.get(normalizedUrl)
    if (!relay) {
      relay = this.#createRelay(normalizedUrl)
      this.#relays.set(normalizedUrl, relay)
    }

    try {
      await relay.connect({ timeout: CONNECTION_TIMEOUT_MS })
    } catch (error) {
      if (this.#relays.get(normalizedUrl) === relay) {
        this.#relays.delete(normalizedUrl)
        clearTimeout(this.#relayTimeouts.get(normalizedUrl))
        this.#relayTimeouts.delete(normalizedUrl)
      }
      try {
        await relay.close()
      } catch {}
      throw categorizeRelayError(error, error?.category ?? 'connection')
    }

    // Only reset idle timeout when no live subscriptions are holding this relay open.
    if (!this.#liveSubCounts.get(normalizedUrl)) this.#scheduleIdleDisconnect(normalizedUrl)
    return relay
  }

  #incrementLiveSub (url) {
    const normalizedUrl = normalizeRelayUrl(url)
    this.#liveSubCounts.set(normalizedUrl, (this.#liveSubCounts.get(normalizedUrl) ?? 0) + 1)
    // Cancel any pending idle timeout — this relay must stay open
    clearTimeout(this.#relayTimeouts.get(normalizedUrl))
    this.#relayTimeouts.delete(normalizedUrl)
  }

  #decrementLiveSub (url) {
    const normalizedUrl = normalizeRelayUrl(url)
    const next = (this.#liveSubCounts.get(normalizedUrl) ?? 1) - 1
    if (next <= 0) {
      this.#liveSubCounts.delete(normalizedUrl)
      // No more live subscriptions — start the idle timer if the relay is still pooled
      if (this.#relays.has(normalizedUrl)) {
        this.#scheduleIdleDisconnect(normalizedUrl)
      }
    } else {
      this.#liveSubCounts.set(normalizedUrl, next)
    }
  }

  // Disconnect from a relay
  async disconnect (url) {
    const normalizedUrl = normalizeRelayUrl(url)
    this.#admission.cancelQueued(normalizedUrl)
    if (this.#relays.has(normalizedUrl)) {
      const relay = this.#relays.get(normalizedUrl)
      if (relay.ws?.readyState < 2) await relay.close()?.catch(console.log)
      this.#relays.delete(normalizedUrl)
      clearTimeout(this.#relayTimeouts.get(normalizedUrl))
      this.#relayTimeouts.delete(normalizedUrl)
    }
  }

  // Disconnect from all relays
  async disconnectAll () {
    for (const url of new Set([...this.#relays.keys(), ...this.#admission.states.keys()])) {
      await this.disconnect(url)
    }
  }

  // NIP-42 retries happen inside one relay attempt, so sendEvent still reports
  // exactly one terminal outcome for each relay URL.
  async #publishEvent (relay, event, getAuthEvent, signal, {
    useBulkPacing,
    rateLimitRetries,
    maxRateLimitRetryWaitMs,
    retrySignal,
    deadlineAt
  }) {
    try {
      await relay.publish(event, {
        signal,
        useBulkPacing,
        rateLimitRetries,
        maxRateLimitRetryWaitMs,
        retrySignal,
        deadlineAt
      })
      return 'published'
    } catch (error) {
      const reason = error instanceof Error ? error : new Error(String(error))
      if (!getAuthEvent || !requiresNip42Auth(reason)) throw reason

      try {
        await relay.authenticate(getAuthEvent, {
          signal,
          rateLimitRetries,
          maxRateLimitRetryWaitMs,
          retrySignal,
          deadlineAt
        })
      } catch (error) {
        const authReason = error instanceof Error ? error : new Error(String(error))
        if (retrySignal?.aborted && authReason.message?.startsWith('rate-limited:')) throw authReason
        throw new Nip42AuthenticationError(authReason)
      }
      await relay.publish(event, {
        signal,
        useBulkPacing,
        rateLimitRetries,
        maxRateLimitRetryWaitMs,
        retrySignal,
        deadlineAt
      })
      return 'published'
    }
  }

  // Collects COUNT replies only until they are useful: the first usable reply
  // opens a short window for a higher count or a mergeable HLL from peers.
  // null disables either timer: no grace waits for all relays or the deadline.
  async countEvents (filter, relays, {
    timeout = COUNT_TIMEOUT_MS,
    timeoutAfterFirstCount = COUNT_TIMEOUT_AFTER_FIRST_COUNT_MS,
    signal,
    rateLimitRetries,
    maxRateLimitRetryWaitMs
  } = {}) {
    if (!filter || typeof filter !== 'object' || Array.isArray(filter)) {
      throw new ValidationError('COUNT_FILTER_REQUIRED')
    }
    if (signal?.aborted) throw new Error('Aborted')
    const retries = this.#retryCount(rateLimitRetries)
    const maxRetryWait = this.#maxRetryWait(maxRateLimitRetryWaitMs)

    const urls = normalizedRelayUrls(relays)
    if (!urls.length) {
      return { count: null, approximate: false, errors: [], success: false }
    }

    const countController = new AbortController()
    const retryControllers = new Map()
    const retryCounts = new Map(urls.map(url => [url, 0]))
    const retryErrors = new Map()
    const deadline = timeout === null ? null : Date.now() + timeout
    const pending = new Set(urls)
    const errors = []
    let count = null
    let approximate = false
    let registers = null
    let isResolved = false
    let graceTimer = null
    let timeoutTimer = null

    return await new Promise((resolve, reject) => {
      const cleanup = () => {
        clearTimeout(timeoutTimer)
        clearTimeout(graceTimer)
        for (const controller of retryControllers.values()) controller.abort()
        retryControllers.clear()
        signal?.removeEventListener('abort', onAbort)
        countController.abort()
      }

      const finish = ({ timedOut = false, aborted = false } = {}) => {
        if (isResolved) return
        isResolved = true

        if (timedOut) {
          for (const relay of pending) errors.push({ relay, reason: countTimeoutError() })
        }
        cleanup()
        if (aborted) {
          reject(new Error('Aborted'))
          return
        }

        const result = {
          count,
          approximate,
          errors,
          success: count !== null
        }
        if (registers) {
          result.hll = encodeHll(registers)
          result.hllCount = estimateHllCount(registers)
        }
        resolve(result)
      }

      const onAbort = () => finish({ aborted: true })
      signal?.addEventListener('abort', onAbort, { once: true })
      if (timeout !== null) {
        timeoutTimer = maybeUnref(setTimeout(() => finish({ timedOut: true }), timeout))
      }

      const settleRelay = (relay) => pending.delete(relay)
      const finishIfComplete = () => {
        if (pending.size === 0) finish()
      }

      const handleResponse = (relay, payload) => {
        if (isResolved || !settleRelay(relay)) return
        if (!isCountResponse(payload)) {
          errors.push({ relay, reason: countResponseError() })
          finishIfComplete()
          return
        }

        // Prefer an exact count when equal relay counts disagree on approximate.
        if (count === null || payload.count > count || (payload.count === count && approximate && payload.approximate !== true)) {
          count = payload.count
          approximate = payload.approximate === true
        }

        const hll = decodeHll(payload.hll)
        if (hll) {
          if (!registers) registers = new Uint8Array(hll.length)
          mergeHll(registers, hll)
        }

        if (count !== null && timeoutAfterFirstCount !== null && !graceTimer && pending.size > 0) {
          graceTimer = maybeUnref(setTimeout(finish, timeoutAfterFirstCount))
        }
        finishIfComplete()
      }

      const handleError = (relay, error) => {
        const reason = error instanceof Error ? error : new Error(String(error))
        if (isResolved || !pending.has(relay)) return
        const retryAt = effectiveRetryAt(reason)
        if (reason.message?.startsWith('rate-limited:') && retryAt &&
            retryCounts.get(relay) < retries && (deadline === null || retryAt < deadline) &&
            retryWaitAllowed(retryAt, maxRetryWait)) {
          retryCounts.set(relay, retryCounts.get(relay) + 1)
          retryErrors.set(relay, reason)
          debugRateLimitRetry({
            relay,
            operation: 'COUNT',
            retryAttempt: retryCounts.get(relay),
            maxRetries: retries,
            retryAt,
            effectiveWaitMs: Math.max(0, retryAt - Date.now()),
            maxWaitMs: maxRetryWait
          })
          const controller = new AbortController()
          const combined = AbortSignal.any([countController.signal, controller.signal])
          retryControllers.set(relay, controller)
          waitUntil(retryAt, combined)
            .then(() => {
              if (retryControllers.get(relay) === controller) retryControllers.delete(relay)
              if (isResolved || !pending.has(relay)) return
              if (deadline !== null && Date.now() >= deadline) {
                settleRelay(relay)
                errors.push({ relay, reason: retryErrors.get(relay) ?? countTimeoutError() })
                finishIfComplete()
                return
              }
              startCount(relay)
            })
            .catch(cause => {
              if (combined.aborted || isResolved || !pending.has(relay)) return
              if (retryControllers.get(relay) === controller) retryControllers.delete(relay)
              handleError(relay, asError(cause))
            })
          return
        }
        settleRelay(relay)
        errors.push({ relay, reason })
        finishIfComplete()
      }

      const startCount = relay => {
        this.#getRelay(relay)
          .then(async connection => {
            if (isResolved) return null
            return await connection.countWithHll([filter], { signal: countController.signal })
          })
          .then(
            payload => { if (payload !== null) handleResponse(relay, payload) },
            error => handleError(relay, error)
          )
      }
      for (const relay of urls) startCount(relay)
    })
  }

  // Collects a one-shot relay read. The first EOSE with events opens a short
  // grace window; null disables that window so callers wait for every relay or
  // the operation deadline. Disabling cross-relay deduplication still suppresses
  // repeated ids from the same relay; callbacks remain immediate in both modes.
  async getEvents (filter, relays, {
    timeout = 5000,
    timeoutAfterFirstEose = 500,
    callback,
    signal,
    deduplicateAcrossRelays = true,
    queueTimeout = 30000,
    rateLimitRetries,
    maxRateLimitRetryWaitMs,
    _admissions
  } = {}) {
    assertReadOptions(filter, { timeout, timeoutAfterFirstEose, queueTimeout })
    if (typeof deduplicateAcrossRelays !== 'boolean') throw new ValidationError('INVALID_DEDUPLICATE_ACROSS_RELAYS')
    if (signal?.aborted) throw new Error('Aborted')
    const retries = this.#retryCount(rateLimitRetries)
    const maxRetryWait = this.#maxRetryWait(maxRateLimitRetryWaitMs)
    const urls = normalizedRelayUrls(relays)
    const subscriptions = new Map()
    const retryControllers = new Map()
    const retryCounts = new Map(urls.map(url => [url, 0]))
    const deadlines = new Map()
    const remainingTimeout = url => {
      if (timeout === null) return null
      if (!deadlines.has(url)) deadlines.set(url, Date.now() + timeout)
      return Math.max(0, deadlines.get(url) - Date.now())
    }
    const seenIdsByRelay = new Map()
    const outcomes = new Map()
    const errors = []
    const events = []
    const eventIds = deduplicateAcrossRelays ? new Set() : null
    let isResolved = false
    let eoseTimer = null
    const timers = new Map()
    const leases = new Map()
    const admissionAbort = new AbortController()
    const admissionSignal = signal ? AbortSignal.any([signal, admissionAbort.signal]) : admissionAbort.signal

    return await new Promise((resolve, reject) => {
      const cleanup = () => {
        admissionAbort.abort()
        for (const timer of timers.values()) clearTimeout(timer)
        for (const controller of retryControllers.values()) controller.abort()
        retryControllers.clear()
        clearTimeout(eoseTimer)
        signal?.removeEventListener('abort', onAbort)
        for (const sub of subscriptions.values()) sub.close()
        subscriptions.clear()
        for (const lease of leases.values()) lease.release()
        leases.clear()
      }
      const fail = error => {
        if (isResolved) return
        isResolved = true
        cleanup()
        reject(error)
      }
      const notify = item => {
        try { callback?.(item) } catch (error) { fail(error) }
      }
      const settleRelay = (relay, status, error) => {
        if (isResolved || outcomes.has(relay)) return
        outcomes.set(relay, { relay, status, ...(error ? { error } : {}) })
        clearTimeout(timers.get(relay))
        subscriptions.get(relay)?.close()
        subscriptions.delete(relay)
        leases.get(relay)?.release()
        leases.delete(relay)
        if (error) {
          errors.push({ relay, reason: error })
          notify({ type: 'error', relay, error })
        }
      }
      const finish = (pendingStatus = 'cutoff') => {
        if (isResolved) return
        for (const url of urls) {
          if (!outcomes.has(url)) settleRelay(url, pendingStatus, pendingStatus === 'timeout' ? getEventsTimeoutError() : undefined)
        }
        if (isResolved) return
        const relays = urls.map(url => outcomes.get(url))
        notify({ type: 'eose', relays })
        if (isResolved) return
        isResolved = true
        cleanup()
        resolve({
          result: events,
          errors,
          success: events.length > 0 || relays.some(({ status }) => ['eose', 'satisfied', 'closed'].includes(status)),
          relays
        })
      }
      const finishIfComplete = () => { if (outcomes.size === urls.length) finish() }
      const onAbort = () => fail(new Error('Aborted'))
      signal?.addEventListener('abort', onAbort, { once: true })
      if (!urls.length) { finish(); return }

      const scheduleRetry = (url, error) => {
        if (isResolved || outcomes.has(url) || retryControllers.has(url) ||
            retryCounts.get(url) >= retries || !error?.message?.startsWith('rate-limited:')) return false
        const retryAt = effectiveRetryAt(error)
        if (!retryAt || (deadlines.has(url) && retryAt >= deadlines.get(url)) ||
            !retryWaitAllowed(retryAt, maxRetryWait)) return false
        retryCounts.set(url, retryCounts.get(url) + 1)
        debugRateLimitRetry({
          relay: url,
          operation: 'REQ',
          retryAttempt: retryCounts.get(url),
          maxRetries: retries,
          retryAt,
          effectiveWaitMs: Math.max(0, retryAt - Date.now()),
          maxWaitMs: maxRetryWait
        })
        const controller = new AbortController()
        const combined = AbortSignal.any([admissionSignal, controller.signal])
        retryControllers.set(url, controller)
        waitUntil(retryAt, combined)
          .then(() => {
            if (retryControllers.get(url) === controller) retryControllers.delete(url)
            if (isResolved || outcomes.has(url)) return
            if (deadlines.has(url) && Date.now() >= deadlines.get(url)) {
              settleRelay(url, 'error', error)
              finishIfComplete()
              return
            }
            startRelay(url)
          })
          .catch(reason => {
            if (combined.aborted) return
            if (retryControllers.get(url) === controller) retryControllers.delete(url)
            settleRelay(url, 'error', asError(reason))
            finishIfComplete()
          })
        return true
      }
      const startRelay = url => {
        const seenIds = eventIds ?? seenIdsByRelay.get(url) ?? new Set()
        if (!eventIds) seenIdsByRelay.set(url, seenIds)
        const existingLease = leases.get(url)
        const reservation = existingLease
          ? Promise.resolve({ history: existingLease })
          : _admissions?.get(url) ?? this.#admission.acquire(normalizeRelayUrl(url), { history: true, signal: admissionSignal, queueTimeout })
        reservation.then(async slots => {
          const lease = slots.history
          if (isResolved || outcomes.has(url)) { lease.release(); return }
          leases.set(url, lease)
          const relayTimeout = remainingTimeout(url)
          if (relayTimeout !== null) {
            timers.set(url, maybeUnref(setTimeout(() => {
              settleRelay(url, 'timeout', getEventsTimeoutError())
              finishIfComplete()
            }, relayTimeout)))
          }
          const relay = await this.#getRelay(url)
          if (isResolved || outcomes.has(url)) return
          let hasEvents = false
          // Subscription callbacks may run before subscribe() returns.
          // eslint-disable-next-line prefer-const
          let sub
          const complete = status => {
            if (isResolved || outcomes.has(url)) return
            settleRelay(url, status)
            sub?.close()
            subscriptions.delete(url)
            if (hasEvents && timeoutAfterFirstEose !== null && !eoseTimer && !isResolved) {
              eoseTimer = maybeUnref(setTimeout(() => finish('cutoff'), timeoutAfterFirstEose))
            }
            finishIfComplete()
          }
          const checkEarlyClose = makeEarlyCloseChecker(filter, () => complete('satisfied'))
          sub = relay.subscribe([filter], {
            onevent: event => {
              if (isResolved || outcomes.has(url)) return
              hasEvents = true
              if (!event?.id || !seenIds.has(event.id)) {
                if (event?.id) seenIds.add(event.id)
                events.push({ event, relay: url })
                notify({ type: 'event', event, relay: url })
              }
              checkEarlyClose(event)
            },
            oninvalidevent: () => {
              if (!isResolved && !outcomes.has(url)) checkEarlyClose()
            },
            onclose: error => {
              if (isResolved || outcomes.has(url)) return
              const reason = error === undefined ? undefined : asError(error)
              if (reason && scheduleRetry(url, reason)) {
                clearTimeout(timers.get(url))
                timers.delete(url)
                subscriptions.delete(url)
                return
              }
              settleRelay(url, reason ? 'error' : 'closed', reason)
              subscriptions.delete(url)
              finishIfComplete()
            },
            oneose: () => complete('eose')
          })
          if (isResolved || outcomes.has(url)) sub.close()
          else subscriptions.set(url, sub)
        }).catch(error => {
          settleRelay(url, 'error', asError(error))
          finishIfComplete()
        })
      }
      for (const url of urls) startRelay(url)
    })
  }

  getEventsGenerator (filter, relays, options = {}) {
    return drainableStream(options => this.#getEventsGenerator(filter, relays, options), options)
  }

  async * #getEventsGenerator (filter, relays, options = {}) {
    const queue = []
    let p = Promise.withResolvers()
    let isDone = false
    let failure
    const controller = new AbortController()
    const callback = item => {
      queue.push(item)
      p.resolve()
      p = Promise.withResolvers()
      options.callback?.(item)
    }
    const signal = AbortSignal.any([controller.signal, ...[options.signal, options._stopSignal].filter(Boolean)])
    // Attach rejection handling immediately, but propagate general failures to
    // the consumer after accepted deliveries instead of swallowing them.
    const methodPromise = this.getEvents(filter, relays, { ...options, signal, callback })
      .catch(error => { if (!signal.aborted) failure = error })
      .finally(() => { isDone = true; p.resolve() })
    try {
      // eslint-disable-next-line no-unmodified-loop-condition
      while (!isDone || queue.length > 0) {
        if (options.signal?.aborted) return
        if (queue.length > 0) yield queue.shift()
        else await p.promise
      }
      const report = await methodPromise
      if (failure) throw failure
      return report
    } finally {
      controller.abort()
      queue.length = 0
    }
  }

  // Returns a strictly-live stream. `ready` reports the first initial EOSE window,
  // while `readyRelays` follows relays that are currently past their own EOSE.
  getLiveEventsGenerator (filter, relays, options = {}) {
    assertBufferOptions(options)
    assertReadOptions(filter, {
      timeout: options.timeout === undefined ? 5000 : options.timeout,
      timeoutAfterFirstEose: options.timeoutAfterFirstEose === undefined ? 500 : options.timeoutAfterFirstEose,
      queueTimeout: options.queueTimeout === undefined ? 30000 : options.queueTimeout,
      timeoutForReconnectGap: options.timeoutForReconnectGap === undefined ? 20000 : options.timeoutForReconnectGap
    })
    const ready = Promise.withResolvers()
    const readyRelays = new Set()
    const stream = drainableStream(options => this.#getLiveEventsGenerator(filter, relays, options, { ready, readyRelays }), options)

    Object.defineProperties(stream, {
      ready: {
        enumerable: false,
        value: ready.promise
      },
      readyRelays: {
        enumerable: false,
        get: () => Object.freeze([...readyRelays])
      }
    })

    return stream
  }

  // Each relay becomes live after its own EOSE. This prevents a slow peer from
  // suppressing already-live events from another relay.
  async * #getLiveEventsGenerator (filter, relays, {
    signal,
    _stopSignal,
    timeout = 5000,
    timeoutAfterFirstEose = 500,
    queueTimeout = 30000,
    _admissions,
    maxBufferedLiveEvents = 1000,
    maxBufferedLiveBytes = 8 * 1024 * 1024,
    timeoutForReconnectGap = 20000,
    timeoutAfterFirstReconnectGapEose = 500,
    _gapEventsGenerator = (...args) => this.getEventsGenerator(...args)
  } = {}, { ready, readyRelays }) {
    const urls = normalizedRelayUrls(relays)
    const queue = []
    let p = Promise.withResolvers()
    let isDone = false
    let draining = false
    let failure
    let queuedBytes = 0
    const encoder = new TextEncoder()
    const gapTasks = new Set()
    const liveSubs = new Map() // url → live sub
    const retryTimers = new Map()
    const retryDelays = new Map()
    const stoppedRelays = new Set()
    const retainedRelays = new Set()
    const initialPending = new Set(urls)
    const initialOutcomes = new Map()
    const readyTimeouts = new Map()
    const liveLeases = new Map()
    const initialAdmissions = new Set()
    let readyTimer = null
    let isReady = false

    // Stop recovery input on teardown, preserving its accepted history for a drain.
    const gapAc = new AbortController()

    // Strip time-range and pagination fields — we manage them internally
    const baseFilter = { ...filter }
    delete baseFilter.since
    delete baseFilter.until
    delete baseFilter.limit

    // Preserve until for forwarding to the live sub filter and the teardown timer
    const filterUntil = filter.until > 0 ? filter.until : null

    // Recovery uses each relay's received timestamps, or its opening time when empty.
    const lastSeenAt = new Map()
    const openedAt = new Map()
    const pendingGaps = new Map()
    const attempts = new Map()
    let nextEpoch = 0
    const sinceFloor = Math.max(0, filter.since ?? 0)
    const overlappingSince = timestamp => Math.max(sinceFloor, timestamp - LIVE_OVERLAP_SECONDS)
    const observeEvent = (event, url) => {
      // Every relay advances independently, including cross-relay duplicates.
      // Future-dated events cannot hide an offline interval during recovery.
      const timestamp = Math.min(event.created_at, Math.floor(Date.now() / 1000))
      if (Number.isFinite(timestamp) && timestamp > (lastSeenAt.get(url) ?? -Infinity)) lastSeenAt.set(url, timestamp)
    }
    const scheduleProgress = attempt => {
      if (isDone || attempt.closed || attempts.get(attempt.url) !== attempt ||
          attempt.since === null || !attempt.recovered || attempt.timer) return
      attempt.timer = maybeUnref(setTimeout(() => {
        attempt.timer = null
        if (isDone || attempt.closed || attempts.get(attempt.url) !== attempt) return
        const until = Math.min(filterUntil ?? Infinity, Math.floor(Date.now() / 1000))
        if (until > attempt.lastProgress && until >= attempt.since) {
          enqueue({ type: 'live-progress', relay: attempt.url, epoch: attempt.epoch, since: attempt.since, until })
          attempt.lastProgress = until
        }
        scheduleProgress(attempt)
      }, LIVE_PROGRESS_INTERVAL_MS))
    }

    // Bounded dedup set to handle overlap between reconnect gap fill and live sub.
    const seenIds = new Set()

    let untilTimer = null
    const overflow = (item, bytes, stage = 'delivery', entries = queue, volume = queuedBytes) => {
      if (isDone) return
      failure = liveBufferError({
        relay: item.relay, stage, queue: entries, queuedBytes: volume, incoming: item, incomingBytes: bytes,
        maxEvents: maxBufferedLiveEvents, maxBytes: maxBufferedLiveBytes,
        since: Math.min(sinceFloor, ...pendingGaps.values(), ...queue.map(entry => entry.item?.event?.created_at).filter(Number.isFinite))
      })
      teardown()
    }
    const enqueue = item => {
      const bytes = encoder.encode(JSON.stringify(item)).byteLength
      if (queue.length >= maxBufferedLiveEvents || queuedBytes + bytes > maxBufferedLiveBytes) {
        overflow(item, bytes)
        return
      }
      queuedBytes += bytes
      queue.push({ item, bytes, receivedAt: Date.now() })
      p.resolve()
      p = Promise.withResolvers()
    }
    const shift = () => {
      const { item, bytes } = queue.shift()
      queuedBytes -= bytes
      return item
    }
    const finishReady = (pendingStatus = 'cutoff', emit = true) => {
      if (isReady) return
      isReady = true
      clearTimeout(readyTimer)
      for (const timer of readyTimeouts.values()) clearTimeout(timer)
      for (const relay of initialPending) {
        const error = pendingStatus === 'timeout' ? getEventsTimeoutError() : undefined
        initialOutcomes.set(relay, { relay, status: pendingStatus, ...(error ? { error } : {}) })
        if (error && emit) enqueue({ type: 'error', relay, error })
      }
      initialPending.clear()
      const relays = urls.map(url => initialOutcomes.get(url))
      ready.resolve(Object.freeze({
        relays: Object.freeze([...readyRelays]),
        errors: Object.freeze(relays.filter(item => item.error).map(({ relay, error }) => ({ relay, reason: error })))
      }))
      if (emit) enqueue({ type: 'eose', relays })
    }

    const teardown = (drain = false) => {
      if (isDone && (drain || !draining)) return
      draining = drain
      isDone = true
      if (!drain) { queue.length = 0; queuedBytes = 0 }
      clearTimeout(untilTimer)
      finishReady('closed', false)
      gapAc.abort()
      for (const attempt of attempts.values()) {
        clearTimeout(attempt.timer)
        attempt.stop.abort()
      }
      for (const retry of retryTimers.values()) retry.abort()
      retryTimers.clear()
      liveSubs.forEach(sub => sub.close())
      liveSubs.clear()
      for (const lease of liveLeases.values()) lease.release()
      liveLeases.clear()
      p.resolve()
    }

    const pushEvent = (event, url, accepted = false) => {
      // Recovery queues accepted these events before input was stopped.
      if ((isDone && !(draining && accepted)) || (event.id && seenIds.has(event.id))) return
      if (event.id) {
        if (seenIds.size >= 500) seenIds.delete(seenIds.values().next().value) // evict oldest
        seenIds.add(event.id)
      }
      enqueue({ type: 'event', event, relay: url })
    }

    if (signal?.aborted || _stopSignal?.aborted) {
      finishReady('closed', false)
      return
    }
    const abort = () => teardown()
    const stop = () => teardown(true)
    signal?.addEventListener('abort', abort, { once: true })
    _stopSignal?.addEventListener('abort', stop, { once: true })

    const maybeFinishInitialReady = () => {
      if (initialPending.size === 0) finishReady()
    }

    const markInitialEose = (url) => {
      clearTimeout(readyTimeouts.get(url))
      readyRelays.add(url)
      if (isReady || !initialPending.delete(url)) return
      initialOutcomes.set(url, { relay: url, status: 'eose' })
      if (timeoutAfterFirstEose !== null && !readyTimer) {
        readyTimer = maybeUnref(setTimeout(() => finishReady('cutoff'), timeoutAfterFirstEose))
      }
      maybeFinishInitialReady()
    }

    const reportFailure = (url, error) => {
      if (isDone) return
      enqueue({ type: 'error', relay: url, error })
      if (!isReady && initialPending.delete(url)) {
        clearTimeout(readyTimeouts.get(url))
        initialOutcomes.set(url, { relay: url, status: 'error', error })
        maybeFinishInitialReady()
      }
    }
    const reportClosed = (url, error) => {
      if (!isReady && initialPending.delete(url)) {
        clearTimeout(readyTimeouts.get(url))
        initialOutcomes.set(url, { relay: url, status: 'closed', error })
        maybeFinishInitialReady()
      }
    }

    const releaseRelay = url => {
      if (retainedRelays.delete(url)) this.#decrementLiveSub(url)
    }
    const closeAttempt = (url, attempt) => {
      if (!attempt || attempt.closed) return
      attempt.closed = true
      clearTimeout(attempt.timer)
      attempt.stop.abort()
      const sub = liveSubs.get(url)
      liveSubs.delete(url)
      sub?.close()
      liveLeases.get(url)?.release()
      liveLeases.delete(url)
      readyRelays.delete(url)
    }
    const stopRelay = url => {
      stoppedRelays.add(url)
      retryTimers.get(url)?.abort()
      retryTimers.delete(url)
      closeAttempt(url, attempts.get(url))
      releaseRelay(url)
      if (stoppedRelays.size === urls.length) { finishReady(); teardown(true) }
    }
    const scheduleReconnect = (url, error) => {
      if (isDone || stoppedRelays.has(url) || retryTimers.has(url)) return
      if (!isRetryableReadFailure(error)) { stopRelay(url); return }
      const retry = new AbortController()
      const retrySignal = AbortSignal.any([gapAc.signal, retry.signal])
      const failedAt = Date.now()
      const delay = retryDelays.get(url) ?? 1000
      const retryAt = Number.isFinite(error?.retryAt)
        ? error.retryAt
        : Number.isFinite(error?.retryAfterMs) && error.retryAfterMs > 0 ? failedAt + Math.min(error.retryAfterMs, 300000) : 0
      retryTimers.set(url, retry)
      ;(async () => {
        const online = !needsConnectivityCheck(error) || await this.#readRetry.confirmOnline(retrySignal)
        retrySignal.throwIfAborted()
        const deadline = Math.max(failedAt + (online ? delay : 0), retryAt)
        if (online) retryDelays.set(url, Math.min(delay * 2, 300000))
        else await this.#readRetry.waitUntilOnline(retrySignal)
        while (!retrySignal.aborted) {
          await waitUntil(deadline, retrySignal)
          if (needsConnectivityCheck(error) && !await this.#readRetry.confirmOnline(retrySignal)) {
            await this.#readRetry.waitUntilOnline(retrySignal)
            continue
          }
          retrySignal.throwIfAborted()
          if (isDone || stoppedRelays.has(url) || retryTimers.get(url) !== retry) return
          retryTimers.delete(url)
          subscribeToRelay(url, pendingGaps.get(url) ?? lastSeenAt.get(url) ?? openedAt.get(url) ?? null)
          return
        }
      })().catch(failure => {
        if (!retrySignal.aborted && !isDone) { reportFailure(url, asError(failure)); stopRelay(url) }
      })
    }

    // Schedule teardown when the wall clock reaches filter.until
    if (filterUntil !== null) {
      const msUntil = filterUntil * 1000 - Date.now()
      untilTimer = maybeUnref(setTimeout(() => { finishReady('closed'); teardown(true) }, Math.max(0, msUntil)))
    }

    // Runs a reconnect gap fill for a single relay and returns a promise that resolves
    // when it completes. now is shared with the live sub so both use the same boundary.
    // Pages with a bounded limit and bisects saturated intervals so relay hard-coded
    // limits (e.g. 200 events) cannot silently truncate long reconnect gaps.
    const runReconnectGapFill = (url, gapSince, now, slots, attempt) => {
      const gapStart = overlappingSince(gapSince)
      const gapUntil = filterUntil !== null ? Math.min(now, filterUntil) : now
      const stopSignal = AbortSignal.any([gapAc.signal, attempt.stop.signal])
      const pageSlots = { ...slots, history: { release () {} } }
      const intervals = gapStart <= gapUntil
        ? [{ since: gapStart, until: gapUntil, limit: RECONNECT_GAP_PAGE_LIMIT }]
        : []
      const emitPage = events => {
        events.sort((a, b) => (a.created_at - b.created_at) || String(a.id || '').localeCompare(String(b.id || '')))
        for (const event of events) {
          observeEvent(event, url)
          pushEvent(event, url, true)
        }
      }
      return (async () => {
        let completed = intervals.length === 0
        let error
        while (intervals.length) {
          if (stopSignal.aborted) { completed = false; break }
          const interval = intervals.pop()
          const gapFilter = {
            ...baseFilter,
            since: interval.since,
            until: interval.until,
            limit: interval.limit
          }
          const gapGen = _gapEventsGenerator(gapFilter, [url], {
            _admissions: new Map([[url, Promise.resolve(pageSlots)]]),
            queueTimeout,
            timeout: timeoutForReconnectGap,
            timeoutAfterFirstEose: timeoutAfterFirstReconnectGapEose,
            rateLimitRetries: 0,
            signal,
            _stopSignal: stopSignal
          })
          const pageEvents = []
          let pageStatus = null
          let pageError
          for await (const item of gapGen) {
            if (item?.type === 'event') {
              pageEvents.push(item.event)
            } else if (item?.type === 'error') {
              if (!pageError || !isRetryableReadFailure(item.error)) pageError = item.error
              if (!isDone) enqueue(item)
            } else if (item?.type === 'eose') {
              const entry = item.relays?.length === 1 ? item.relays[0] : null
              pageStatus = entry?.status || null
              if (!['eose', 'satisfied'].includes(pageStatus) && !pageError) {
                pageError = entry?.error || categorizeRelayError(new Error('RELAY_RECONNECT_GAP_INCOMPLETE'), 'timeout')
                if (!isDone) enqueue({ type: 'error', relay: url, error: pageError })
              }
            }
          }
          if (pageError || !['eose', 'satisfied'].includes(pageStatus)) {
            emitPage(pageEvents)
            error = pageError
            completed = false
            break
          }
          const saturated = pageStatus === 'satisfied' || pageEvents.length >= interval.limit
          if (saturated) {
            if (interval.since < interval.until) {
              const middle = Math.floor(interval.since + (interval.until - interval.since) / 2)
              intervals.push(
                { since: middle + 1, until: interval.until, limit: RECONNECT_GAP_PAGE_LIMIT },
                { since: interval.since, until: middle, limit: RECONNECT_GAP_PAGE_LIMIT }
              )
              continue
            }
            if (interval.limit < RECONNECT_GAP_MAX_LEAF_LIMIT) {
              intervals.push({
                since: interval.since,
                until: interval.until,
                limit: Math.min(RECONNECT_GAP_MAX_LEAF_LIMIT, interval.limit * 2)
              })
              continue
            }
          }
          emitPage(pageEvents)
          completed = true
        }
        if (!completed && !error && !attempt.stop.signal.aborted && !isDone) {
          error = new Error('RELAY_RECONNECT_GAP_INCOMPLETE')
          reportFailure(url, error)
        }
        return { recovered: completed && !error, error }
      })().catch(err => {
        const error = asError(err)
        if (!attempt.stop.signal.aborted) reportFailure(url, error)
        return { recovered: false, error }
      }).finally(() => slots.history.release())
    }

    const subscribeToRelay = (url, gapSince) => {
      if (isDone || stoppedRelays.has(url)) return
      let now = Math.floor(Date.now() / 1000)
      // Don't reconnect if we're past the until boundary
      if (filterUntil !== null && now >= filterUntil) return
      const reservation = !initialAdmissions.has(url) && _admissions?.get(url)
      const recovering = gapSince !== null
      if (recovering) pendingGaps.set(url, gapSince)
      const attempt = { url, epoch: ++nextEpoch, since: null, lastProgress: -Infinity, recovered: !recovering, timer: null, closed: false, stop: new AbortController() }
      attempts.set(url, attempt)
      let recoveryLease
      initialAdmissions.add(url)
      Promise.resolve(reservation || this.#admission.acquire(normalizeRelayUrl(url), { live: true, history: recovering, signal: AbortSignal.any([gapAc.signal, attempt.stop.signal]), queueTimeout })).then(async slots => {
        const lease = slots.live
        recoveryLease = recovering ? slots.history : null
        if (isDone || attempt.closed) { lease.release(); recoveryLease?.release(); return }
        liveLeases.set(url, lease)
        if (timeout !== null && initialPending.has(url)) {
          readyTimeouts.set(url, maybeUnref(setTimeout(() => {
            if (!initialPending.delete(url)) return
            const error = getEventsTimeoutError()
            initialOutcomes.set(url, { relay: url, status: 'timeout', error })
            enqueue({ type: 'error', relay: url, error })
            maybeFinishInitialReady()
          }, timeout)))
        }
        const relay = await this.#getRelay(url)
        if (isDone || attempt.closed) { lease.release(); recoveryLease?.release(); return }
        now = Math.floor(Date.now() / 1000)
        if (filterUntil !== null && now >= filterUntil) { lease.release(); recoveryLease?.release(); return }

        // Buffer post-EOSE live events while a reconnect gap fill is running so
        // the historical gap is yielded before newer socket events.
        let liveBuffer = recovering ? [] : null
        let liveEose = false
        let bufferedBytes = 0

        // Open the live sub first so the relay starts buffering incoming events
        // before we scan its database for the reconnect gap fill.
        // Forward until to the relay so it can enforce the boundary server-side.
        if (!openedAt.has(url)) openedAt.set(url, now)
        const liveFilter = { ...baseFilter, since: overlappingSince(now), limit: 0 }
        if (filterUntil !== null) liveFilter.until = filterUntil
        const liveSub = relay.subscribe([liveFilter], {
          onevent: (event) => {
            // A limit:0 relay may still send retained events before EOSE. Do not
            // expose them from a strictly-live stream.
            if (isDone || liveSubs.get(url) !== liveSub || attempt.closed || !liveEose) return
            observeEvent(event, url)
            if (liveBuffer) {
              const bytes = encoder.encode(JSON.stringify(event)).byteLength
              if (liveBuffer.length >= maxBufferedLiveEvents || bufferedBytes + bytes > maxBufferedLiveBytes) {
                overflow({ event, relay: url }, bytes, 'reconnect', liveBuffer, bufferedBytes)
                return
              }
              bufferedBytes += bytes
              liveBuffer.push({ item: { event, relay: url }, receivedAt: Date.now() })
            } else pushEvent(event, url)
          },
          onclose: error => {
            if (attempt.closed || attempts.get(url) !== attempt) return
            closeAttempt(url, attempt)
            if (isDone) return
            if (error !== undefined) { error = asError(error); reportFailure(url, error) } else {
              error = Object.assign(categorizeRelayError(new Error('RELAY_LIVE_INTERRUPTED'), 'transport'), { code: 'RELAY_LIVE_INTERRUPTED' })
              enqueue({ type: 'error', relay: url, error })
              reportClosed(url, error)
            }
            scheduleReconnect(url, error)
          },
          oneose: () => {
            if (isDone || attempt.closed || attempts.get(url) !== attempt || liveEose) return
            liveEose = true
            attempt.since = Math.max(sinceFloor, Math.floor(Date.now() / 1000))
            markInitialEose(url)
            if (attempt.recovered) retryDelays.delete(url)
            scheduleProgress(attempt)
          }
        })
        if (isDone || attempt.closed) { liveSub.close(); lease.release(); recoveryLease?.release(); return }
        liveSubs.set(url, liveSub)

        if (recovering) {
          const task = runReconnectGapFill(url, gapSince, now, slots, attempt).then(({ recovered, error }) => {
            attempt.recovered = recovered
            if (!attempt.closed && attempts.get(url) === attempt) {
              if (recovered) {
                pendingGaps.delete(url)
                if (liveEose) retryDelays.delete(url)
              } else if (error && !isDone) {
                closeAttempt(url, attempt)
                scheduleReconnect(url, error)
              }
            }
          }).finally(() => {
            const buf = liveBuffer
            liveBuffer = null
            for (const entry of buf) pushEvent(entry.item.event, url, true)
            gapTasks.delete(task)
            scheduleProgress(attempt)
            p.resolve()
          })
          gapTasks.add(task)
        }
      }).catch(err => {
        recoveryLease?.release()
        liveLeases.get(url)?.release()
        liveLeases.delete(url)
        readyRelays.delete(url)
        const reason = err instanceof Error ? err : new Error(String(err))
        if (isDone || attempt.closed) return
        closeAttempt(url, attempt)
        reportFailure(url, reason)
        scheduleReconnect(url, reason)
      })
    }

    if (!urls.length) {
      finishReady()
      try {
        if (failure) throw failure
        yield shift()
      } finally {
        teardown()
        signal?.removeEventListener('abort', abort)
        _stopSignal?.removeEventListener('abort', stop)
      }
      return
    }

    for (const url of urls) {
      this.#incrementLiveSub(url)
      retainedRelays.add(url)
      subscribeToRelay(url, null) // no initial gap fill — that's getEventsFeedGenerator's job
    }

    try {
      // eslint-disable-next-line no-unmodified-loop-condition
      while (!isDone || (draining && gapTasks.size > 0) || queue.length > 0) {
        if (signal?.aborted) break
        if (queue.length > 0) yield shift()
        else { await p.promise; p = Promise.withResolvers() }
      }
      if (failure) throw failure
    } finally {
      signal?.removeEventListener('abort', abort)
      _stopSignal?.removeEventListener('abort', stop)
      for (const url of [...retainedRelays]) releaseRelay(url)
      teardown()
    }
  }

  // All-in-one event feed generator. For live:true, handles the full sequence:
  //
  // - live:true (default): unless filter.limit === 0, reserves live+history capacity,
  //   starts live input, then runs an initial one-shot fetch of stored events
  //   concurrently, yields stored events first, then flushes buffered live events (deduped
  //   against stored ones), then yields live events indefinitely. With limit:0 the relay
  //   sends no stored events, so the fetch is skipped and only the live sub runs.
  // - live:false: one-shot fetch via getEventsGenerator. timeoutAfterFirstEose
  //   short-circuits after the fastest relay with events EOSEs, or waits for all
  //   relays when null.
  //
  // snapshot:true captures a historical until after initial live readiness;
  // that bound is reported in the history marker and never stops live input.
  // All underlying generators are injectable for testing.
  getEventsFeedGenerator (filter, relays, options = {}) {
    if (options.snapshot !== undefined && typeof options.snapshot !== 'boolean') throw new ValidationError('INVALID_RELAY_SNAPSHOT')
    assertBufferOptions(options)
    assertReadOptions(filter, {
      timeout: options.timeout === undefined ? 5000 : options.timeout,
      timeoutAfterFirstEose: options.timeoutAfterFirstEose === undefined ? 500 : options.timeoutAfterFirstEose,
      queueTimeout: options.queueTimeout === undefined ? 30000 : options.queueTimeout,
      timeoutForReconnectGap: options.timeoutForReconnectGap === undefined ? 20000 : options.timeoutForReconnectGap
    })
    return drainableStream(options => this.#getEventsFeedGenerator(filter, relays, options), options)
  }

  async * #getEventsFeedGenerator (filter, relays, {
    signal,
    _stopSignal,
    live = true,
    snapshot = false,
    timeout = 5000,
    timeoutAfterFirstEose = 500,
    queueTimeout = 30000,
    timeoutForReconnectGap,
    maxBufferedLiveEvents = 1000,
    maxBufferedLiveBytes = 8 * 1024 * 1024,
    _liveGenerator = (...args) => this.getLiveEventsGenerator(...args),
    _eventsGenerator = (...args) => this.getEventsGenerator(...args)
  } = {}) {
    if (signal.aborted || _stopSignal.aborted) return
    const options = { timeout, timeoutAfterFirstEose, queueTimeout, signal, _stopSignal }
    const reconnectGapOption = timeoutForReconnectGap === undefined ? {} : { timeoutForReconnectGap }
    if (!live) {
      const bounds = { since: filter.since ?? 0, until: Math.min(filter.until ?? Infinity, Math.floor(Date.now() / 1000)) }
      for await (const item of _eventsGenerator(snapshot ? { ...filter, ...bounds } : filter, relays, {
        ...options,
        rateLimitRetries: 0
      })) {
        if (signal.aborted) return
        yield snapshot && item.type === 'eose' ? { ...item, snapshot: bounds } : item
      }
      return
    }

    // limit:0 is a live-only stream and reports that stream's initial window.
    if (filter.limit === 0) {
      yield * _liveGenerator(filter, relays, { ...options, ...reconnectGapOption, maxBufferedLiveEvents, maxBufferedLiveBytes })
      return
    }

    const urls = normalizedRelayUrls(relays)
    const inputAbort = new AbortController()
    const inputSignal = AbortSignal.any([signal, inputAbort.signal])
    const admissionSignal = AbortSignal.any([inputSignal, _stopSignal])
    const reservations = new Map()
    const leases = new Set()
    for (const url of urls) {
      const reservation = this.#admission.acquire(normalizeRelayUrl(url), { history: true, live: true, signal: admissionSignal, queueTimeout }).then(slots => {
        for (const lease of Object.values(slots)) {
          leases.add(lease)
          if (admissionSignal.aborted) lease.release()
        }
        return slots
      })
      // Both readers consume the same attempt, including admission failures.
      reservation.catch(() => {})
      reservations.set(url, reservation)
    }
    const readOptions = {
      ...options,
      signal: inputSignal,
      _admissions: reservations,
      maxBufferedLiveEvents,
      maxBufferedLiveBytes,
      rateLimitRetries: 0
    }
    const liveFilter = { ...filter }
    if (snapshot) delete liveFilter.until
    const liveGen = _liveGenerator(liveFilter, urls, { ...readOptions, ...reconnectGapOption })
    const liveBuffer = []
    const encoder = new TextEncoder()
    let bufferedBytes = 0
    let liveDone = false
    let liveFailure
    let liveWake = Promise.withResolvers()
    const initialReady = Promise.withResolvers()
    const shift = () => {
      const entry = liveBuffer.shift()
      bufferedBytes -= entry.bytes
      return entry.item
    }
    const bgLoop = (async () => {
      try {
        for await (const item of liveGen) {
          if (inputSignal.aborted) break
          if (item.type === 'eose') initialReady.resolve()
          else {
            const bytes = encoder.encode(JSON.stringify(item)).byteLength
            if (liveBuffer.length >= maxBufferedLiveEvents || bufferedBytes + bytes > maxBufferedLiveBytes) {
              throw liveBufferError({ relay: item.relay, stage: 'history-wait', queue: liveBuffer, queuedBytes: bufferedBytes, incoming: item, incomingBytes: bytes, maxEvents: maxBufferedLiveEvents, maxBytes: maxBufferedLiveBytes, since: filter.since ?? 0 })
            }
            liveBuffer.push({ item, bytes, receivedAt: Date.now() })
            bufferedBytes += bytes
          }
          liveWake.resolve()
          liveWake = Promise.withResolvers()
        }
      } catch (error) {
        liveFailure = error
        if (error.code === 'RELAY_LIVE_BUFFER_FULL') inputAbort.abort()
      } finally {
        liveDone = true
        initialReady.resolve()
        liveWake.resolve()
      }
    })()

    try {
      if (snapshot) await initialReady.promise
      if (liveFailure?.code === 'RELAY_LIVE_BUFFER_FULL') throw liveFailure
      if (signal.aborted) return
      const bounds = { since: filter.since ?? 0, until: Math.min(filter.until ?? Infinity, Math.floor(Date.now() / 1000)) }
      const historyFilter = snapshot ? { ...filter, ...bounds } : filter
      const fetchGen = _eventsGenerator(historyFilter, urls, readOptions)
      const seenIds = new Set()
      for await (const item of fetchGen) {
        if (liveFailure?.code === 'RELAY_LIVE_BUFFER_FULL') throw liveFailure
        if (signal.aborted) return
        if (item?.type === 'event' && !seenIds.has(item.event.id)) {
          seenIds.add(item.event.id)
          yield item
        } else if (item?.type !== 'event') {
          yield snapshot && item.type === 'eose' ? { ...item, snapshot: bounds } : item
        }
      }
      if (liveFailure?.code === 'RELAY_LIVE_BUFFER_FULL') throw liveFailure

      while (liveBuffer.length > 0) {
        if (signal.aborted) return
        const item = shift()
        if (item.type !== 'event' || !seenIds.has(item.event.id)) {
          if (item.type === 'event') seenIds.add(item.event.id)
          yield item
        }
      }
      seenIds.clear()

      // eslint-disable-next-line no-unmodified-loop-condition
      while (!liveDone || liveBuffer.length > 0) {
        if (liveFailure?.code === 'RELAY_LIVE_BUFFER_FULL') throw liveFailure
        while (liveBuffer.length > 0) {
          if (signal.aborted) return
          yield shift()
        }
        if (!liveDone) await liveWake.promise
      }
      if (liveFailure) throw liveFailure
    } finally {
      inputAbort.abort()
      await liveGen.return()
      await bgLoop
      liveBuffer.length = 0
      for (const lease of leases) lease.release()
    }
  }

  // Returns on the first acknowledgement, all failures, or the 30s deadline.
  // An optional timeoutUntilFirstFulfillment imposes an earlier deadline on this
  // initial return and closes pending reports when it fails. null disables either
  // timer independently. onRelayResult receives one
  // { relay, success, outcome, reason? } result per relay as it settles; outcome
  // is published, duplicate, muted, failed, or timed-out. getAuthEvent is used
  // only after auth-required or restricted publish failures, then retries once.
  // getRetryEvent may return one fresh signed event after every relay rejected
  // the original with auth-required/restricted/invalid; it shares the operation deadline.
  // Await `promise` for the complete report, including every relay outcome.
  async sendEvent (event, relays, {
    timeout = SEND_TIMEOUT_MS,
    timeoutUntilFirstFulfillment = null,
    getAuthEvent,
    getRetryEvent,
    onRelayResult,
    signal,
    useBulkPacing = false,
    rateLimitRetries,
    maxRateLimitRetryWaitMs
  } = {}) {
    if (signal != null && (typeof signal.aborted !== 'boolean' || typeof signal.addEventListener !== 'function' || typeof signal.removeEventListener !== 'function')) throw new ValidationError('INVALID_RELAY_SIGNAL')
    if (getRetryEvent != null && typeof getRetryEvent !== 'function') throw new ValidationError('INVALID_RETRY_EVENT_CALLBACK')
    if (typeof useBulkPacing !== 'boolean') throw new ValidationError('INVALID_USE_BULK_PACING')
    const retries = this.#retryCount(rateLimitRetries)
    const maxRetryWait = this.#maxRetryWait(maxRateLimitRetryWaitMs)
    const urls = normalizedRelayUrls(relays)
    if (!urls.length) {
      const promise = Promise.resolve(publishSummary([], urls, {
        includeSucceededRelays: true
      }))
      return { total: 0, success: false, promise }
    }

    const deadline = timeout === null ? null : Date.now() + timeout
    const remainingTimeout = () => deadline === null ? null : Math.max(0, deadline - Date.now())
    const sendAttempt = async (eventToSend, { notify = true } = {}) => {
      const attemptTimeout = remainingTimeout()
      const eventForAttempt = eventToSend.meta ? { ...eventToSend } : eventToSend
      if (eventForAttempt.meta) delete eventForAttempt.meta
      const sendControllers = urls.map(() => new AbortController())
      const retryControllers = urls.map(() => new AbortController())
      const sendDeferreds = urls.map(() => Promise.withResolvers())
      const sendPromises = sendDeferreds.map(({ promise }) => promise)
      const bufferedResults = []
      const delivery = { notify }

      // Starts before connection work so every relay shares one real deadline.
      const settlement = createPublishSettlements(sendPromises, attemptTimeout, {
        onSettled: (settlement, index) => {
          sendControllers[index].abort(settlement.reason)
          if (settlement.reason?.category === 'timeout' && !settlement.reason.cause) {
            const relay = this.#relays.get(normalizeRelayUrl(urls[index]))
            if (relay?.lastTransportError) settlement.reason.cause = relay.lastTransportError
          }
          const result = relayResultForSettlement(urls[index], settlement)
          if (delivery.notify) notifyRelayResult(onRelayResult, result)
          else bufferedResults.push(result)
        }
      })

      // Resolves after every relay settles (or reaches the operation timeout) as
      // { success, total, fulfilled, succeededRelays, errors },
      // where errors contains { relay, reason } entries for failed relays.
      const cancel = () => settlement.cancel(signal.reason)
      if (signal?.aborted) cancel()
      else signal?.addEventListener('abort', cancel, { once: true })
      const promise = settlement.promise
        .finally(() => signal?.removeEventListener('abort', cancel))
        .then(settlements => publishSummary(settlements, urls, {
          includeSucceededRelays: true
        }))

      urls.forEach((url, index) => {
        const deferred = sendDeferreds[index]
        ;(async () => {
          try {
            const operationSignal = sendControllers[index].signal
            if (operationSignal.aborted) throw operationSignal.reason
            const relay = await this.#getRelay(url)
            if (operationSignal.aborted) throw operationSignal.reason
            return await this.#publishEvent(relay, eventForAttempt, getAuthEvent, operationSignal, {
              useBulkPacing,
              rateLimitRetries: retries,
              maxRateLimitRetryWaitMs: maxRetryWait,
              retrySignal: retryControllers[index].signal,
              deadlineAt: deadline
            })
          } catch (err) {
            const reason = err instanceof Error ? err : new Error(String(err))
            if (reason instanceof Nip42AuthenticationError) throw reason
            if (reason.message.startsWith('duplicate:')) return 'duplicate'
            if (reason.message.startsWith('mute:')) {
              console.info([url, reason.message].filter(Boolean).join(' - '))
              return 'muted'
            }
            throw reason
          }
        })().then(deferred.resolve, deferred.reject)
      })

      const earlyTimeout = timeoutUntilFirstFulfillment === null || attemptTimeout === null
        ? timeoutUntilFirstFulfillment
        : Math.min(timeoutUntilFirstFulfillment, attemptTimeout)
      const success = await firstFulfillment(sendPromises, earlyTimeout, {
        fallback: promise.then(report => report.success)
      })
      if (success) for (const controller of retryControllers) controller.abort()
      if (!success) settlement.timeout()

      const result = {
        total: urls.length,
        success,
        promise
      }
      Object.defineProperty(result, 'flushRelayResults', {
        value: () => {
          delivery.notify = true
          for (const result of bufferedResults.splice(0)) notifyRelayResult(onRelayResult, result)
        }
      })
      return result
    }

    const first = await sendAttempt(event, { notify: !getRetryEvent })
    if (first.success || !getRetryEvent) {
      first.flushRelayResults()
      return first
    }
    let report
    try {
      report = await first.promise
    } catch {
      first.flushRelayResults()
      return first
    }
    if (!isDefinitiveOuterRejection(report) || (deadline !== null && Date.now() >= deadline)) {
      first.flushRelayResults()
      return first
    }
    let retryEvent
    try {
      retryEvent = await getRetryEvent({ event, report })
    } catch (cause) {
      throw Object.assign(new Error('RETRY_EVENT_PREPARATION_FAILED', { cause }), {
        code: 'RETRY_EVENT_PREPARATION_FAILED',
        cause
      })
    }
    if ((deadline !== null && Date.now() >= deadline) ||
        !isValidEvent(retryEvent) || retryEvent.id === event.id || retryEvent.kind !== event.kind) {
      first.flushRelayResults()
      return first
    }
    const retried = await sendAttempt(retryEvent, { notify: true })
    Object.defineProperty(retried, 'retriedEvent', { value: retryEvent })
    return retried
  }
}

// NIP-42 permits multiple pubkeys to authenticate on one connection, so callers
// can share a RelayPool without splitting connections by authenticated identity.
export const relayPool = new RelayPool()
