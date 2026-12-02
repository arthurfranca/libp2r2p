# AGENTS.md

## Project Shape

libp2r2p is an ESM package with no build step. Public package exports should
come from their own folders, each with an `index.js` entry point. Prefer
singular public subpaths, such as `libp2r2p/key` and `libp2r2p/relay`.

Public export folders may organize implementation details with `constants/`,
`helpers/`, and `services/` subfolders. Additional custom public subfolders
are fine when they are part of the API, such as `private-messenger/recovery`
or `content-key/event`, and those should also expose an `index.js`.

Root-level `constants/`, `helpers/`, and `services/` folders are reserved
for shared internal code that is not itself a public export. Do not expose
internal files directly through `package.json`; add or adjust an export-folder
`index.js` instead.

Keep the `exports` object in `package.json` sorted, with `.` first.
Do not keep backwards-compatible alias exports unless explicitly requested.

`CONTACT_LIST = 13300` is a replaceable, project-specific kind for private
personal-copy contact overrides. `FOLLOW_SET = 30000` remains the addressable
kind for custom follow sets. Consumers must not publish the private contact
list directly and must exclude it from public account-event ingestion.

## Validation APIs

Boolean predicates must use an interrogative prefix such as `is`, `has`,
`does`, or `are`, and return `false` rather than throwing for a simply invalid
candidate. Public validity predicates should have an `assert…` counterpart
when callers benefit from a detailed reason; both must share one checker so
their accepted inputs cannot drift.

Strict public decoders, codecs, validators, and malformed public arguments
throw `ValidationError` from `libp2r2p/error` with a stable uppercase
snake-case code. Preserve ordinary operational errors for network, timeout,
abort, quota, unavailable storage, and closed-state failures. Permissive
parsers that use `null` for an expected mismatch keep that contract.

## Tests

Preserve relay API envelopes and immediate delivery when changing transport
behavior. Read generators emit `event`, `error`, and one initial aggregate
`eose`, plus automatic `live-progress` controls during ready live input. The initial
marker reports actual EOSE, satisfaction, timeout, cutoff, normal
closure, or error per relay. Never attach provenance to the Nostr event itself.
`getEvents().result` contains `{ event, relay }` entries. Internal consumers must
unwrap event envelopes and handle/ignore control items explicitly. Preserve
`ready`, `readyRelays`, cancellation and drain behavior used by NIP-46. `deduplicateAcrossRelays` belongs only to `getEvents` and
`getEventsGenerator`; disabling it still deduplicates IDs within each relay.
Replication tests must exercise the real pool with a controlled transport.
Operational error categories supplement native errors; do not replace their
messages, codes or causes, or reinterpret a timeout as an explicit rejection.

During implementation, run the smallest directly related test files with
`npm run test:files -- <relative-test-path> [...]`. Before completing a change,
run the full deterministic suite with `npm test`.

Tests that contact real external services use the `*.network-test.js` suffix,
which keeps them out of the standard `*.test.js` suite. Run them explicitly
with `npm run test:files -- <relative-network-test-path>` when changing network
behavior, changing relay constants, or investigating service availability.
External network tests are diagnostic and do not gate unrelated changes.

If a full-suite failure appears unrelated to the current change, investigate
enough to distinguish a regression from a pre-existing failure or external
instability. Do not change unrelated production behavior merely to make the
suite pass; report independently scoped problems separately.

## IRFS and file metadata

- `irfs` is storage/signer/network independent. Use 51,000-byte NMMR blocks,
  deterministic identifiers and Base93 proofs/content. Retain a seekable immutable
  input and hash tree; no temporary IndexedDB is needed. Every preparation owns
  explicit `close()` and abort cleanup; retry iterators retain stable timestamps
  supplied by callers. Empty files are currently rejected.
- `nip94` documents an extended kind-1063 profile: optional SHA-256, `r` root,
  `service`, and unchanged Base64 `thumbhash`. Never put MMR roots in `x` tags.
  Validate nfile/root/MIME agreement. Renderer consumers read tags directly.
- NIP-27 nfile URLs retain `localOnly=1` and metadata up to the codec's limit.

- The optional download extension decodes to string '0'/'1'. Kind-1063 absence
  means '0', a bare tag means '1'; inline URL fragments require explicit values.
  Reject invalid/duplicate flags. Builders never emit the tag by default.

## Private messaging lifecycle

- Multi-recipient delivery reports identify one outer event and its encrypted
  receiver subset through `outerEventId` and `receiverPubkeys`. Aggregate
  coverage per recipient across every chunk/group; fixed relays share one
  subset, while NIP-65 and explicit `relayToReceivers` routing may expose
  partial coverage. Nym methods intentionally retain one carrier union.
- `preparedPublications` is the canonical prepared-envelope input: one entry per
  recipient group, with exact events, seeds and receivers. `preparedPublication`
  is no longer a public argument and must fail with
  `LEGACY_PREPARED_PUBLICATION`. Existing encrypted outbox snapshots using
  `prepared.publication` are normalized to a one-item
  `prepared.publications` array and persisted before processing. Internal
  publisher code uses only arrays. Replay targets pending peers without
  recreating cryptography, IDs or tags.
- A prepared 3560 publication may be re-enveloped once when its first outer was
  definitively rejected by every target with
  `auth-required:`/`restricted:`/`invalid:`.
  Preserve ciphertext, router, chunks, seeds, receivers and deletion capability;
  re-sign every outer with one fresh `created_at`, refresh existing expiration
  from the original retention, and persist the replacement generation before
  retrying on the same routes. `outerRefreshAttempted` makes the exception durable
  across reload. Never apply it to mixed/ambiguous failures, partial acceptance,
  recovery reads or a second rejection.
- Do not replace the bounded 3560 outer refresh with NIP-42 channel-key
  authentication. Authentication is connection-scoped, while a user has many
  derived channel keys. The 44b-relay currently permits one identity per
  connection and resets subscriptions when it changes; multi-identity relays
  must still cap identities. Per-channel auth would therefore multiply
  authenticated connections or churn identity/subscriptions and link the
  privacy-oriented disposable wrapper to a connection. Keep auth out of the
  normal modern-3560 path and reserve the one outer refresh for rare age refusals.
  `invalid:` participates only in this outer-refresh decision, never in
  `getAuthEvent` or generic NIP-42 retry handling.

- Version 0.11.22 migrates only the known message-queue three-field provenance
  index, atomically preserving rows/order/accounting. Keep generic queue schema
  rejection strict. Version 0.12.16 separately backfills missing or invalid
  `deliveryPriority` values to `normal`, recomputing logical byte accounting,
  only while `byDeliveryPriority` is still absent; later opens skip the full
  backfill scan. `createQueue` adds the index after the backfill. Pending
  decryption uses its own 16 MiB FIFO ciphertext queue,
  without TTL; explicit channel/identity cleanup includes it. Only missing keys
  and MAC failures are deferrable, and commits precede history coverage.
  Retry on initialization/resume/key notifications, never polling. Three MAC
  attempts persist across visits; force is explicit. A successful retry admits
  the normal inbox before deleting ciphertext. Pause/close fence late results.
  Keep unknown/storage/permission errors operational, with unchanged ACK/NACK.
  Initialization and storage maintenance may remove at most 100 historical
  `INVALID_MAC` records per run only after three MAC attempts and when the outer
  event is older than 30 days. Preserve recent failures and all
  `CONTENT_KEY_NOT_FOUND` records.
- `PrivateMessenger` accepts optional synchronous `resolveInboundCoalescing`.
  It receives the decrypted message enriched with `type`/`channelPubkey` plus
  `{ idempotencyKey, eventCreatedAtMs }`, and returns null or
  `{ key, keep?, sequence? }`. Keys are lowercase SHA-256 digests; keep defaults
  to `latest` and may be `oldest`. Sequence is an optional non-negative safe
  integer owned by the resolver. `latest` orders by explicit sequence, then the
  inner timestamp plus `ms`, then outer `created_at`, then event ID. Persist
  ordering only in internal coalescing metadata. Run the resolver for all inbox
  types after exact event-ID dedupe and scope its key by channel, sender, type,
  code and provenance. A valid resolver or `D` key precedes the automatic
  Nostr-identity fallback. It never replaces trust checks, pause/capacity gates
  or ACK/NACK ownership.
- `PrivateMessenger` accepts optional synchronous `resolveInboundPriority`.
  Return `normal`, `lower`, `lowest` or null. Persist the rank only as internal
  queue metadata, include it before coalescing order, and remove it before app
  delivery. Older rows remain `normal`. Invalid, unknown or asynchronous results
  report and fall back to `normal`; remote payload interpretation may only lower
  priority. Seeder presence is always `lowest`; missing-message ask/reply payloads
  may lower only through additive `lower`/`lowest`. An app resolver may lower a
  protocol class but never promote it. `idb-queue.reserve({ priorityIndex, priorities })` selects an exact
  index lane with a `next` cursor, preserving FIFO by primary-key position
  without materializing the queue or evaluating a priority callback. Missing
  index values are not candidates; messenger initialization backfills legacy
  rows to `normal` before adding `byDeliveryPriority`. Active reservations are
  never interrupted. Capacity pressure blocks new admission only: already
  persisted inbox rows remain reservable and ACK/NACKable, and capacity
  transitions notify `onMessageQueued` so durable consumers can drain.
- Automatic inbox identity applies to ask, reply, tell, yell, message and nym
  after resolver and `D` fallbacks. Keep channel and type in scope. Use the first
  string `d` tag as address; replaceable/addressable events without one use
  `""`; regular and ephemeral events use `event.id`; ephemeral events never use
  an address. Same-ID copies order `signed > direct > hearsay`. Address versions
  order by inner `created_at`, then lower event ID, with hearsay below
  direct/signed and without outer/`ms` input. Do not backfill legacy rows.
- New ask, reply, tell and yell rumors carry exactly one canonical
  `["ms", "0".."999"]` tag derived from the same instant as inner `created_at`.
  Missing tags mean zero for legacy events. Invalid or duplicate tags also mean
  zero with sanitized debug only. Do not interpret `ms` for message, nym,
  broadcast or caller-signed APIs. Prefer inner event time over outer transport
  time for logical ordering.
- `yell` accepts additive `createdAtMs`; legacy `createdAt` maps to milliseconds
  zero. Prepared replays reuse the original milliseconds. A legacy prepared
  inner without `ms` must remain replayable; when a timestamped prepared inner
  cannot be reconstructed without `createdAtMs`, fail with
  `CREATED_AT_MS_REQUIRED` rather than changing its ID.
- `PrivateMessenger` accepts optional synchronous `admitInboundPeer(message,
  context)`. It runs after decryption and lifecycle gates but before handlers,
  automatic replies, seed ingestion and inbox admission. Context contains type,
  channel, sender, code, bytes and now. `false` drops locally without NACK;
  errors, Promise or invalid results fail open and report while preserving
  delivery. Disabled by default. Direct typed events must invoke admission only
  once, not again through `onMessage`.
- Only ask, reply, tell and yell interpret exactly one `["D", key]` automatically.
  Keys are non-empty UTF-8 strings up to 256 bytes and fall back to latest-wins.
  Message/nym always pass `idempotencyKey: null` and retain arbitrary-kind tag
  semantics. Basic send methods accept `idempotencyKey`; broadcast/signed-event
  methods require the app to add D before hashing/signing. Coalescing is not an
  ingress rate limit or per-peer quota.
- `PRIVATE_MESSENGER_PAUSED` carries its stable code and a copied pauseReasons
  array. `QUEUE_CAPACITY_EXCEEDED` carries the queue kind (`inbox` or `seeds`)
  plus requiredBytes, usedBytes and maxBytes. Keep these additive diagnostics
  numeric/categorical and free of messages, ciphertext, filters or identities.
- Repeated `AbortError` callbacks are normal pause/teardown cancellation, not
  one failure per message. Report the first occurrence in a 30-second window as
  `PRIVATE_MESSENGER_CANCELLED` with copied pause reasons and the native error
  under `cause`, suppress duplicates, and include `suppressedCount` on the next
  report. Preserve all non-cancellation errors unchanged.
- The durable inbox starts capacity pressure at 70% of its effective limit and
  resumes at 50%. Emit one `PRIVATE_MESSENGER_CAPACITY_PRESSURE` per episode with
  used/high-water/resume/max bytes, aggregate type/age buckets and optional safe
  message-code counts; never evict pending rows or expose channel identities.
- `createCapacityEgress()` is a short-lived token for existing delivery work and
  covers ask/reply/tell/yell plus raw rumor/event broadcasts. It bypasses only
  `capacity`; any other pause still rejects the operation, and release expires
  the token. Session `enqueue({ allowCapacityEgress: true })` defaults to false,
  persists the opt-in across encrypted outbox reloads, and applies one token to
  every context event, file chunk and final event. Retries obtain a fresh token.
  Protocol control, presence and recovery traffic does not receive this bypass.
- Pending decryption admission is owned by `decryption-scheduler`: startup gate,
  250 ms channel quiet time, five-second maximum deferral, one overdue packet or
  at most four consecutive preferred records, and a task yield between records.
  Track setup, live/history processing (including deferred failures), publication
  and session foreground work. Never wait with the inbox tail, an IDB transaction
  or retry Web Lock held. Revalidate each packet under that lock and retain one
  fragment processor across scheduling boundaries. Gates control only replay;
  live ingestion and publication remain independent. Public messenger/session
  admission/priority methods retain intent before construction/peer preparation.
  Startup/key requests coalesce before snapshots; later requests aggregate one
  follow-up. No polling of failed packets, no automatic force or DB migration.
- Within one pending-decryption retry pass, one FIFO probe may represent all
  records with the same `(receiverPubkey, ownContentPubkey)` across channels.
  Skip the rest only after an exact `CONTENT_KEY_NOT_FOUND` with
  `hasOwnContentKey === false`; the skip is pass-local and removes nothing.
  `INVALID_MAC`, proof, parsing and operational errors never suppress a key
  group. `peerContentPubkey` alone must not define a group.
- Confirmed content-key announcements use rememberContentKeyEvent. Preserve
  timestamp/lowest-ID ordering and prevent stale query results from escaping to
  either the cache or its callers. Diagnostics contain only selected public
  coordinates, including an optional outer `created_at`, never ciphertext,
  scopes, payloads, keys or signers.

- `getCapacity()` and `evictionPolicy: 'reject'` belong to both queue
  implementations. Keep capacity error fields and non-eviction behavior in
  parity; do not retry a Web Storage quota failure that was configured to reject.
  `idb-queue.putBy` performs an atomic upsert through a declared unique,
  non-multiEntry index. `existingOnly` checkpoints must never recreate removed
  items. Preserve queue position on replacement, transactional byte accounting,
  capacity policy and reservation-token invalidation. Indexed methods are
  extensions beyond the common Web Storage queue API; keep parity tests scoped
  to that common API.
- `idb-queue.coalesceBy` has `keep: 'latest' | 'oldest'` with latest as default.
  Latest replaces an unreserved position and removes extra matches; oldest keeps
  the pending match and reports ignored. Both append only one successor when all
  matches are reserved. Stale items never replace newer ones. A reservation
  created with `nackCoalescingIndex` is deleted rather than requeued when a
  pending successor exists. Never modify or remove a valid reserved row.
- The default local recovery-seed queue serializes incoming and outgoing
  `enqueueSeed()` operations per PrivateMessenger. Treat a bounded
  `ConstraintError` as an idempotent duplicate: NYM rows remain first-write-wins,
  while router retries re-read the winner and merge first/last-seen timestamps.
  Other storage errors propagate, and external `seedStorage` adapters remain
  outside the local queue tail.
- Recovery storage mutations share one tail per event store. Existence checks
  use the immutable wrapper record ID mirrors without decrypting snapshots;
  `iterate`, `find` and other readers that need rows still decrypt normally.
  Session archival waits for foreground quiet for at most five seconds before
  executing one recovery batch, then re-evaluates. The journal and pending rows
  remain durable while archival is delayed.

- Rumors preserve an explicit author distinct from the transport sender. Keep
  `senderPubkey` and `provenance` outside the event through live and recovery
  paths; forwarded controls must not execute as direct sender commands.
- PrivateMessenger owns an isolated private-message session. Keep callback and
  fragment progress scoped by consumer and receiver, including shared DM keys.
- `messages()` / `nextMessage()` deliver `{ message, ack, nack }`. Persist before
  acknowledgment; cancellation releases reservations. Capacity pressure must
  not evict pending app messages or complete an unpersisted recovery interval.
- Desired watches and pause reasons are separate. Browser online clears only
  the network reason; it never undoes explicit unwatch or another pause.
- Persist the initial recovery interval before starting a watch. Empty successful
  scans advance recoveredThrough; live progress never clears pending ranges.
  First watches use the bounded recovery window, and crashes need no close hook.
  `deferColdRecovery` defaults to false for direct messenger construction and is
  enabled by the session coordinator. A deferred cold pass fetches only the
  recent `priorityTailSeconds` window from the newest pending range, then leaves
  older history pending. `prioritizeRange()` schedules the foreground recovery
  workflow immediately; live watches and local summaries never wait for it.

## Read admission

Event readers share per-connection admission. Reserve feed/reconnect history and
live slots atomically; network deadlines start after admission, separately from
queueTimeout. Release leases on every completion/cancellation path and preserve
partial relay outcomes. Snapshot bounds describe only the historical attempt;
they neither end live input nor prove complete persisted coverage. Keep live
buffers bounded and surface overflow explicitly, never as successful EOSE.

## Live coverage controls

Live readers use a hard-coded ten-minute opening/recovery overlap and per-relay
recovery cursors (including duplicates, capped at receipt time). Empty relays use
opening time; failed recovery never advances its pending baseline. Automatic
60-second `live-progress` controls follow earlier events through the same bounded
queues, with a per-attempt epoch. They describe client-observed continuous live
input, never historical completeness or disconnected periods. Stop timers on
close/cancellation/drain; do not emit while waiting for EOSE or recovery. Report
involuntary closes even without a remote error. Consumers must explicitly select
`type: 'event'` and tolerate unknown control types; test private-channel and
NIP-46 against the real pool with controlled transport and injected controls.

- Incomplete private-channel reads preserve per-relay outcomes, native errors and
  request metadata under `PRIVATE_CHANNEL_FETCH_INCOMPLETE`. Keep status-only
  failures visible even when AggregateError.errors is empty. Never attach event
  payloads/signers to diagnostics or relax recovery completeness for one healthy
  relay. Read elapsed time includes admission, not decryption or storage.

- Private-channel subscription error notifications retain the generator's relay
  URL and `private-channel.subscribe` operation. Do not mutate shared native
  transport errors; keep the original as cause and preserve message/code/category,
  close details and AggregateError children. Do not guess absent relay metadata.

## Private file channels

- The public `private-messenger/file` coordinator owns file transfer/recovery;
  callers provide resolved signers and persisted IRFS chunk adapters. All data,
  including thumbnails, uses `dm:media:<canonical root>`; requests use the parent
  conversation, compact replies use the file channel. Do not create permanent
  watched seeder channels per file or alter ordinary DM temporal recovery.
- Router 26300 uses `p`, never legacy `r`, for recipient routing; carrier 26400
  has no recipient tag. Inner control `r` and NIP-94 root `r` keep their meanings.
  Router `i` identifies the IRFS index; `c` identifies transport fragmentation.
- File seeders store durable per-recipient authorizations and serve local verified
  chunks as `irfsChunk_v1`; only file watchtowers retain ciphertext seeds (64 MiB
  FIFO). Explicit sharing timestamps bound grants; retries cannot renew them.
  Include both file DBs in identity maintenance; catalog entries never pin chunks.
  Completion depends on validated persisted chunks, never reply terminal markers.
- Parse NIP-94 root extensions by field name, not ordinal position. Only the root
  is fixed at tag[1]. Preserve ThumbHash Base64 and optional thumbnail SHA-256.

## Pluggable recovery persistence

- External seed/grant stores use semantic methods, never the IDB queue interface.
  Keep local queue indices, byte accounting and atomic upserts intact. External
  adapters are caller-owned; default stores are closed by their consumers.
- Event-store recovery records are immutable 30078 inners in self personal copies
  with empty content and unversioned d namespaces. Preserve ciphertext/tag order,
  validate snapshot hashes and escape original CRDT-like values. Revocations use
  private kind 5, not a custom state field. Never renew expiry on sync/retry.
- Batch recovery storage operations in bounded groups of at most 100. Use one
  type AND-filter plus coordinate OR-filters for existence, preserve input order,
  and still decode/validate every returned immutable snapshot. Keep serial
  fallbacks for external adapters without batched methods. Session archival must
  submit each publication's rows through one `putMany` call. `withPendingSeeds`
  merges pending rows into both `has` and `hasMany`, preserving input order and
  duplicates; expired rows are not present.
- Recovery paged reads pass the internal `recovery: true` hint so launchers may
  admit them as background; the hint may only lower priority and old launchers
  remain compatible. Development diagnostics report one sanitized
  `recovery-archive-result` per `putMany`, correlating publication ID and
  row/unique/existing/inserted/blocked/expired/stored/skipped counts without
  ciphertext or record payloads.
- Day candidates use D and literal '*', then exact snapshot overlap. Do not filter
  wrapper created_at as if it were the recovery time. No cross-snapshot hull merge.
- Keep sync transport seeds out of the event store being synchronized. Never
  automatically migrate unpublished local file seeds or pin roots with grants.
- The optional session coordinator is UI-independent; apps own presentation and
  account-state interpretation. Keep pending work encrypted and existing-only
  checkpoints cancellation-safe. File cache budgets count useful bytes, evict
  inactive roots and preserve active reservations/stream backpressure.

- Session `onSendError(error, { id, peer })` reports the owning outbox item,
  including failures of its context/file events. Preserve native diagnostics;
  do not persist errors or report inbox/download/deletion/cancelled work through
  this callback. Apps decide which user attempts and routes warrant feedback.

- Automatic NIP-65 sends retry a finite candidate snapshot in pairs per recipient,
  preserving the exact signed outer event except for the bounded 3560 age-auth
  refresh above. Configured `fallbackRelays`
  follow primary exhaustion by default and also support explicit per-call `relays`, channel
  `sendRelays` and channel/global `relays`, preserving explicit initial fanout and
  receiver sets. Automatic multi-recipient routing and explicit `relayToReceivers`
  maps use the same fallback policy. Maps keep precedence over fixed lists and
  do not trigger recipient discovery. Do not promote fallbacks through recovery mirrors.
- Private-channel publication passes local recipient/primary-route context to its
  injected sender. Retry each encrypted subset unchanged; never recreate wrappers
  or widen their recipients. Split replacement batches by the members they serve
  and require coverage of every member, even when some batches have ACKs. Exhaust
  remaining primary routes before configured fallbacks unless automatic routing
  opts into fallbackDelayMs. Preserve first-ACK latency
  within each batch and native errors in partially successful final reports.
- `fallbackRelays` defaults to `[]` on the messenger/session constructors. Validate,
  normalize, deduplicate and snapshot URLs. Receive routing unions fallbacks with
  both explicit and NIP-65-derived primaries from the start, including history and
  files; keep NIP-65 subscriptions active for automatic channels. Never add public
  recipient tags or rewrite relay-list metadata for this policy.
- Classify failures by native category and leading NIP prefix, never arbitrary
  prose. Invalid events, local signer/auth failures and unknown errors do not
  rotate relays. Confirm connectivity through `isOnline` before replacement;
  session failures with `retryWhenAvailable` stay pending and do not invoke
  `onSendError`. `retryWhenOnline` also owns a temporary shared `onOnline`
  subscription, released on cancel/close/unavailability. Retry only those waiting
  entries and never override signer availability; account recovery still uses
  `setAvailable(true)`.
- Publication relay health lives only in memory and is global to one
  `PrivateMessenger` instance (at most 256 relays). It never disables reads.
  `banned`, `blocked`, `restricted`, `auth-required` and `pow` open immediately;
  connection/transport/timeouts open after three consecutive failures. Cooldown
  starts at five minutes, doubles after failed half-open probes and caps at 30
  minutes. Mixed relay reports must exclude only refused routes while retrying
  eligible alternatives. When no route can serve a pending peer, return
  `RELAY_CIRCUIT_OPEN` with `retryAt` before preparing another envelope. Keep an
  open circuit as pending, never as publication or coverage success. Track relays
  already attempted per outer event separately and close clears all health.
- Aggregate native diagnostics from all attempts and retain the first-ACK path.
- Outbox cancellation and close abort fallback work for messages and file chunks.
  Shared publication diagnostics live in private-messenger/helpers/publication.js.

- Complete private-channel recovery uses `fetchHistory`: 16-event temporal pages,
  oldest leaves first, 16..256 for a dense second, at most 4 MiB per response.
  `satisfied` is saturation, never exhaustion. A dense/oversized response leaves
  the interval pending with `PRIVATE_CHANNEL_HISTORY_PAGE_LIMIT` inside
  `PRIVATE_CHANNEL_FETCH_INCOMPLETE`; never checkpoint an incomplete scan.
  Preserve one fragment processor per call and summary-only results. Recovery
  gates cover reads plus processing (two per messenger, one per relay per library
  instance) without blocking live watches. Keep the original `fetch` contract.
- Messenger recovery uses `fetchHistory`'s opt-in partial mode with an in-memory
  per-range/per-relay tracker: retry only pending subranges (3 partial, 6
  empty-EOSE, 10 all-failed attempts per relay), then accept coverage from EOSE
  relays and ask seeders for uncovered subranges plus the pre-oldest left edge.
  Never advance ranges, consume budgets or contact seeders while offline. Trackers
  are process-local and pruned on range completion, relay-set change, channel
  clear/stale cleanup and close. Permanent per-relay errors stop that relay
  without spending the range budget.
- Priority recovery is an in-memory, app-directed window: `unread-page` requires
  `since`, `tail` derives a bounded window. Fetch priority subranges before older
  history, order relays by recent EOSE/latency, hedge only the first priority page,
  and use seeders only as fallback with recent presence; a successful ask counts as
  coverage and probes never consume tier budgets. Keep presence payloads and
  persisted ranges unchanged. Deferred background probes use `lower`; app-directed
  probes remain `normal`. Missing-message reply packers inherit the ask priority,
  default to `lower`, and bulk-pace every class except `normal`.

- Share `parseRelayRetryAdvice` through the public relay export. Accept only
  temporal advice on leading rate-limited CLOSED/OK: canonical positive safe
  integer `params` milliseconds. The `@<Unix milliseconds>` syntax is internal-only
  and must never be accepted from or emitted to the public WebSocket wire. Convert
  relative advice to `retryAt` locally. Never derive origin, retry eligibility or
  routing from params; do not interpret legacy timing objects. Scope connection
  cooldowns by EVENT/AUTH/REQ/COUNT after correlating pending operations.
- Honor optional absolute/relative relay timing on rate-limited CLOSED/OK, bounded
  by a RelayPool-level `rateLimitCapMs` default of five minutes, without blocking
  CLOSE or sending cancelled work later. `getOptions()` returns a frozen runtime
  snapshot and `setOptions(partial)` performs validated, allowlisted partial
  updates. Lowering the cap clamps existing rate-limit deadlines; increasing it
  affects future responses. Preserve bounded retryAfterMs/retryAt through
  subscription diagnostics. One-shot `sendEvent`, `getEvents`,
  `getEventsGenerator` and `countEvents` automatically retry correlated
  rate-limited relay attempts. `rateLimitRetries` defaults to one and may be
  overridden per call; zero preserves the pre-retry behavior. Count the budget
  per relay and message type, with AUTH independent from the EVENT that requested
  it. Relay advice replaces local exponential backoff; without advice, retries
  back off through 1, 1.5, 2, 4, 8, 16 and 30 seconds and reset after same-type
  success. `maxRateLimitRetryWaitMs` defaults to 1500 and gates all automatic
  retries using the effective remaining wait, including concurrent per-type
  relay cooldowns; `null` disables that gate. A success
  resets only the local backoff; never clear an unexpired relay retryAt supplied
  by a concurrent response. Never extend the operation deadline. A first
  publication ACK aborts only scheduled retries;
  an in-flight attempt may finish. Bulk retries retain the active queue position.
  Expose only one terminal result per relay to callbacks, generators and
  aggregates. Intermediate attempts may use structured debug output containing
  only relay URL, operation, retry attempt/count, numeric deadlines and wait-gate
  values, never payloads, filters, event IDs or native reason text.
- RelayConnection keeps physical publication jobs separate from waiters. Jobs
  coalesce by event ID and pacing; each waiter retains its own cancellation,
  timeout, deadline, retry budget and retry signal. Same-pacing calls share one
  job. Interactive joins an existing interactive job or an active bulk job, but
  never a queued bulk job. Bulk prefers an interactive job, then an existing bulk
  job. A success from the same relay settles every sibling job for that event,
  including an unsent queued copy; in-flight bytes cannot be recalled, so late
  responses are ignored. A rejection applies only to jobs already awaiting that
  response. Separate jobs are not correlated by publication call, so cancelling
  one waiter or exhausting its retry budget must not fail an unrelated waiter.
  A waiter joining an already scheduled retry may share it with zero remaining
  retries; only later rate limits consume its observed budget. Never propagate
  success across relay connections. AUTH keeps separate outer retry loops while
  sharing an identical physical AUTH send.
- Reply packers cap UTF-8 JSONL at 128 KiB and 100 records, except one indivisible
  oversized record. They enable `useBulkPacing` by default. Stream outgoing
  fragments from prepared rows without a second Web Storage copy. Cleanup partial
  writes and failed tracking entries. An optional idempotency-key base derives a
  distinct `<base>:<index>` for every physical reply; never reuse one key across
  chunks.
- `useBulkPacing` is runtime-only. Each RelayConnection serializes bulk EVENT
  publications per relay, starts them at least one second apart, and applies
  exponential backoff from 1 to 30 seconds when no relay deadline exists. A
  relay-provided retryAt overrides that local backoff. Interactive publications
  bypass the bulk queue but still respect retryAt. Never place the flag on the
  event or persistence format.
- Live/feed generators retain their specialized reconnect and gap-recovery
  loops. Internal one-shot readers spawned by feed and reconnect recovery pass
  `rateLimitRetries: 0`; do not layer the generic retry budget onto live
  recovery or subscription overflow handling.
- Private-channel paged history and private-message fallback ownership pass
  `rateLimitRetries: 0`: their range recovery and relay routing own the
  rate-limit decision. Ephemeral one-shots retain the guarded default.

- Private-channel subscriptions expose a non-rejecting `done` result; private-message
  retires only the matching generation. Overflow retries await every affected
  channel's durable interruption callback before reopening one relay, preserving
  healthy subscriptions, fragment scope and cancellation. Readiness triggers paged
  gap recovery; live progress must never erase that interval. Keep bounded backoff,
  permanent-refusal handling and content-free buffer diagnostics.


## Public relay read diagnostics

- The relay export owns distinct retry/replacement predicates. Keep send routing
  behavior unchanged when sharing their implementation: policy refusals can
  select another relay without allowing repeated attempts on the same relay.
- `getLatestEventsByPubkey` preserves per-query `requests` reports for discovery,
  primary and fallback phases, plus immediate `onQueryResult` reports. Preserve
  native errors, retryAt/retryAfterMs and partial events; no event payloads in
  diagnostics. Cancellation must stop later routing passes.
- Shared NIP-65 discovery retains per-consumer cancellation and reporting.
  Exclusion sets scope shared requests. Failed/incomplete negative results must
  not enter the forty-minute cache; valid relay lists and complete empty EOSE
  reads retain normal caching. Never extend cooldown timestamps on report replay.
- Public exclusions apply to both event passes and to seed discovery through
  relayListOptions. Missing events do not turn a native refusal into success.

## Failure-aware live recovery

- Live retries use the public same-relay predicate plus explicit local admission
  recovery codes. Never retry validation, local authentication, policy refusals
  or unknown failures. Stop only the affected reader/relay; drain accepted items
  and finish naturally when all routes are terminal. Preserve readiness reports.
- Share bounded connectivity checks and one online wait per pool through
  `ReadRetry`. Cancellation is per consumer. Offline spends no backoff or read
  slots; use max(backoff deadline, retryAt) and reset only after EOSE and gap
  recovery succeed. Do not extend deadlines on online notifications.
- A failed gap retains its original baseline. Transient gaps retry; definitive
  gaps release the route while preserving accepted history/buffered live. No
  progress may certify that disconnected interval. Keep overflow/drain contracts.
- Reconnect gap fills in `RelayPool.#getLiveEventsGenerator` strip caller `limit`
  (including `limit: 0`) from `baseFilter`, page with a bounded 100-event limit
  and bisect saturated intervals chronologically (expanding 1-second leaves up to
  512) while holding the single history lease across pages. Reconnect gaps
  default to 20 s (validated and forwardable through `getEventsFeedGenerator`),
  with NIP-46 streams overriding `timeoutForReconnectGap` to 5 s; private-channel
  single-relay history reads use 10 s, and multi-relay `fetch()`/`subscribe()`
  use 30 s outer / 20 s post-first-EOSE.
- Timeouts retain native messages and category `timeout`. Internal connectivity
  hooks belong to controlled tests; ordinary relay failures keep original errors.

## Pause recovery and publication readiness

- `readStatus()`/`onStateChanged` expose copied `{ closed, paused, pauseReasons }`
  snapshots initially and on transitions; paused errors retain reason snapshots.
- Custom session `Messenger` factories must implement `readStatus()` and emit
  `options.onStateChanged` initially before resolving and on effective changes.
  Reject missing/malformed state, close rejected instances and fence callbacks.
  There is no polling compatibility for unobserved pauses; retain bounded retries
  for other transient availability failures without an active pause.
- Sessions park paused remote sends and wake on release independently of presence
  and historical completion. Keep personal saves/self-chat independent.
- Internally observed network/storage pauses own cancellable recovery jobs with
  1..30s exponential backoff and 20% jitter. Offline waits share onOnline and spend
  no step. Retryable watch setup failures recover their channel, not every writer.
- Explicit external pauses do not gain automatic recovery by name. Session inbox
  saves use `session-storage`, retry the actual reservation, and release after ACK.
  Account loss/close stop jobs and stale continuations. Unchanged channels, peers
  and availability must not recreate healthy watches.
- Pausing aborts watches and recovery controllers with `pausedError()`.
  Pause-induced cancellation preserves pending ranges but emits no `onError`, does
  not finalize coverage and does not start seeder asks.
- Detailed `onDebug` instrumentation reports relay interruption/recovery and
  completed recovery ranges with numeric queue/timing fields, never filters,
  payloads or channel/owner identities.

## Local messaging readiness

- Init/update/resume default to local readiness, including mandatory storage.
  `update(options, { waitForBackground: true })` and the analogous resume option
  await the initial shared background tasks, not an unbounded recovery loop.
  Supervise remote tasks per channel; retain original errors under cause and
  operation/phase diagnostics. Remote failures never restore an account pause.
  Bound subscription/presence setup independently of historical read admission;
  queued work belongs to configured channels and remains cancellable. Account-
  scoped signer adapters cache successful immutable identities, not permissions.
  Presence gets one setup slot independently of subscriptions, and yields before
  its next signer RPC during session foreground persistence/publication. Cancelling
  a waiting presence must release its admission and foreground observer.
  `onPreparedSeed` receives the signed publication and existing router/jsonl
  data. Direct messengers persist seeds; sessions commit the encrypted outbox
  checkpoint, then archive independently after the bounded foreground window.
  Pending rows participate in recovery reads. Replay the same signed fragments,
  except the bounded 3560 age-auth refresh, and bind them to the inner event,
  channel and recipients. Never remove an entry before archival and its writes.
- Sessions separate account generations from peer revisions and create one
  messenger. Prepare at most four peers, at most three without foreground demand;
  `preparePeer` prioritizes navigation/send/download. Deduplicate signer work,
  register channels incrementally and never prune still-preparing stored channels
  as part of incremental updates. Retention remains owned by maintenance.
- Concurrent private-message watches coalesce into one microtask-level
  subscription rebuild. Channel setup releases its admission once the real
  watch registers that intent; custom `Messenger` factories without the internal
  signal remain admitted until their own watch resolves, preserving the remote
  setup bound.
- Only actual account unavailability creates `signer`. Late local writes/resumes
  cannot release a newer pause. Unrelated preparation must not block local saves
  or ready conversations; removal/close cancels tasks and fences late signer results.

## Optional early send fallback

- `fallbackDelayMs: null` preserves sequential fallback. Only automatic NIP-65
  routing opts into a single absolute deadline per signed outer event; explicit
  routes/maps keep their fanout/policy. At most two fallback relays per subset
  start after confirmation of connectivity, or immediately on primary exhaustion.
- Concurrent lanes share coverage/tried sets and stop new work on first complete
  acceptance, cancellation or pause. Preserve original bytes/IDs/deletion keys,
  native reports, 30s deadlines, rate advice and recipient-subset coverage. Waiting
  three seconds is not failure; only actual eligible failures inform preferences.
- Send signals settle unfinished reports with their original reason, never a
  timeout, and release per-consumer waiters. Same-ID publishers share one wire
  operation; cancelling one must preserve others. Deferred cooldown sends are
  removed on last cancellation. Physical sockets and bridge APIs are unchanged.

- Optional session `attemptStartedAt` is monotonic and runtime-only. Include
  preparation in the fallback budget, reset retries/reloads and budget each upload
  chunk separately. Missing timestamps retain the publication-local delay.


## Expedited connectivity recovery

- Network monitor `expediteForMs` is opt-in, capped at 30s. Coalesce by realm/mode,
  probe every 5s between starts without overlap and honor the 2s minimum for new
  urgent subscriptions. Preserve ordinary backoff and native wake events.
- Sessions renew runtime urgency only for new remote intents/manual retry. One
  online-wait subscription covers pending network work; cancellation, saved ACK,
  unavailable account and close remove applicable demand. Self and restored work
  never renew it. Positive monitor confirmation skips the recovery job's next
  duplicate check; only automatic recovery may release its owned network pause.
- Diagnostic callbacks are optional, contain IDs/measures only, and are wired by
  development consumers. There is no relay-backoff, message-wire or bridge change.

## Independent send stages (0.11.27)

After durable admission, local and remote processors run independently for the
same immutable inner event. Only exact-envelope durability gates transmission.
Keep deliveryConfirmed separate from localSaved; normalize old saved statuses,
never infer ACK from local progress. Retain confirmed entries until local save,
archive and cleanup finish. localPersistence is a copied summary without errors.
Confirmed retries never republish or renew network urgency. Coalesce queued
existing-only writes without weakening their preparation barrier or cancellation.
Self entries are the sole pre-admission exception: they may start the serial
local processor alongside the encrypted checkpoint, but stay absent from
outbox snapshots and ineligible for saved status, publication or cleanup until
the checkpoint wins. Remote entries always retain checkpoint-first admission.

## Recovery publication diagnostics (0.11.28)

Seeder recovery asks use the same required-publication coverage as other private
messages. Failed asks retain a fixed `MESSAGE_NOT_PUBLISHED` code, sanitized
report/relay classifications, the logical ask event ID and channel/seeder/range
context. Keep native report causes non-enumerable for retry classification; never
put arbitrary relay messages, ciphertext or event payloads in diagnostics.
Traverse those retained causes when deciding transient versus permanent retry.
Do not advance recovered coverage or weaken first-ACK semantics when publication
confirmation is missing or incomplete.

## Non-seedable messages, priority lanes, and recoverable Web Locks

- `makeRouterEvent` and send APIs (`private-channel`, `private-message`,
  `private-messenger`, `createEventReplyPacker`) accept boolean `seedable = true`.
  `seedable: false` emits `['ns']` inside the encrypted `kind 26300` router and
  suppresses `onPreparedSeed` and `recoveryRelays` mirroring; `isRouterSeedable`
  treats absence or `['ns', '0']` as seedable and `['ns']` or `['ns', '1']` as
  non-seedable so both seeders and watchtowers skip `onSeedEvent` without
  needing recipient keys. `PrivateMessenger.recoveryMirrorRelays` also returns
  `[]` for explicit-relay channels (`!channel.usesNip65WatchRelays`) because
  seeders only watch the channel's configured relays.
- Ephemeral control codes (`seederPresence_8mj8`, `missingMessages_ask_8mj8`,
  `missingMessages_reply_8mj8`, `fileChunksRequest_p5cc`, `fileChunksReply_p5cc`)
  always send `seedable: false` and are defensively skipped on receive when
  decrypted even if a legacy/buggy peer omitted `['ns']`. Optional synchronous
  `resolveInboundSeedable` lets consumers apply the same defensive skip to their
  own control codes (fail-open with `onError` on invalid results/errors).
- All four inbound rumor paths (`watch()`, `recoverOffline`,
  `consumeMissingMessagesReply`, `retryPendingDecryptions`) route through one
  shared `dispatchInboundRumor(type, channelPubkey, message, { source })` so
  internal protocol controls (`seederPresence_8mj8`, `missingMessages_ask_8mj8`,
  `missingMessages_reply_8mj8`) are handled or filtered identically and never
  leak into the durable application inbox on recovery, seed-reply or deferred
  decryption paths; `enqueueRumor` also guards against direct `seederPresence_8mj8`
  yell admission.
- `nextMessage({ priorities })` and `messages({ priorities })` accept a non-empty
  subset of `['normal', 'lower', 'lowest']` (validated with
  `INVALID_DELIVERY_PRIORITIES`), and `supportsPriorityLanes` advertises this
  capability for concurrent priority drain lanes.
- `helpers/recoverable-lock.js` backs `storage-maintenance.js` and
  `file/helpers/catalog.js` with lease-based Web Locks (15s lease / 5s heartbeat)
  that wait with an `AbortSignal` bounded by `leaseUntil` and steal on expiry so
  a frozen background tab cannot deadlock initialization. `deleteDatabase` bounds
  `onblocked` waits (5s default) and reschedules retries instead of pinning the
  maintenance lock, and background `maintainPrivateMessengerStorage` skips when
  another active tab holds a valid lease.
