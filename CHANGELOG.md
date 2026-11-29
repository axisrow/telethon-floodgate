# Changelog

## Unreleased

- `history` has no sustained hour (tg_content_factory#1991). Every bucket
  inherits the limiter's sustained tier — 60 calls an hour, the
  username-resolve calibration of #26 — and at the calibrated 24/30s pace
  that is one minute of reads and 59 minutes of refusal per account: the
  consumer's collector ran 246-248 fetches an hour for four accounts and
  logged about 10,000 refusals an hour. The burst is the measured guard; the
  two deep floods on record were username resolves. Set a sustained pair on
  the category through `category_limits` to bring an hour back.
- Test comment: the `history` sustained-hour guard runs 75 windows of 30 s —
  37.5 simulated minutes, not the seventy-five its comment claimed.

## 0.1.12 (2026-11-28)

- Register the RPC dispatch boundary's dynamic tag for the forum-topics
  listing read (`rpc:GetForumTopicsRequest`, issue #40) in the calibrated
  `history` bucket. It fell through to the permissive `default` category
  with an unregistered-operation warning (`dialogs topics` in
  tg_content_factory, #1928) although the guard already classified it
  read-only. Unknown operations keep the warn-once permissive default.
- Transfers own two categories: `rpc_upload` → `upload`, `rpc_download` →
  `download` (tg_content_factory#1985). They used to land in `default` on
  purpose, but every bucket also carried the sustained tier that #26 made the
  limiter's default — 60 calls an hour, the username-resolve calibration — so
  an album's parts drained the very bucket that prices `users.getUsers` on the
  connect path: the sixth small photo of an album was refused, and for minutes
  the account could not connect at all. Both use `TRANSFER_SPEC`: 1000/60s
  (the burst transfers always had) and 10000/3600s — not a calibration, no
  transfer flood is on record; the hour admits one maximum-size legal upload
  (8192 parts of 512 KB) with a margin, because a refusal mid-file is a failed
  upload, not a slower one. Override with `category_limits`.
- `RateLimitSpec` carries its own sustained tier: `sustained_max_calls` and
  `sustained_window_sec`, defaulting to the limiter's values; both `None`
  turns the tier off for that bucket. A category whose burst is not the
  resolve calibration (for example `history`, 24/30s against 60 an hour) can
  now say so. Existing categories are unchanged. Peer specs validate the
  sustained pair — and the sustained window against the burst window —
  eagerly at gate construction, like their burst window: the lazy peer
  bucket must not surface a `ValueError` from inside `try_acquire`.
- RPC boundary: `messages.UploadMediaRequest` and the CDN leg of a download
  (`GetCdnFileHashesRequest`, `GetFileHashesRequest`, `ReuploadCdnFileRequest`,
  `GetWebFileRequest`) are classified. `UploadMediaRequest` used to warn
  `not registered` on the first album and failed closed under
  `strict_categories`. `GetWebFileRequest` and `ReuploadCdnFileRequest` are
  also listed in the guard's read-only names beside their download-leg
  siblings, so admissions and `rpc_read_only` flags report True for them.

## 0.1.11 (2026-11-22)

- CI: cache pip downloads across runs and install only the pytest stack in
  the test/contract jobs (`.[dev]` stays for lint). Same checks, shorter
  jobs — the Install step was ~2/3 of each job's wall time.
- `ResolveRateLimiter.restore_state` counts the downtime against a
  tightened budget (#38). The snapshot carried only the seconds left and
  the restore started that countdown over, so every restart during a
  `tighten` stretched it by the whole downtime (4 h plus a 1 h restart
  lasted 5 h), contrary to the docstring. `snapshot_state` now also stores
  the wall-clock deadline (`expires_at`); the restore keeps only the
  seconds still left, never more than the snapshot had, so a wall clock
  that stepped back cannot stretch it either. Snapshots without
  `expires_at` replay as before; older versions ignore the extra key.

## 0.1.10 (2026-11-17)

- Optional `gate_wait_max_sec` paces short category/peer deferrals before
  dispatch, preserving multi-prompt native conversation flows; default
  refusal behavior and quota values remain unchanged.

- Preserve single ownership of durable flood reporting through outer helpers:
  await `flood_reporting` and honor `flood_reported` before account-wide fallback.

- Classify the inner RPC of transparent query wrappers; disabling updates no
  longer exempts all application traffic. Keepalive and connection handshakes
  remain explicit infrastructure exceptions.
- Compose category, peer and consumer budgets with two-phase batch admission;
  local refusals spend no undispatched member slots. Category-exempt read RPCs
  still pass consumer budgets. New `RpcDispatchBudget` supports asynchronous
  process pacing while retaining Telethon's Future/list-of-Futures contract.
- Account for retry attempts and expose curated per-RPC result metadata before
  a completed Future is returned to its caller. Cancellation before admission
  sends nothing; uncertain writes are never replayed by the guard.
- Add non-claiming breaker `peek` and `release_probe`, aggregate gate
  `peek_batch`/`commit_batch`, and optional RPC/source/delivery fields on
  `FloodWaitInfo`. Existing limiter entry points remain compatible.
- `release_probe` re-arms a released trial on a full fresh cooldown: an
  already-expired deadline handed the very next caller an immediate trial,
  so an abort loop never actually backed off. Pinned by new breaker tests
  covering `peek` OPEN/half-open/live-probe and `release_probe` semantics.


## 0.1.9 (2026-11-17)

- RPC dispatch-boundary enforcement (#34): new `rpc_gate.py` — opt-in
  `attach_rpc_gate(client, gate, phone, ...)` wraps `MTProtoSender.send` on
  the client's main sender plus exported (`_borrow_exported_sender`) and CDN
  senders, so nested RPCs (cold-cache resolves inside `send_message`,
  mention-link fan-out), paginated writes, upload/download parts, native
  object and event-builder traffic, and each genuine retry attempt are
  charged against the shared gate before dispatch. Classification is by the
  actual TL RPC (`DEFAULT_RPC_OPERATIONS`): send family → `send` (+peer),
  `ResolveUsername` → no-op `rpc_resolve` (enforce username budgets via
  `admissions` hooks), transfers → `default` (never send/history quotas),
  read pages exempt (`wrap_messages_iterator` owns history), unknown RPCs →
  warn-once `rpc:<Name>` and fail-closed under `strict_categories`. Refusals
  raise `TelegramRpcDeferredError` (TelegramRateLimitedError subclass);
  structured metadata via `on_decision`/`on_flood` (+opt-in
  `flood_feedback` → `note_flood`). New registered tags `rpc_send`,
  `rpc_resolve`, `rpc_upload`, `rpc_download` keep strict mode working;
  existing categories unchanged. Offline contract tests drive real Telethon
  1.45 internals through a recording sender.

- `telegram_fetch_me` remapped `resolve` → `history` (follow-up to 0.1.8,
  tg_content_factory#1805): "resolve" is not a default-configured bucket
  (opt-in via `category_limits`; resolve ops are separately guarded by the
  consumer's `ResolveGuardMixin`), so consumers without it silently priced
  the tag at `default` again. `history` (24/30s calibrated) is configured
  everywhere. The registration test now also asserts the category is a
  real configured bucket via `snapshot()`.

## 0.1.8 (2026-11-14)

- Register the tg-agent transport adapter's raw tags in
  `_OPERATION_CATEGORIES` (tg_content_factory#1805): `telegram_fetch_me`
  → `resolve`, `telegram_invoke_request` → `history`. Both previously fell
  into the permissive `default` bucket (1000/min), where the sustained
  budget never applied — the hole that let the 2026-11-11 retry storm run
  unthrottled. Strict mode (#29) stays the safety net for any tag still
  unregistered; strict-mode fixtures moved to a genuinely absent tag.

## 0.1.7 (2026-11-11)

- Live harness (opt-in `tests_live/`) supports `REAL_TG_PROXY` (#31) —
  `scheme://[user:pass@]host:port` with schemes `socks4`/`socks5`/`http`,
  read by the `live_telegram` fixture and passed to `TelegramClient(proxy=…)`
  as Telethon's dict form (string proxy types, resolved via python-socks).
  Motivation: on a machine behind a TUN-mode VPN whose exit IP Telegram
  graylists, the MTProto transport handshake is refused at the edge and no
  live E2E could run at all — the proxy override steers the harness through
  a working route. Contract:
  - unset/empty → no proxy kwarg at all, the exact pre-#31 construction;
  - a set-but-unparseable value (bad scheme/host/port) or python-socks
    missing → loud `pytest.fail` naming `REAL_TG_PROXY`, never a silent
    direct fallback — Telethon alone would only warn ("proxy argument will
    be ignored") and quietly use the direct route, which is precisely the
    failure mode the override exists to escape;
  - the value is never echoed in error messages (same secret hygiene as the
    other `REAL_TG_*` variables: env only).
  - Dependency: new optional extra `telethon-floodgate[live]`
    (`python-socks[asyncio]>=2,<4`), documented in the live-test docs, not
    added to the base install. Library code (`src/telethon_floodgate/`)
    stays socket-free — no proxy parameters on any gate/limiter class.
- `TelegramRateLimitGate(strict_categories=True)` — opt-in fail-closed mode
  for unregistered operation tags (#29). An unknown tag at
  `gate.category_for(operation)` now raises the new
  `TelegramUnregisteredOperationError` — with the offending tag, the full
  registered categories/tags lists and the registration instructions —
  instead of silently degrading into the permissive 1000/min `default`
  bucket. That degradation is fail-open at exactly the wrong moment: in the
  11.11.2026 production incident two unregistered tags
  (`telegram_invoke_request`, `telegram_fetch_me`) bypassed the sustained
  send budget and a ~530 fails/hour retry storm ran the whole account pool
  into FloodWait. The warn-once log (#10) stays as the only guard for
  permissive mode but is no longer its last line of defence.
  - **Where strict raises, and why**: at the tag→category resolution point
    (`category_for`), at call time — not at construction, not inside
    `try_acquire`. The gate cannot enumerate the consumer's call-site tags
    itself, so startup validation would need a separate tag-manifest
    mechanism (issue variant 2 — not built); the resolution call is the
    first place a miss is knowable, and a configuration error should fail
    loudly on its first occurrence. `try_acquire` receives an
    already-resolved *category*, so its documented never-sleeps-never-raises
    contract is untouched; passing an unknown category literal there still
    falls back to the `default` bucket as before.
  - `TelegramUnregisteredOperationError` subclasses `ValueError`, NOT
    `TelegramRateLimitedError`: it is a configuration error, not a refusal —
    the shared "operation unavailable, move on" handler must never absorb it
    (the refusal hierarchy is unchanged).
  - The decorated-suffix rescue (`*_warm_dialog_cache` → `dialogs`,
    `*_stream_dialogs` → `dialog_sweep`) keeps resolving real registrations
    under strict mode; strict closes only the unknown-tag hole.
  - Default is unchanged: `strict_categories=False` keeps the #10 behavior —
    `default` bucket plus a warn-once log per tag. No default was loosened.
  - API note: `category_for` is now an instance method (it consults the
    gate's strict flag) instead of a `staticmethod`. The documented
    `gate.category_for(operation)` call form is unchanged; class-level calls
    `TelegramRateLimitGate.category_for(...)` must go through an instance
    (or the private module-level resolver).
- Version bump to 0.1.7 in `pyproject.toml` and `__init__.py`.

## 0.1.6 (2026-11-05)

- `try_acquire(..., slots=n)` with `n` above a bucket's `max_calls` (for
  example a 2-message album against the 1-slot `send:user` peer bucket, or
  `slots=2` in the 1-operation `dialogs` category) no longer raises
  `ValueError` — the documented "never sleeps, never raises" contract holds
  (#7). Such a request can never be admitted, so the offending bucket answers
  with a state-independent full-window cadence defer that repeats until the
  caller splits the request, and the refusal records nothing in any bucket
  (the two-phase peek/commit composition is unchanged). Satisfiable `slots`
  requests keep the atomic wait-for-the-whole-request semantics, the wider
  sustained tier still wins the combined defer, and `record_many` keeps
  rejecting oversized commits loudly — committing a reservation no window
  admitted is a programming error, not a rate event.

- `UsernameResolveRateLimitedError` and `UsernameResolveFloodWaitDeferredError`
  are now `TelegramRateLimitedError` subclasses instead of bare `RuntimeError`
  siblings (#11). Backwards compatible: existing `except UsernameResolve*`
  handlers keep working, historical message texts and attributes
  (`retry_after_sec`, `retry_after_seconds`, `next_available_at`,
  `run_after_with_buffer`, `wait_seconds`) are unchanged — and the shared
  consumer handler `except TelegramRateLimitedError: operation unavailable,
  move on` now covers resolve refusals too. `TelegramRateLimitedError` moved to
  a private `_errors` module to avoid a circular import; the public import
  paths (`rate_limit_gate`, package root) are re-exports and unchanged.
- `TelegramRateLimitGate.try_acquire(..., peer=...)` no longer records a
  phantom per-peer slot when the account-wide category refuses (#8): the
  peer+category composition is now two-phase — both windows are peeked
  without recording and committed only when both admit, so a deferral
  reserves nothing anywhere. Previously every category-refused retry burned a
  peer slot, shifting the real send by another peer window during adaptive
  backoff. Peer-first defer ordering (a peer refusal leaves the category
  untouched) and `slots=n` all-or-nothing semantics are unchanged;
  `ResolveRateLimiter` exposes the halves as `peek_many` / `record_many`.
- `scripts/calibrate_send_limits.py`: a point cut short by the
  `--max-messages`/`--max-seconds` budget no longer counts as a flood-free
  interval (#9) — with the old clean-filter (only `flooded`/`sent > 0`
  checked) the truncated last point could become `safe_interval` and the
  report would recommend `window_sec = interval × 1.25` for an interval
  validated by a single send. Points now carry a `truncated` flag in the
  report, budget-cut points stay out of the flood-free verdict, and when no
  interval held its full send count the recommendation names the budget (not
  floods) as the reason and advises against lowering the default. Note: with
  default budgets (50 messages vs 7×8 points) the final point is always
  budget-truncated — pass `--max-messages 56` if you want the full ladder
  measured.
- Unknown operation tags falling back to the `default` category now log one
  `logger.warning` per tag — on the first fallback only (#10). A new consumer
  tag (`telegram_send_poll`) or a typo (`telegram_send_mesage`) used to run
  through the permissive 1000/min default bucket with no signal at all; now
  the first call names the tag in the logs. The fallback itself is unchanged
  (still returns `default`), so behavior stays backward-compatible.
- `FloodCircuitBreaker.record_flood()` releases the half-open probe's claim
  when the trial settles as a flood (`record_success` already did, #6): the
  settled stamp no longer lingers in `_probe_in_flight` until the next grant
  happens to overwrite it. Closes the last path that leaves a claim behind
  after its trial has resolved. New regression tests pin the issue's
  cancellation trigger (a trial cancelled mid-await recovering through the
  one-cooldown self-heal from 0.1.5, #14) and the claim release; a trial
  dying on a non-flood error stays covered by the existing ghost-probe test.

- `ResolveRateLimiter` sustained tier is **on by default**: 60 calls / 3600s
  alongside the 20/60s burst. The tier that was opt-in never turned itself
  on, and a second deep FLOOD_WAIT (18h; tg_content_factory 2026-11-04) grew
  out of sustained volume exactly like the 13.8h one on 2026-10-06 (#26).
  The 0.1.x burst-only behaviour stays reachable via the explicit
  `sustained_max_calls=None, sustained_window_sec=None` pair.
- New `tighten(phone, *, factor, duration_sec)` (#26): after a Telegram-side
  signal (rate limit / flood) on a phone, callers halve that phone's
  effective sustained budget for a few hours instead of waiting the signal
  out at full quota — Telegram escalates in steps, and full-quota waits
  invite the next rung. Invalid arguments raise `ValueError`; without a
  sustained tier `tighten` is a no-op returning `None`.
- New `snapshot_state()` / `restore_state()` (#26): per-phone window contents
  as wall-clock stamps, so a restarted daemon carries its sustained volume
  across the restart (monotonic stamps die with the process; wall-clock ones
  replay against the next boot's clock). Merges into existing state.

## 0.1.5 (2026-10-24)

- `FloodCircuitBreaker.check()`: a HALF_OPEN-busy refusal (another coroutine's
  trial call still in flight) now reports an honest short retry hint
  (`HALF_OPEN_RETRY_HINT_SECONDS`, default 2.0, capped by `cooldown_seconds`)
  instead of the flat full cooldown — the in-flight trial typically resolves
  within seconds, and callers honoring `retry_after` used to idle out a
  suspension that was already lifting (#13).
- `FloodCircuitBreaker.check()` self-heals a wedged half-open probe (#14): a
  granted call that reports neither `record_flood()` nor `record_success()`
  (unexpected exception, cancellation, a wrapper bug) used to hold the
  (operation, phone) pair in HALF_OPEN forever — every later `check()` refused
  with a flat cooldown, and only `reset()` or a restart recovered it. A probe
  cannot legitimately outlive the suspension window that granted it, so
  `check()` now re-claims a trial still in flight longer than one cooldown.
  The exactly-once reporting contract (settle each granted trial with exactly
  one `record_flood`/`record_success`, ideally from a `finally` around the
  Telegram call) is documented on `_probe_in_flight`.
- `FloodCircuitBreaker` no longer depends on pybreaker (#15): the three-state
  machine (closed/open/half_open) is explicit — a fail counter and a deadline
  dict per (operation, phone) — with the same public API (`check` /
  `record_flood` / `record_success` / `reset`), thresholds and cooldown. This
  removes the pybreaker-shaped integration (the failure-counting probe trick,
  the listener bridge, the parallel `_open_until` bookkeeping) that was the
  hardest-to-follow part of the codebase; semantics proven in the telegram-mcp
  port (axisrow/telegram-mcp#28), including the #13 retry hint and the #14
  self-heal above. `pybreaker` is dropped from the dependencies — the package
  needs only telethon and pydantic.

## 0.1.4 (2026-10-07)

Review-driven correctness fixes; no API changes.

- `reset(category=...)` now honours its scope when no phone is given too: it
  clears only that category's peer buckets (it used to wipe every account's
  and every category's buckets — the opposite of what 0.1.3 documented), and
  unknown/no-op categories (`resolve`, `reaction`, typos) are a no-op instead
  of `KeyError` on the consumer's unblock path.
- `reset(phone, category="send_peer")` maps onto `send`: the category
  `TelegramPeerRateLimitedError` carries now clears the refusing bucket via
  the endorsed unblock call instead of silently matching nothing.
- Peer specs validate `window_sec` at gate construction (like category
  specs): a degenerate window raises there instead of from inside
  `try_acquire` mid-flight. Non-finite (NaN/inf) windows are rejected for
  burst and sustained windows alike — a NaN window silently disabled the
  limiter.
- `flood_wait_remaining_seconds` boundary note: a fractional remainder just
  above the transient threshold (the 60–61s band) classifies as blocking,
  consistent with the ≤60s policy (truncation used to call it transient).
- `FloodCircuitBreaker`: one cooldown per trip — `record_flood` no longer
  extends a running cooldown (late reports from calls already in flight keep
  the original trial time; a flood after the deadline expired starts a fresh
  cooldown), and `record_success` lifts a running suspension unconditionally:
  a stale mid-trial report can re-trip the breaker, and the trial's success
  must still close the pair.
- `ResolveRateLimiter.try_acquire_many` raises the same `ValueError` as the
  burst check when `slots` exceeds `sustained_max_calls` (it used to raise
  `IndexError` from an empty sustained window).
- `ResolveRateLimiter` rejects `window_sec <= 0` with `ValueError` — a
  non-positive window silently disabled the limiter.
- `flood_wait_remaining_seconds` ceils fractional remaining time: a flood
  expiring in 0.6s now classifies as transient (remaining=1) instead of
  collapsing to 0 — neither transient nor blocking.
- `run_with_flood_wait_retry` accumulates the per-retry cost (wait + buffer)
  against the transient budget, so total actual sleep can no longer exceed
  `transient_wait_budget_sec`.
- `handle_flood_wait` supports synchronous `report_flood` hooks (the result
  is awaited only when awaitable) — a sync hook used to crash flood handling
  with `TypeError`.
- README: `sleep=` is documented for the gate helpers that actually accept it
  (`acquire`, `wrap_messages_iterator`); the `run_with_flood_wait*` helpers
  always use `asyncio.sleep`.

## 0.1.3 (2026-10-07)

Adaptive flood backoff wired end-to-end, gate observability, jitter everywhere.

- `handle_flood_wait`, `run_with_flood_wait` and `run_with_flood_wait_retry`
  accept `gate=` (structural `FloodReportingGate` protocol, exported): every
  handled FLOOD_WAIT is reported to the gate via `note_flood(phone, seconds)`,
  closing the adaptive-backoff loop — the gate only needs to be passed once
  at the call site. `pool.report_flood` semantics unchanged; if you wired a
  manual `pool.report_flood` hook to call `note_flood`, REMOVE that hook when
  passing `gate=` — keeping both double-counts events. The gate reports are
  a no-op unless the gate was constructed with `flood_backoff=True`.
- All category and peer specs ship non-zero default defer jitter: every spec
  without an explicit `jitter_sec` derives 5% of its window (3s on 60s
  windows, 1.5s on history's 30s, 15s on channel_lifecycle's 300s) through
  the single limiter mechanism; the tight 1.1s user peer keeps a deliberate
  0.15s. Consumer overrides derive the same default unless they pass an
  explicit `jitter_sec` — `jitter_sec=0` disables. Starting ratio —
  recalibrate against production samples in one place.

- `TelegramRateLimitGate.note_flood(phone, seconds)` — opt-in per-gate
  adaptive backoff (`flood_backoff=True`): every reported FLOOD_WAIT **above
  the transient threshold (60s)** doubles the defers the gate hands out for
  that phone until the events decay (1h default window, cap 8x, both
  configurable; `flood_backoff_cap < 1` raises instead of silently
  disabling). Routine ≤60s pacing floods — the sweep protocol working as
  designed — do not escalate; `seconds=None` (severity unknown) counts
  conservatively. The multiplier scales category AND per-peer defers; zero
  defers stay zero — backoff slows callers, it invents no refusals.
  Consumers wire it from their own flood reporting (e.g. a
  `pool.report_flood` hook); the layers stay decoupled. Unlike the
  docker-telethon-plus throttler this was ported from, bucket waits are
  scaled too, not just inter-call gaps.
- `TelegramRateLimitGate.snapshot(phone)` — live per-account state:
  per-category usage and specs, per-peer buckets (incl. defer jitter), the
  current flood multiplier and events-in-window. Event-loop-affine; feed
  for dashboards/health endpoints.
- `TelegramRateLimitGate(jitter_func=...)` — deterministic jitter injection
  threading to every category and peer limiter (mirrors `time_func`).
- `acquire()` sleeps a flood-multiplied defer in ≤30s slices
  (`ACQUIRE_SLEEP_CAP_SEC`) and re-checks on every wake, so `reset()` keeps
  working as the unblock escape hatch during long backoffs.
- `reset()` scoping tightened: `reset(phone, category=...)` clears only that
  category's peer buckets, and a category-scoped reset no longer wipes
  per-phone flood events (they have no category dimension).
- `SEND_PEER_USER_SPEC` gains 0.15s defer jitter so retried sends around the
  calibrated 1/1.1s boundary do not fire metronome-precisely (same lockstep
  rationale as `ResolveRateLimiter`'s jitter).
- `ResolveRateLimiter.used(phone)` — burst-window usage for observability;
  read-only (an unknown phone seeds no window entry).

## 0.1.2 (2026-10-07)

Shared async pacing plus the opt-in live-testing harness.

- `TokenBucket`: smooth-refill outgoing cap extracted from tg_messenger,
  retaining its burst, rate opt-out, injectable time/sleep and fair wait queue
- `TelegramRateLimitGate.acquire`: wait and re-acquire one category slot after
  every deferral; cancellation propagates without a new reservation
- `TelegramRateLimitGate.wrap_messages_iterator`: gate actual Telethon history,
  search and ID-fetch page RPCs without modifying the shared client; no changes
  to category defaults, per-peer policy, or the existing retry/error APIs

## 0.1.1 (2026-10-07)

Opt-in live-testing harness + sustained-volume tier for `ResolveRateLimiter`.

- `ResolveRateLimiter` gains optional `sustained_max_calls` /
  `sustained_window_sec` (second sliding window, same deque math) — caps
  accumulated call volume, not just per-minute bursts. Recommended companion
  to the 20/60s burst: 60 calls / 3600s. Production incident
  (tg_content_factory 2026-10-06): a cold collect of 623 channels fired
  20 resolves/min — every 60s burst window green — for 20+ minutes until
  Telegram answered `FLOOD_WAIT_49613`; the burst window alone cannot see
  accumulated volume.
- Both windows are checked first; timestamps are recorded in both only when
  both admit the call — a deferred call burns no slots (unlike composing two
  separate limiter instances).
- Sustained tier is opt-in per instance (`None` = 0.1.x behaviour);
  validation: params must come in a pair, sustained window cannot be
  narrower than the burst window; `reset()` clears both windows.
- `tests_live/` outside `testpaths`: gated live tests (`RUN_FLOODGATE_LIVE_TG=1`
  + `REAL_TG_*` env) — read-only peer-key classification over real dialogs and
  a bounded send test proving the per-peer 1/s bucket paces Saved-Messages
  traffic with no FloodWaitError
- `scripts/calibrate_send_limits.py`: manual raw-boundary probe with fixed
  interval points, hard budgets and auto-stop on the first flood
- offline invariants in CI: marker registration, default-run exclusion,
  no-secret-literals audit, full gate-policy matrix
- live smoke checks surface short flood waits, measure send-start spacing,
  and skip cleanup after a flood; an offline regression covers variable
  response latency and immediate/mid-run floods without contacting Telegram
- empirical quota guardrails: `history` 24 requests / 30s, user-peer sends
  1 / 1.1s, and channel/chat peer sends 16 / 60s, each with documented
  evidence and a conservative margin

## 0.1.0 (2026-08-31)

Initial release — 1:1 extraction of the flood stack from the tg_content_factory
project, plus per-peer send limits.

- `TelegramRateLimitGate`: proactive per-(phone, category) sliding windows
  plus per-peer send buckets `(phone, category, peer)` — independent from the
  category budget, with `peer_key()` extraction from Telethon entities
  (`peer.py`) and `TelegramPeerRateLimitedError`
- `FloodCircuitBreaker`: pybreaker-based suspension per (operation, phone)
- `ResolveRateLimiter`: sliding-window limiter for `auth.resolveUsername`
- flood-wait helpers: `run_with_flood_wait`, `run_with_flood_wait_retry`,
  transient/blocking classification, sleep helpers, `FloodWaitInfo`
