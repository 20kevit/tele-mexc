# Trading Pipeline

From stored Telegram text to durable order state, executed on **Toobit Spot**.
Architecture context: `docs/architecture.md`; schema: `docs/data-model.md`.

> **Read this first.** The bot migrated from MEXC to Toobit Spot. The
> sections up to "Configuration values" describe the current behaviour. Later
> sections were written for MEXC. Their parsing, sizing, idempotency, intent
> states, pause and audit rules still apply. Their **MEXC CLI backend, native
> OCO exits and `/api/v3` endpoint details are historical**: Toobit has no
> OCO, and exits use path 1 below. Verified Toobit API facts are in
> `docs/exchanges/TOOBIT_SPOT_API.md`.

## Toobit: entry (unchanged)

- One fixed `order_quote_amount` per signal. The signal text never changes it.
- D3 (recovery trigger, kept from the repo): trigger = Entry −
  `entry_trigger_offset_ticks` × tickSize (default 3). The LIMIT BUY at Entry
  is submitted once the observed price is `>= trigger`. Stale prices
  (`entry_trigger_stale_threshold_s`) never arm it.
- Before any BUY, the 50/50 split is checked. Each tranche
  (protected qty × 50 %) must clear minNotional at its **TP price and at the SL
  price**. Protected qty is estimated as floor(quote / Entry) minus a base-asset fee
  of `exit_fee_rate_estimate`, floored to the step size. If either tranche is
  too small, the intent is rejected with "skipped before entry … TP1/TP2
  split … would be needed" and the owner is notified. The amount is never
  increased.
- Entry client order id: `tsi` + idempotency key prefix (deterministic per
  signal). A create that ends with 5xx or timeout is resolved by querying that
  id and is never resent.

## Toobit: exits (path 1)

Toobit Spot has no OCO and no stop or trigger order type. Exits are
implemented in `tg_signal_ingest/trading/exits.py` and integrated in
`TradeManager`:

1. **Protected qty** = `floor_to_step(executedQty − commission paid in the
   base asset, stepSize)`. It is recomputed from `account/trades`, so the real
   commission is used.
2. **TP1 / TP2**: the protected qty is split by
   `tp1_allocation_pct_of_acquired` (default 50). TP1 gets the floored half and
   TP2 gets the rest. Both are native GTC LIMIT SELLs placed in **one
   `batchOrders` call** (≤ 20 items) with client ids `x<hash>-tp1` /
   `x<hash>-tp2` (signal id + role).
3. **Stop-loss (bot-managed)**: the SL price is fixed at the signal SL and
   never moves. When a fresh price is `<= SL`, from a tick or from the
   periodic reconciliation's own price read, one durable sequence runs:
   - cancel both TPs;
   - re-query each TP's executedQty;
   - read the free base balance;
   - MARKET SELL `min(remaining, free)` (`-sl` client id);
   - verify that nothing sellable remains.

   It is retried with `stop_loss_retry_backoff_s`, up to
   `stop_loss_max_retries` per pass. After that, the plan is `sl_failed`, the
   owner is alerted, and reconciliation keeps retrying. Dust below
   minQty/minNotional is recorded as a residual.
4. **Partial entry**: the first fill already gets TPs. Later fills are added
   by re-placing TPs (`-tp1r1`, …). When the entry ends partially filled, the
   unfilled rest is cancelled and what filled is protected.
5. **TP fills while the SL runs**: re-querying executedQty after the cancel
   means a TP that filled during the cancel is never sold twice.

Trade states added for path 1: `exits_placing` (TPs not all confirmed;
new BUYs are blocked), `exits_active`, `sl_selling`, then `closed`. A
quantity too small for any exit order becomes `needs_reconciliation` with an
alert. Plan details are in the `exit_plans` table (migration 26).

### Reconciliation (D6)

At startup and every `recon_interval_s`, open orders, balances and order
history are compared with `exit_plans`:

| Found | Action |
| --- | --- |
| entry filled, no TPs | place them |
| TPs open, local state lost | adopt them by deterministic client id |
| one TP filled (also while down) | record it; keep the other |
| price at or below SL while down | run the SL sequence |
| SL sequence interrupted | resume it (never sells twice) |
| partial entry | cancel the unfilled rest, protect what filled |
| bot client id with no local trade | alert once and leave it untouched |
| balance below the expected qty | alert once and protect what is there |

Orders without a bot client id (placed by hand) are never adopted or
cancelled.

### Residual risks of path 1

- **No stop-loss while the bot is down.** The TPs rest on the exchange, but the
  SL exists only in the bot. A crash during a dump leaves the position
  unprotected on the downside until restart, when reconciliation sells at
  market.
- The SL is a MARKET SELL after a trigger seen by polling or WebSocket, so
  slippage can be large on thin books.
- Fill detection: REST polling (reconciliation and ticks) is primary.
  `trading/fills.py` and `exchange/toobit_stream.py` (user-data WebSocket)
  are implemented and tested, but are **not yet wired into `serve`**.

## Dry-run and live guard

- `EXCHANGE_MODE=dry_run` (default) wraps the Toobit adapter in
  `DryRunExchange` (`exchange/dry_run.py`):
  - prices, filters and the clock come from Toobit;
  - every create goes to `orderTest` when keys are set (a rejection fails the
    order exactly as live would);
  - fills, balances and cancels are simulated on the fake exchange;
  - the simulated state is saved in `data/dry_run_exchange.json`.

  Engine evidence labels these calls `dry-run POST /api/v1/spot/order`.
- `EXCHANGE=fake` uses only the offline fake exchange (no network).
- `EXCHANGE_MODE=live` additionally requires
  `TOOBIT_LIVE_TRADING=I_ACCEPT_REAL_ORDERS` and a passing LIVE GUARD
  (`trading/live_guard.py`). Its checks:
  - the confirmation value;
  - path-1 and reconciliation present;
  - keys set in the environment;
  - the 50/50 split viable on `live_check_symbols` at a conservative SL;
  - an `orderTest` preflight.

  Until it passes, `ToobitSpotAdapter.live_writes_enabled` stays false, and
  every create or cancel raises `AccidentalOrderRiskError` before a request
  is built. Check with `tg-ingest trading live-check --as-if-live`.

## Configuration values

Secrets come only from the environment. An `api_key`/`api_secret` in
`config.toml` is rejected.

| Name (env / toml) | Default | Status | Meaning |
| --- | --- | --- | --- |
| `EXCHANGE` / `[exchange] name` | `toobit` | DECIDED | `toobit` or `fake`. `mexc` is refused (retired) |
| `EXCHANGE_MODE` / `[exchange] mode` | `dry_run` | DECIDED | `dry_run` or `live`. The legacy `TRADING_MODE` stays rejected |
| `TOOBIT_LIVE_TRADING` (env only) | unset | DECIDED | must equal `I_ACCEPT_REAL_ORDERS` for live |
| `TOOBIT_API_KEY`, `TOOBIT_API_SECRET` (env only) | unset | DECIDED | read + spot trade. **Never withdrawal** |
| `TOOBIT_BASE_URL` / `[exchange] toobit_base_url` | `https://api.toobit.com` | CARRY-OVER | https only |
| `[exchange] toobit_recv_window_ms` | 5000 | DEFAULT | ≤ 60000 |
| `[exchange] toobit_timeout_s` | 10 | DEFAULT | per request, ≤ 60 |
| `[exchange] dry_run_quote_balance` | 1000 | DEFAULT | simulated USDT for dry-run |
| `[exchange] dry_run_state_file` | `dry_run_exchange.json` | DEFAULT | in `data_dir` |
| `[exchange] live_check_symbols` | BTC, ETH, SOL, XRP, DOGE (USDT) | DEFAULT | symbols for the startup split check |
| `TRADING_ORDER_QUOTE_AMOUNT` / `[trading] order_quote_amount` | 3 (placeholder) | DECIDED (config) | trade size. **3 makes every signal skip. Use about 12–15** |
| `[trading] tp1_allocation_pct_of_acquired` | 50 | DECIDED | TP1 share; TP2 gets the rest |
| `[trading] entry_trigger_offset_ticks` | 3 | DECIDED (D3 recovery) | Entry − N ticks trigger |
| `[trading] entry_trigger_stale_threshold_s` | 60 | CARRY-OVER | stale prices never arm the entry |
| `TRADING_EXIT_FEE_RATE_ESTIMATE` / `[trading] exit_fee_rate_estimate` | 0.001 | DEFAULT | pre-entry fee estimate (base-asset fee). Set it to your tier |
| `[trading] stop_loss_max_retries` | 3 | DEFAULT | SL sequence attempts per pass |
| `stop_loss_retry_backoff_s` (code) | 1, 2, 4, 8 s | DEFAULT | SL retry backoff (not yet a toml key) |
| `[trading] recon_interval_s` | 60 | DEFAULT | D6 periodic reconciliation, ≥ 5 |


## Audit note (2026-10-29)

See [independent audit](INDEPENDENT_AUDIT_2026-10-29.md) for evidence and limits.
OCO rows in `submitting`, `cancel_requested`, or
`unknown_requires_reconciliation` are not confirmed protection, even when an
older exchange order ID is present. They remain reconciliation-only for
placement purposes; this classification never authorizes resubmission. An
otherwise healthy sibling means partial, not full, protection.

## Non-negotiable behavior

- Spot **BUY only** for signals. SHORT/SELL is parsed for reporting and then
  rejected. Sell orders exist only for TP1/TP2/stop-loss exits.
- No Futures/Margin order execution, leverage, withdrawals, or unofficial
  endpoints. Futures/Perpetual signal text is ingested but never executed as a
  Futures/Margin order.
- One fixed owner-configured quote amount per BUY. Signal deposit/balance/
  leverage text is never used for sizing.
- One intent per Telegram message; conflicting edits cannot create a second.
- No blind retry after an uncertain submission.
- Historical, backfilled, and at/below-boundary messages never trade.

## Execution model

There is one execution behaviour: automatic MEXC Spot BUY on a valid signal.
There is no simulated, test-only, or live product mode and no per-signal
approval.

| Requirement | Behavior |
| --- | --- |
| Execution policy | Permanent automatic real Spot execution; no acknowledgement token, mode selector, or per-order approval |
| MEXC CLI backend | `[mexc_cli] enabled = true` and a healthy CLI profile are required for Spot writes |
| Sizing | One fixed `order_quote_amount` chosen by the owner; signal text never changes it |
| Submission boundary | Pause, emergency stop, Telegram/MEXC/channel readiness and reconciliation blockers are checked atomically with the `planned -> submitting` claim |

`control_setup.paused` is authoritative. `/pause` takes an exclusive kernel
`flock`, waits for any in-flight submission to finish, writes the pause state,
and only then acknowledges. `/resume` checks readiness again (including
emergency stop and unresolved reconciliation) and refuses to clear the pause
when any prerequisite is missing. The shared lock is
`<db_path>.submission.lock`; the kernel releases it on a crash.

`order_intents.mode` remains a historical database column. New intents are
written as `live`; legacy `sim`/`testonly` rows are never executable and are
rejected locally if a stale queue item tries to resume them.

## Execution backends (REST reads + CLI writes)

Two transports are used deliberately, not as competing integrations:

| Concern | Backend | Reason |
| --- | --- | --- |
| Exchange metadata, balances, single-order query and fills | REST `MexcSpotClient` | Spot v3 read and accounting implementation |
| Live BUY/SELL and OCO placement, cancellation | `@mexc-ai/cli` adapter | Live write backend |

The low-level REST `POST /api/v3/order/test` primitive remains available for
contract tests, but it is not a product mode and has no CLI command.

The CLI adapter (`mexc/cli.py`) is argv-only, bounded by a timeout, and never
starts a shell. It uses the CLI's own encrypted profile
(`~/.mexc/profiles`) and never receives `MEXC_API_KEY`/`MEXC_API_SECRET`.
Reads remain on REST so there is one market-data/account implementation.

`[mexc_cli]` in `config/config.toml`:

| Key | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | required for the automatic Spot pipeline; a missing binary fails closed |
| `binary` | auto | explicit path; else `MEXC_CLI_BINARY`, the known per-platform path, then `PATH` |
| `profile` | active profile | optional profile name passed as `--profile` |
| `timeout_s` | `5.0` | subprocess timeout in `(0, 60]` |
| `min_version` | `0.0.22` | minimum accepted CLI version |
| `confirm_noninteractive_writes` | `true` | arms the CLI `--yes`; explicit `false` keeps writes fail-closed |

Writes always pass `--no-retry`; the adapter never retries a placement. The
`clientOrderId` is reused verbatim. A CLI `duplicate` response means the earlier
attempt landed, so it becomes `unknown_requires_reconciliation` and is
reconciled, never resubmitted. A CLI write without explicit confirmation is
rejected locally and no request reaches the exchange.

Automatic execution is the product behaviour: the service cannot answer the
CLI's terminal prompt, so non-interactive writes are armed by default. Setting
`confirm_noninteractive_writes` to `false` is honored as a fail-closed override;
every write is then rejected locally. Leave it unset or set it to `true`.

### CLI credential profile (owner-only)

The CLI accepts the standard MEXC website-issued **Open API Access Key +
Secret Key** — the same key pair the REST client uses. “Open API” is the key
type; it is not a second kind of credential. The CLI stores that pair in its own
encrypted profile. This application never reads, copies, prints or replaces it.

In the owner's terminal (interactive prompt; do not put secrets in shell
history or process arguments):

```bash
mexc profile set <name>     # prompts for Access Key + Secret Key
mexc profile use <name>
mexc profile list           # no credentials needed
```

Grant Spot read + Spot trade only (no withdrawal). Preflight fails closed when
no profile exists, the configured profile is missing, no profile is active, or
the CLI profile reads a different Spot account than the REST key. The CLI's
write permission cannot be proven without placing an order; it is enforced by
MEXC at submission time and by the profile's key permissions.

`700001 API-key format invalid` is an exchange rejection of the stored Access
Key, not a CLI or server failure: the key was copied incompletely, is not the
active Open API key for that account, or has been deleted. Re-enter it with
`mexc profile set <name>` in the owner's terminal. `700007`/`401` are separate
permission failures and require the key's Spot permissions to be corrected.

## Configuration (`[trading]` in `config/config.toml`)

Environment overrides: `TRADING_ORDER_QUOTE_AMOUNT`,
`MEXC_CLI_BINARY`, `MEXC_CLI_PROFILE`.

| Key | Default | Validation / meaning |
| --- | --- | --- |
| `order_quote_amount` | `3.0` | positive finite per-order quote; 3 USDT default; precedence is env > owner Telegram menu (`control_settings.order_quote_amount`) > `[trading]` > default. A legacy `buy_quote_usd` value is read only when the canonical key is absent. |
| Order type | LIMIT only | `order_type_policy`, `TRADING_ORDER_TYPE_POLICY`, and MARKET execution are rejected |
| `balance_fee_buffer_pct` | `0.2` | `0 ≤ value ≤ 5`; pre-trade fee cover because the exact fee is only known after fills |
| `balance_max_age_s` | `5.0` | `(0, 300]`; rejects a stale account snapshot before submission |
| `recon_interval_s` | `60.0` | reconciliation period, minimum 5 s. 60 s is sized from the weight budget: each open trade costs two `GET /api/v3/order` calls (weight 2 each) per sweep, so 10 open trades cost ~0.67 weight/s at 60 s — far below the 60/10 s cap |
| `emergency_stop` | `false` | blocks new intents and pre-submit revalidation |
| `entry_trigger_offset_ticks` | `3` | integer ≥1; conditional LIMIT entry waits for price to cross `Entry - offset × tick_size`. Missing resolves to 3; it cannot disable conditional entry or fall back to direct entry |
| `entry_trigger_stale_threshold_s` | `60.0` | positive; a conditional-entry order is not triggered from an older price tick |
| `tp1_allocation_pct_of_acquired` | `50.0` | 0–100 of actual acquired quantity |
| `tp2_allocation_pct_of_remaining` | `100.0` | 0–100 of quantity left after TP1 |
| `signal_validity_s` | `43200` (12 h) | `1800 ≤ value ≤ 604800`; how long a signal stays actionable. Owner-editable from Telegram (`/validity <hours>`, stored in `control_settings.signal_validity_hours`). Distinct from an accepted order's lifetime |
| `stop_loss_max_retries` | `3` | legacy key retained for compatibility; the OCO retry budget is the fixed owner-agreed schedule (1 attempt + 8 retries, see below) |
| `stop_loss_trigger_offset_ticks` | `0` | deprecated compatibility key; only `0` is accepted. The Stop-Loss activation trigger is exactly the configured exit price |
| `monitor_poll_interval_s` | `2.0` | positive |
| `monitor_max_retries` | `5` | integer ≥1 |
| `monitor_backoff_base_s` | `1.0` | positive |

Legacy `mode`, `live_enabled_token`, `max_quote_per_order`, daily/open-order
caps, signal-age/price-deviation caps, `allowed_symbols`, and `allowlist_mode`
are rejected at load time. They are not silently ignored because that would
change financial behaviour.

### Retained safety parameters

| Setting | Why it is retained |
| --- | --- |
| `balance_fee_buffer_pct` | The exact exchange fee is only visible after fills; the pre-trade requirement adds a small documented buffer so the quote/base balance is sufficient. |
| `balance_max_age_s` | Prevents a decision based on a stale account snapshot. It is a freshness check, not portfolio polling. |
| `entry_trigger_stale_threshold_s` | Prevents a conditional entry from triggering on an old market tick. |
| `entry_trigger_offset_ticks` | Conditional-entry trigger distance; default exactly 3 ticks, still owner-adjustable. |
| `stop_loss_trigger_offset_ticks` | Retained only as a zero-valued compatibility key; no Stop-Loss tick offset is applied. |


There is no daily-order cap, open-order cap, signal-age limit, price-deviation
threshold, or symbol allowlist. MEXC market metadata and order filters remain
enforced. The historical `trading_daily_spend` table is retained for compatibility but is no longer written or read.

## Parsing and executable signals

`trading/parser.py` is the only production parser.

Only a new channel post can produce an entry. The parser returns `signal` only
for the ordered TOOBIT `.P(15)` template: printed signal number, date and time,
starred LONG/SHORT, symbol, Entry, Stop Loss and TP1 through TP4. Prices are
single `Decimal` values. LONG maps to `buy`; SHORT maps to `sell` and is refused
before ticker or metadata queries. Optional footer fields do not affect sizing.
All other input (including CANCEL, follow-ups and incomplete posts) is
`additional`. In the existing database/event schema these two kinds use `alert`
and `info`, respectively. The printed number is not the database signal ID.

Edits and deletes remain archived but cannot create, supersede or cancel a
trading signal or order. Replaying a queued original whose archive row has
since been edited does not trade the edited content.

## Risk and sizing

`trading/risk.py` rejects:

- emergency stop;
- non-`signal` kinds;
- missing/ambiguous direction;
- any action other than BUY;
- missing symbol, non-positive entry/stop, inverted entry range;
- missing fixed quote amount;
- unsupported symbol/order type, precision, min/max notional.

Order type is always LIMIT; the parser does not accept MARKET instructions.

Quantity is `order_quote_amount / price`, then quantized **down** to the symbol
lot step and validated against `exchangeInfo` minimum/maximum and price guards.
The engine re-validates immediately before submission.

## Replay boundary and idempotency

The activation boundary is persisted **per channel** in
`app_state['trading.activation_boundary.channel.<channel_id>']`. The legacy
global `trading.activation_boundary_message_id` key is retained only as a
read-only compatibility fallback for the first start after an upgrade; every
start rewrites the channel-scoped key.

At each `serve` start, **before live handlers are registered**, the service:

1. asks Telegram for the channel's newest visible message id;
2. reads the newest already-stored message id for the same channel;
3. persists `max(existing boundary, Telegram latest, stored latest)`.

The boundary is forward-only. If Telegram's newest id cannot be established
(network error, unreadable client, persistence error), the boundary is left
unarmed and new entries fail closed; ingestion may continue for observation and
audit only.

Always:

- a message at or below its channel boundary is rejected as historical;
- `source='backfill'` and `source='recovery'` rows are non-tradeable regardless
  of their message id;
- a message delivered live after the snapshot, including while the recovery
  sweep is running, remains above the boundary and can trade;
- a duplicate Telegram update and an edit of a historical message cannot create
  a new intent.

The persisted boundary can therefore be lower than the newest recovered/backfill
row. That is intentional: source is the primary guard for downtime traffic, and
the per-channel boundary protects against identity/replay confusion and delayed
delivery.

Restart behavior distinguishes lifecycle recovery from stale work:

- existing open entries, fills, cancellation requests, and OCO exits are
  reconciled read-only;
- an `unknown_requires_reconciliation` or `submitting` intent is queried, never
  resubmitted;
- a `planned` intent whose message is at/below its channel boundary (i.e. it
  predates this start) is canceled locally, releases its reservation, and is
  reported to both owners — it is never submitted after downtime;
- conditional-entry trades created after the current start resume only through
  a live, fresh market tick.

Idempotency:

```
sha256(f"{channel_id}:{message_id}:{action}:{symbol}")
client_order_id = "tsi" + key[:28]
intent_id       = "intent-" + client_order_id
```

A same-version duplicate delivery cannot resubmit a terminal intent. An edit
never reaches intent creation and leaves the original signal status unchanged.

Terminal `rejected`/`failed` intent transitions update an active
(`parsed`/`validated`/`planned`) signal to `rejected` in the same transaction.
They never overwrite `superseded`, `canceled`, or `deleted` signals.

## MEXC rate limits and market polling

Official Spot v3 limits (verified 2026-10-27):

| Bucket | Official limit |
| --- | --- |
| IP weight | `300` per `10 s` |
| UID weight | `500` per `10 s` |
| Order + cancel | `12` requests per second, shared UID bucket |

Endpoint weights used by this service:

| Endpoint | Weight |
| --- | --- |
| `GET /api/v3/ticker/price` | `10` (IP) |
| `GET /api/v3/exchangeInfo` | `25` (IP) |
| `GET /api/v3/account` | `10` (IP) |
| `GET /api/v3/myTrades` | `10` (IP) |
| `GET /api/v3/openOrders` | `3` (IP) |
| `GET /api/v3/order` | `2` (IP) |
| `GET /api/v3/depth` | `3` (IP) |
| `GET /api/v3/ping`, `/time` | `1` (IP) |
| `POST /api/v3/order/test` | `1` (IP) |
| `POST`/`DELETE /api/v3/order` | shared order bucket |

Unknown endpoints are charged a conservative default weight of `25`.

Local protection:

- Configured caps are `max_ip_weight_per_10s=60` and
  `max_uid_weight_per_10s=100` by default; these are deliberately far below the
  official limits, not additional trading limits. Both are configurable in
  `config.toml` (`max_ip_weight_per_10s`, `max_uid_weight_per_10s`) within
  validated bounds `[1, 300]` / `[1, 500]`.
- The historical value 60 was an internal safety margin, never a measured MEXC
  hard limit; raising it is an explicit operator decision.
- Gate waits are measured: each acquisition returns its wait, waits ≥1 s are
  logged as `MEXC rate gate deferred ...`, the wait is persisted in
  `exchange_operations.rate_limit_wait_ms`, and `client.rate_stats()` exposes
  requests / waiting requests / total and maximum wait.
- `serve`, the `trading` CLI, and other local processes share file-backed
  sliding-window ledgers: `data/mexc-rate-limit-ip.json`,
  `data/mexc-rate-limit-uid.json`, and `data/mexc-rate-limit-order.json`.
  Do not delete these files while a process is running.
- Signed requests are timestamped only after any `Retry-After` backoff and the
  shared rate gate have completed. The gate can legitimately wait a full
  `10 s` window; stamping before that wait would exceed `recvWindow` and produce
  `700003` even with a correctly synchronized host clock.
- Live CLI writes acquire the shared order bucket before invoking the MEXC CLI.
  The external CLI's internal requests cannot be observed by this limiter; that
  residual gap is documented in `docs/exchanges/MEXC_SPOT_INTEGRATION.md`.

Server-clock synchronization and timestamp policy:

- Official MEXC rule (verified): a signed request is accepted when
  `timestamp < serverTime + 1000` and `serverTime - timestamp <= recvWindow`;
  `recvWindow` defaults to `5000 ms` and may not exceed `60000 ms`.
- A `ServerClock` anchors `GET /api/v3/time` to the process monotonic clock,
  samples three observations, keeps the lowest-RTT anchor, and uses the
  **median offset** of the low-RTT samples (half-RTT compensation). The
  result is `server_time_at_anchor + monotonic_elapsed`; a wall-clock jump
  after the anchor cannot move the signed time.
- Samples whose RTT exceeds `max_rtt_ms` are excluded from the offset
  calculation. Samples whose offset differs from the round median by more
  than `max_offset_deviation_ms` are treated as outliers and dropped, and the
  final offset is clamped to `±max_offset_ms` so one bogus `serverTime`
  cannot move the clock by hours.
- Signed, read-only requests (`account`, `myTrades`, `openOrders`, `order`)
  may refresh the clock and retry **once** after `700003`/`10073`. Writes are
  never retried automatically; an ambiguous write outcome is reconciled, not
  resent.
- Signed writes refuse to leave the process without a recent, low-RTT sample
  (`MexcClockUnavailable`). No order reaches the exchange on this path, so it
  is treated as a safe local rejection, never an uncertain submission.
- Production (`build_mexc_client` with no injected `clock`) uses the RTT-aware
  `ServerClock` with defaults: `sample_count=3`, `min_samples_for_write=2`,
  `max_rtt_ms=1500`, `read_max_age_s=30`, `write_max_age_s=10`,
  `max_offset_deviation_ms=5000`, `max_offset_ms=300000`. Refreshes are
  debounced by `min_refresh_interval_s=1`, serialized by a lock, and happen
  lazily when the anchor is older than `read_max_age_s` or immediately before
  a signed write; the timestamp is stamped after any rate-gate wait.
- Tests that inject `clock=lambda: ...` keep the legacy path exactly: no
  server-time sampling, no retry, unchanged timestamps.
- CLI writes (`HybridMexcClient`) are performed by an external process and
  cannot use this client's timestamp; their outcomes remain reconcile-only,
  exactly as before.

Market polling:

- `GET /api/v3/ticker/price` without a symbol returns all tickers for one
  weight-`10` request. The monitor uses that batch path, so the number of open
  symbols does not multiply requests.
- At `monitor_poll_interval_s=2.0`, one batch every 2 s is `0.5 req/s`, or
  `50 weight/10 s` — below the configured `60` cap. Larger symbol sets add no
  requests. The shared gate throttles intervals that would exceed the cap.
- HTTP `429`/`418` responses stop the affected feed and honor `Retry-After`
  with bounded jitter. The polling feed does not retry orders; it only reads
  prices. Order submission remains governed by the no-retry
  `unknown_requires_reconciliation` path.

## Technical reservation ledger

Intent creation and its reservation are one atomic transaction. The reserved
amount is:

```
quote_amount * (1 + balance_fee_buffer_pct / 100)
```

`trading_budget_ledger` is **not a portfolio budget** and has no configurable
spending cap. It prevents duplicate reservations and keeps concurrent intent
creation coherent. States:

| State | Effect |
| --- | --- |
| `reserved` | Active technical reservation |
| `uncertain` | Frozen until reconciliation; never auto-released |
| `settled` | Reservation replaced by actual spend and fees |
| `released` | Rejected/failed/never-sent intent; no active reservation |

- Filled: settle actual `cumulativeQuoteQty` (or fill totals), plus real fees;
  when fees are not yet visible, the configured buffer is retained.
- Canceled: retain actual partial spend and fees.
- Rejected/failed/canceled-locally: release.
- Restart never resets the ledger.

## Same-symbol entry rule

There is exactly one cross-trade entry restriction. Before a BUY is submitted for
a symbol, the engine queries MEXC's actual open orders for that symbol. A new BUY
is permitted only when the exchange confirms there are no open orders for that
same symbol. This includes bot entry/exit orders, OCO legs, manual orders, and
third-party orders.

Any open order for the same symbol blocks only that symbol. An unresolved or
unprotected order on another symbol never blocks a new entry. If the exchange
query fails, times out, or is incomplete, the BUY for that symbol fails closed.
The check and the submission are serialized by a per-symbol lock so concurrent
same-symbol signals cannot both observe an empty book.

Historical trade states (`needs_reconciliation`, `oco_submitting`,
`unknown_requires_reconciliation`) are tracked per order/trade and are not a
global submission gate. They still prevent blind retries of the same uncertain
order.

## Open-order inspection

`tg-ingest trading cleanup-open-orders` inspects and values open orders and
records an audit event. Small notional does not authorize cancellation; manual
orders and protective OCO legs are never canceled or modified by this command.
The legacy `--apply` option is retained for compatibility but cannot enable
cancellation. An existing historical completion marker causes an early return.

## Execution

Flow: reservation ensure → fresh balance preflight → `submitting` → exchange →
`submitted`/uncertain/rejected → reconciliation. Pause/readiness are checked in
the same transaction as `planned → submitting`.

Live balance preflight:

- Fetch the account snapshot on every submission.
- Reject if older than `balance_max_age_s`, if `canTrade` is false, or if the
  asset is missing.
- Required = order notional × fee factor (BUY) or base quantity × fee factor
  (SELL).
- Subtract outstanding local open intents for the same symbol; the remaining
  free amount must cover the fee-inclusive requirement. No percentage of the
  account is reserved.
- A timestamp rejection (`700003`/`10073`) on the read-only account query is
  retried once with a fresh signature. A second failure rejects before any
  order call; other balance errors are never retried.
- Any failure rejects before an exchange call.

Intent states (DB check constraint): `planned`, `submitting`, `submitted`,
`reconciling`, `open`, `filled`, `canceled`, `failed`, `rejected`,
`unknown_requires_reconciliation`, `canceled_local`.

### Entry fills and native OCO exits (historical, MEXC)

> Not used on Toobit. Path 1 above replaces it.

The current live backend (`HybridMexcClient`) reports
`supports_attached_protection = False`: entries are not sent with attached
take-profit/stop-loss triggers. Once an incremental acquired quantity is
confirmed and its fill history is synchronized, `TradeManager._place_oco_exits()`
creates a durable **fill tranche** and places two native MEXC OCO SELL orders
for that tranche. This can happen on the acknowledgement callback for an
already-partial entry; the unfilled entry remainder may still be working:

- OCO 1: `tp1_allocation_pct` (default 50%) of this tranche at TP1, with a
  stop-limit leg whose *execution price* and *activation trigger* are both
  exactly the configured stop-loss. No tick offset is applied.
- OCO 2: the remaining allocation of this tranche at TP2, with the same exact
  Stop-Loss trigger and execution price.
- Each OCO is one exchange order with two linked legs; when one leg activates,
  the exchange cancels only its own linked sibling. TP1 and TP2 are separate OCO
  parents, and OCOs belonging to different fill tranches are never siblings.
- Every later incremental Entry fill creates another tranche with its own TP1
  and TP2 OCO orders. The bot does not edit or cancel/replace an already-active
  OCO. Fills discovered together in one fresh reconciliation snapshot may be
  combined into one tranche; the durable pair of pending order rows is written
  atomically before either exchange submission.
- Tranche identity is persisted in the existing `trade_orders.oco_group_id`
  field; the aggregate `oco_groups` record remains one per trade. Stable,
  tranche-specific client IDs prevent duplicate submissions after restarts.
- The activation trigger and the stop-limit execution price are distinct
  exchange fields (`triggerPrice` / `triggerLimitPrice` on `spot.trade.place-oco`),
  but both are set to the configured stop-loss price.

Protection is reported as active only after every required leg has an exchange
identifier. The states are:

| Trade state | Meaning |
| --- | --- |
| `oco_submitting` | at least one leg's outcome is uncertain; reconcile, never resubmit |
| `oco_partial` | one leg confirmed, the other uncertain or failed; position is only partly protected |
| `oco_active` | all required OCO legs confirmed by the exchange |
| `unprotected_critical` | position owns base quantity but no exit leg is exchange-confirmed; new BUYs are globally blocked until coverage is verified |
| `needs_reconciliation` | no leg could be confirmed, or the exit ladder/allocation is invalid |

While either OCO leg is live or uncertain, local TP1/TP2/SL ticks are
suppressed so the same position cannot be sold twice. A partially confirmed
position is reported honestly and its missing leg is recovered on a later
sweep; a confirmed leg is never resubmitted. An uncertain submission is
queried by `clientOrderId`/exchange id and is never replaced with a new order
until its state is resolved.

The older `order_protection` attached-order path remains in the code for
backends that advertise support, but the current hybrid backend does not use
it. Its verification table (`unverified` → `active` only after an exchange echo)
applies only to that path.

## Reconciliation

`reconcile_pending()` selects live intents in non-terminal/open states or with
`fill_sync_required = 1`. All scheduled and lifecycle entry-intent reads pass
through `reconcile_intent_if_due()`; TradeManager must not call the raw
`reconcile_intent()` in a recurring sweep.

Eligibility and persisted retry timing:

- `planned` is not an exchange order and is never queried.
- `submitting` is not queried while its POST is in flight. The process keeps an
  in-memory in-flight marker from before `place_order` through durable response
  handling and inline reconciliation. After a process crash, a stale claim is
  eligible only after the configured transport timeout bound (minimum 15 s)
  plus a 5 s margin. An unparseable claim timestamp fails closed.
- Consecutive `not_found` results back off at 60, 120, 240, ... seconds, capped
  at 15 minutes. Consecutive `ambiguous` results back off at 5, 10, 20, ...
  seconds, capped at 60 seconds. A successful `consistent`/`resolved` query is
  coalesced for 5 seconds to prevent duplicate reads from lifecycle and periodic
  callers. The outcome and timestamp are persisted in `reconciliation_results`.
- A skipped read may reuse a recent successful snapshot only when the intent
  still has a durable exchange order ID, the client order ID and exchange status
  match the recorded result, the status maps back to the current local state,
  and no terminal fill synchronization is pending.
- The one immediate reconciliation after an actual entry-cancel request may
  bypass only the 5 s successful-query coalescing window. It never bypasses
  `not_found` or `ambiguous` backoff. If the latest result is still uncertain,
  cancelling the entry remainder is deferred until the next eligible read;
  repeated `not_found` can therefore delay TP settlement up to the 15 min cap.
  This is fail-closed: the bot does not cancel an order whose current exchange
  state it cannot verify.
- The in-flight marker described here is specific to entry-intent submissions.
  OCO/SELL trade-order submission and cancellation use their own reconciliation
  lifecycle and do not inherit this entry-intent guard.

| Exchange result | Local effect |
| --- | --- |
| `NEW` / `PARTIALLY_FILLED` | `open` |
| `FILLED` | `filled`; terminal fill sync requested |
| `CANCELED` / `PARTIALLY_CANCELED` | `canceled`; partial spend retained |
| Unknown status | State unchanged, outcome `ambiguous` |
| Network/5xx/malformed query | Outcome `ambiguous`; state unchanged |
| `-2011` / `-2013` on a query or cancel | Non-terminal intent becomes/stays `unknown_requires_reconciliation`; never terminalized, never retried |
| `-2011` / `-2013` on a create order | Submission outcome is ambiguous: stays `unknown_requires_reconciliation` and is only reconciled read-only. It is never converted into a definitive rejection and never resent |

Fills are read from `myTrades` and inserted idempotently by
`(exchange_order_id, exchange_trade_id)`. If persisted quantity is below the
exchange's executed quantity, `fill_sync_required` stays set and later sweeps
retry. A terminal order is never un-filled by a contradictory exchange report;
the discrepancy is recorded.

`trading reconcile` and the `live` background worker use the same path.
Telegram cancel/delete messages do not request exchange cancellations.

## Audit journal

Every trading and exchange event is written to `audit_events` before or inside
the same transaction as the state change it describes. Rows carry
`event_id`, `event_type` (`category.event`), `severity`, `occurred_at_utc`,
`recorded_at_utc`, correlation/causation ids, optional `trade_id`/`intent_id`/
`order_id`/`exchange_order_id`, `symbol`, `reason_code`, `outcome`,
`source_ref`, `evidence_source`, `evidence_limitations`, `payload_json`, and a
bounded, redacted `detail`. `secrets_redacted` is always set; the redaction
layer masks bot tokens, bearer credentials, API keys, secrets, and long blobs.

- Legacy audit rows use `INSERT OR IGNORE` plus `dedupe_key` for compatibility.
  Domain rows (`event_class='domain'`) use the exact `event_id` as their sole
  idempotency key, carry `aggregate_type`/`aggregate_id`/`audience_json`, and
  are protected by UPDATE/DELETE triggers. Reusing an event id with a different
  immutable envelope is rejected; distinct events are never content-collapsed.
- `event` keeps the legacy human-readable name; `event_type` is the stable
  machine key (`mexc_request.place_order`, `trade.closed`, `reconcile.outcome`,
  `oco.sibling_canceled`, …).
- Legacy migration-17/pre-18 rows are converged by migration 18: missing
  columns are added, timestamps/ids are backfilled from existing columns, and
  the row is explicitly labelled legacy — never upgraded into an
  exchange-confirmed fact.
- Startup/shutdown, intent lifecycle, protection state changes, OCO group and
  leg transitions, reconciliation outcomes, and notification deliveries all
  emit audit events.

## Exchange evidence

Every order/account exchange call is recorded in `exchange_operations`
**before** the request is sent, and finalized after the response arrives.
A crash between the insert and the response therefore leaves a durable,
correlated record that a write may have been attempted.

- `operation_class` is `read` or `write`; `write_attempted` is set for writes.
- Fields include `endpoint`, `client_order_id`, `exchange_order_id`,
  `request_payload` (redacted), `request_started_at`, `request_finished_at`,
  `response_classification` (`success`/`rejected`/`uncertain`/`rate_limited`/
  `error`), `exchange_code`, `http_status`, `response_payload` (redacted),
  `error_class`, `error_message` (redacted), `rate_limit_wait_ms`, and
  `uncertainty` (`none`/`uncertain`/`reconciled`/`read_only_uncertain`).
- Market-data reads (ticker/depth/klines) are intentionally **not** recorded per
  call: they are high-frequency and carry no order state. Order submission,
  cancellation, and status queries are always recorded.
- An uncertain write stays `uncertain` until a read-only reconciliation proves
  what happened on the exchange. It is never auto-resubmitted with a new client
  id.

## Trade lifecycle (`TradeManager`)

Only `live` intents get a `trades` row. Direct entry executes immediately;
conditional entry defers the entry intent until a price trigger.

- **Entry:** limit BUY at the signal entry price; never converts to market.
- **Conditional entry:** if market < entry and offset ≥1, wait for
  `entry_price - offset_ticks × tick_size`, then submit the limit BUY through the
  engine's reservation/balance gate. Missing/stale price fails closed.
- **TP1:** first target; limit SELL of
  `tp1_allocation_pct_of_acquired` of actual filled quantity.
- **TP2:** second target; limit SELL of `tp2_allocation_pct_of_remaining` of what
  remains after TP1.
- **Stop-loss:** parsed `sl_price`; one per trade. SL wins when SL and TP are
  crossed in the same tick. Protective exits use exchange-side OCO stop-limit
  legs; no MARKET order is submitted.
- **Partial fills:** tracked per order; partial SL remains `exit_pending` for
  reconciliation.
- **Quantities:** quantized down; never exceeds acquired minus outstanding sells.
  If a target quantity is below the lot/minimum, that target is marked complete
  with a residual reason.

Trade states: `pending_entry`, `entry_active`, `position_open`,
`oco_submitting`, `oco_active`, `oco_partial`, `tp1_active`, `tp1_completed`,
`tp2_active`, `tp2_completed`, `stop_loss_executing`, `exit_pending`, `closed`,
`needs_reconciliation`, `unprotected_critical`.

Trade-order states: `pending`, `submitting`, `open`, `partially_filled`,
`filled`, `cancel_requested`, `canceled`, `rejected`,
`unknown_requires_reconciliation`.

### Partial fills, rounding and restart behavior

- Entry fills are read back from the exchange (`reconcile_intent`) before any
  OCO quantity is computed. If that query is ambiguous, the trade is held and
  retried on the next tick/sweep instead of acting on a stale local quantity.
- Each OCO tranche allocation is computed once from the **incremental actual
  sellable base quantity** and persisted. `tp1_allocated_qty` and
  `tp2_allocated_qty` are aggregate totals across all tranches. A restart reuses
  the persisted tranche rows; it never silently shrinks, re-expands, or
  duplicates an existing allocation.
- Each OCO leg is idempotent by kind and stable `clientOrderId`. A confirmed or
  filled leg is never resubmitted. A `pending` leg was never sent and may be
  safely rebased; a `submitting` or `unknown_requires_reconciliation` leg is
  queried by client id and is never replaced until its state is resolved.
- Quantities are quantized down; prices are quantized to the symbol tick. A
  target below the exchange lot/minimum is recorded in
  `unsold_residual_qty`/`unsold_residual_reason`, and the trade is marked
  `needs_reconciliation` rather than being presented as protected.
- A partial entry fill already visible at the durable order acknowledgement is
  synchronized immediately by `on_intent_executed`; the acquired amount becomes
  the first tranche while the unfilled Entry remainder stays working. Later
  incremental fills create new independent tranches rather than attempting to
  amend an existing OCO.
- Before a new tranche is created, the bot subtracts the latest durable planned
  allocations and all live/uncertain exchange reservations from the fresh
  sellable quantity. If the invariant cannot be proven, a parent is canceled
  with unresolved child attribution, or a submission is UNKNOWN, no new tranche
  is submitted. Unknown submissions are reconciled by their original client ID.
- A confirmed TP1 completion follows the existing Entry-remainder cancellation
  rule; any already-acquired later tranche remains separately protected by its
  own TP2/SL OCO. An SL child outcome that cannot be attributed remains
  `needs_reconciliation` and blocks further tranche creation.
- A rejected OCO leg is retried on the fixed owner-agreed schedule: initial
  attempt plus 8 retries at 5, 10, 15, 30, 30, 30, 30, 30 seconds. The attempt
  counter and `next_attempt_at` are persisted on `trade_orders`, so restarts do
  not reset the budget. Deterministic rejections (price/quantity/precision/
  symbol/permission) are terminal and never retried (F-02). An uncertain
  submission is reconciled, never replaced. A canceled leg is not recreated
  automatically, because doing so could oversell an already partially exited
  position.
- The OCO stop-limit leg may not fill at the exact stop price in a fast market.
  Any residual remains recorded and is not silently dropped.
- On restart, `serve` runs `recover_on_startup()` and periodically
  `reconcile_all_open()`. `stop_loss_executing` and `exit_pending` resume
  cancellation/fill accounting before selling any remainder. A partially
  filled order that was canceled while offline is completed with a new order id
  for the remaining quantity, subject to the no-oversell checks.
- A TP state that was persisted before its allocation/order was written is
  completed on recovery. A `pending` row (created locally, never sent) is
  resumed, and its quantity is rebased against current fills so a late fill
  cannot make it oversell. A `pending` stop-loss row is canceled locally and
  replaced by a new exit for the confirmed remainder.
### OCO group and leg observation

Each trade gets an explicit `oco_groups` row (`oco_group_id`, `state`, `intended_config`,
`protection_status`) and per-target `oco_legs` rows (`target`, `state`,
`exchange_status`, `filled_qty`, `cancel_reason`, `canceled_by_target`,
`evidence_id`, `last_observed_at`). The group state mirrors the trade state
(`intended`, `submitting`, `active`, `partial`, `triggered`, `completed`,
`uncertain`, `needs_review`).

- Sibling cancellation is **observed**, not invented: when one OCO leg fills and
  its peer is canceled with zero sells, the canceled leg is attributed to the
  filled sibling (`cancel_reason = 'oco_sibling_filled'`,
  `canceled_by_target = <filled target>`). This never resubmits an exit and
  never closes a trade that still owns base quantity.
- Every OCO transition writes an audit event (`oco.intended`, `oco.state`,
  `oco.sibling_canceled`) and a notification (`OCO_PROTECTION_ACTIVE`,
  `OCO_PROTECTION_PARTIAL`, `OCO_PROTECTION_UNCERTAIN`, `OCO_PROTECTION_FAILED`)
  rendered from domain events. Protection-active INFO follows recipient
  preferences; UNKNOWN/unprotected states are WARNING/CRITICAL safety alerts
  that always reach both owners.
- `oco_active` means every required leg has an exchange order id; it does not
  mean either leg has been observed triggered.
- Group state describes aggregate protection, not each poll or repair
  attempt. Only a newly-created group in `intended` enters `submitting`;
  periodic reconciliation of an existing `active`, `partial`, or uncertain
  group is observational and leaves its group state unchanged while individual
  legs are reconciled/retried. A healthy or still-degraded poll therefore emits
  no transient group-state event. If an allocation or invariant check fails
  before the normal result projection, the group must still be synchronized to
  `needs_review`; degraded protection must never remain displayed as active.
- Each OCO order is tracked as its own target (`tp1`, `tp2`) with its own
  take-profit price, stop-loss activation trigger, exchange order id, fill
  quantity, and cancellation evidence. The two orders are reconciled
  independently: a healthy OCO1 never implies OCO2 is healthy.
- **Verified limitation:** the documented MEXC/CLI surface exposes the OCO
  order's aggregate status and fills, not a separate authoritative child-order
  state for the TP branch versus the SL branch. This repository therefore
  records the OCO-level state and does not invent a branch-level child state.
  A canceled parent with unresolved child attribution is now fail-closed: the
  entry remainder is canceled where safely confirmable, the trade is parked in
  `needs_reconciliation`, and no replacement OCO is submitted.
- A transient query failure does not permanently lock a trade if a later sweep
  freshly confirms the remaining working OCO coverage. A completed TP1 parent
  plus a still-open TP2 parent is a valid state (the LINKUSDT regression case):
  recovery must not require TP1 to remain open or recreate it. Recovery to
  `oco_active` is allowed only with fresh observations for relevant filled and
  working parents, no unknown/canceled parent, and a valid combined reservation
  invariant. A terminal order whose last observation failed is queried again
  before this decision.

- Conditional LIMIT entry is always the strategy when market is below Entry;
  the default trigger is exactly 3 exchange ticks below Entry.
- Price ticks are only needed for two states: `pending_entry` (conditional
  trigger) and `unprotected_critical` (stop-loss alert for an unprotected
  position). Symbols are subscribed/unsubscribed to match, so an OCO-managed
  position costs no market-data polling (F-04).
- Exchange order/leg/fill state is read exclusively by the periodic
  reconciliation worker, never from the tick path.

### Pre-BUY exit-protection gate and the new-BUY block

A live BUY is rejected *before* any exchange submission unless it can be fully
protected:

- The signal must supply `entry_price`, `tp1_price`, `tp2_price`, and `sl_price`.
- The ladder must be ordered: `stop_loss < entry_price < TP1 <= TP2`.
- Symbol metadata must be available for quantization/validation.
- The execution engine must offer a working OCO submission path.

Any failure rejects the intent locally (`rejected`, category `risk`) with zero
exchange calls and a WARNING notification rendered from the domain event; both
owners see genuine rejections.

After an entry fills, `TradeManager._place_oco_exits()` places two native OCO
SELL orders (TP1 + stop-loss, TP2 + stop-loss) against the actual acquired base
quantity. Protection is reported as active only when every required leg is
exchange-confirmed. When no leg can be confirmed, the trade enters
`unprotected_critical`: reconciliation keeps retrying protection idempotently
(never blindly resubmitting an uncertain write), and a **durable global new-BUY
block** is persisted in `app_state`.

| Flag | Meaning |
| --- | --- |
| `trading.new_buys_blocked` | `"1"` while any bot-owned position lacks verified exit coverage |
| `trading.new_buys_block_reason` | Human-readable reason naming the unprotected position(s) |

The block is never cleared by time. It clears only when every open position is
fully sold or has exchange-confirmed working coverage. On every restart,
`recover_on_startup()` rebuilds the block from durable trade state, so a stale
flag cannot hide an unprotected position.

`SubmissionGate.check(purpose="entry")` reads `trading.new_buys_blocked` inside
the same `BEGIN IMMEDIATE` transaction that claims the submission, so the block
really does refuse new BUY entries. Protection submissions
(`purpose="protection"`) are unaffected: existing OCO/TP/SL management continues,
and enabling the block never cancels or modifies an order.

A blocked entry stays `planned` (like the pause gate) and expires with the
signal validity window instead of being submitted later at a stale price.

`BUY_BLOCK_ACTIVE_<reason-hash>` / `BUY_BLOCK_CLEARED` state changes produce
durable events; the dispatcher renders and routes them under the normal
recipient policy (`trading.buy_block` remains the audit marker).

### Remaining limitations

- `stop_loss_max_retries` is a compatibility setting, not the OCO retry budget;
  recovery cadence comes from market ticks and the reconciliation worker.
- The standalone CLI adapter resolves a `clientOrderId` against the first page
  (up to 100 rows) of `current-orders`, then `history-orders`. The live hybrid
  client delegates single-order queries to REST instead. Unresolved orders
  remain uncertain and are not blindly resubmitted.
- Attached TP/SL is only available on `spot trade place` (limit). Entry orders
  are LIMIT-only; MARKET execution is rejected at configuration, risk, REST,
  CLI, and payload boundaries.
- Exchange-side protection is `active` only when the order detail echoes the
  requested trigger prices. Triggered attached-order listing behavior has not
  been validated with real credentials here.
- A residual below the exchange minimum cannot be sold. It is recorded rather
  than silently dropped; the trade closes with `unsold_residual_qty` set.
- The account-identity preflight compares `GET /api/v3/account` balances read
  through the CLI profile and the REST key. Re-run preflight after any account
  activity changes balances.
- Native two-OCO exits use the CLI operation `spot.trade.place-oco`, which is
  present in the installed `@mexc-ai/cli` v0.0.22 schema. The adapter and the
  mocked lifecycle tests are implemented, but no live OCO order has been placed
  from this repository. Treat live OCO behavior as unverified until a real
  fill produces a real exit and its exchange detail is checked.
- The CLI command wrapper in `$PATH` can be broken while the per-platform binary
  still works; `mexc/cli.py` discovers the known direct binary first. Owners
  should run `trading preflight --network`, which uses the same discovery path.
- `docs/TRADING_DECISIONS.md` records the earlier decision made before the CLI
  exposed `place-oco`; that section is superseded by the shipped OCO flow.

## Notifications

Trading producers never send Telegram messages. They append a bounded local
domain event (or, on legacy paths, a `trading_notifications` row) and continue.
The independent `tg-ingest notifications worker` reads the trading database
read-only, relays events into `data/notification-delivery.sqlite3`, and performs
all Bot API I/O there. A notification delay or failure can therefore never block,
retry, or resubmit an order.

The authoritative severity/routing/delivery policy and the F-01…F-20 audit
matrix are in [notification-readiness.md](notification-readiness.md). Summary:

| Recipient | Receives |
| --- | --- |
| Owner A (`CONTROL_OWNER_USER_ID`) | INFO and above, plus all owner-safety WARNING/ERROR/CRITICAL events; never DEBUG |
| Owner B (`CONTROL_OWNER_B_USER_ID`) | Same owner policy with independent preferences and minimum severity |
| Programmer (`CONTROL_DEVELOPER_USER_ID`) | The same event stream plus DEBUG diagnostics; read-only control access |

- CRITICAL always reaches every configured recipient regardless of category or
  minimum severity.
- Only a valid LONG/BUY channel signal produces the `signal.received` receipt
  ("سیگنال جدید دریافت شد"). SHORT/SELL signals, additional messages, and
  ordinary channel chatter never produce the receipt; SHORT/SELL keeps its
  explicit `signal.rejected` decision notice.
- Ordinary channel messages (chatter, result posts, follow-ups) are stored and
  audited but never delivered to Telegram for any recipient.
- Genuine rejected/ambiguous signals are WARNING and owner-visible.
- Suppressed events remain in history with their rendered text and reason.
- Only the exact `event_id` is idempotent; distinct lifecycle events are never
  collapsed.
- Per-recipient attempt budget is 10 including the initial attempt. Ambiguous
  outcomes are never retried automatically; permanent 4xx is dead-letter.
- The first lifecycle message per recipient/thread is the root; later lifecycle
  messages reply to that recipient's own root. CRITICAL is standalone.

The programmer is not a third owner: it cannot pause/resume, change the quote
amount, change MEXC credentials, select a channel, or alter notification
settings. It can read status/version/help and inspect diagnostics.

### Delivery outcomes and ambiguous recovery

- `sent` — Telegram definitively accepted the message (message id persisted).
- `retry` — definitely-not-sent failure or Telegram 429; scheduled with full
  jitter (five-minute maximum), never slept inline.
- `dead_letter` — permanent rejection or exhausted budget; explicit operator
  requeue only.
- `ambiguous` — acceptance could not be confirmed (timeout/5xx/crash after
  possible transmission); never retried automatically.
- `suppressed` — category/severity policy or blocked/deactivated chat.

### Control-bot integration

The control bot polls `getUpdates`, routes Persian callback data, and only
acknowledges/handles inbound commands. Its tick performs no notification
recovery or flush. Callback handlers are read-only diagnostic/control actions,
bound to the operator's private chat and authorized owner ids; the programmer is
restricted to read-only callbacks. Notification callback tokens, where used, are
opaque, role-bound, expiring, and atomically single-use.

## Inspect and operate


```bash
.venv/bin/tg-ingest trading status
.venv/bin/tg-ingest config check
.venv/bin/tg-ingest trading preflight
.venv/bin/tg-ingest trading preflight --network
.venv/bin/tg-ingest trading signals --limit 20
.venv/bin/tg-ingest trading intents --limit 20
.venv/bin/tg-ingest trading parse <message_id>
.venv/bin/tg-ingest trading reconcile
.venv/bin/tg-ingest trading notifications [--status pending] [--limit 50]
.venv/bin/tg-ingest notifications status
.venv/bin/tg-ingest notifications list --status dead_letter --limit 50
.venv/bin/tg-ingest notifications requeue <delivery_id>
.venv/bin/tg-ingest trading readiness --network
.venv/bin/tg-ingest trading verify
```

`notifications status/list/requeue` inspect or requeue the independent delivery
ledger; they never touch trading state or the exchange. `requeue` is an explicit
operator action and grants exactly one additional attempt.

`verify` and `reconcile` touch MEXC. Never run them without explicit
authorization. `readiness` is non-trading: it reads local state and, with
`--network`, performs read-only Telegram/MEXC identity checks. It never places,
cancels, replaces, or modifies an order and prints `READY FOR FIRST CONTROLLED
STARTUP` or `NOT READY` with every blocker. Its working-tree check tolerates only
the documented local accounting artifacts that intentionally stay untracked in
the production checkout (`migrations/`, `tg_signal_ingest/accounting/`,
`tests/test_accounting_*.py`, `tests/fixtures/accounting/`, and top-level
`reports/*.md`); every tracked modification and every other untracked path
remains a blocker. `preflight` performs local
binary/version/schema and CLI-profile checks; with `--network` it also runs the
CLI doctor, one signed read-only `current-orders` query, a signed `spot asset
account` read, REST key validation, and compares the CLI and REST account
balances. It never places, cancels or modifies an order.

### CLI protection: verified limits

- The standalone CLI adapter resolves `clientOrderId` against only the first
  page (up to 100 rows) of `current-orders`, then `history-orders`. The hybrid
  live client uses REST for single-order queries; unresolved results remain
  uncertain rather than being resubmitted.
- `spot.trade.place-oco` supports a native SELL OCO pair (limit TP leg plus
  stop-limit SL leg). `spot.trade.place` still supports one attached TP/SL on a
  limit order, but the hybrid backend does not use that path.
- `oco_active` means every required OCO leg has an exchange order id. It does
  not mean the exchange has been observed to trigger either leg. Triggered
  OCO/exit behavior has not been validated with real credentials here.
- Non-interactive writes pass the CLI's verified global `--yes` flag. Live mode
  arms it automatically when `confirm_noninteractive_writes` is absent; an
  explicit `false` keeps writes fail-closed. A confirmation-required response
  remains a terminal local rejection and contributes no spend.


## Live-enablement checklist (owner-authorized)

> Historical MEXC checklist. For Toobit, use the staged first-live-test
> checklist in `README.md`.

1. Run `trading preflight --network`; confirm the CLI profile is saved/active,
   the CLI and REST keys read the same Spot account, and exit monitoring paths
   are validated under an explicit owner-approved live test plan.
2. Use a MEXC key with Spot read + Spot trade only; enable IP allowlist; no
   withdrawal permission.
3. Set `order_quote_amount` to an owner-approved positive value.
4. Leave `mexc_cli.confirm_noninteractive_writes` unset (defaults to `true`) or
   set it to `true`; never leave an explicit `false` when writes are intended.
5. Complete owner setup: Telegram authenticated, MEXC verified, and a channel
   selected. Owner A is required; Owner B is optional.
6. Run `trading readiness --network`; it must not report a genuine blocker.
7. Confirm the fresh database has no historical trades/intents and the one-time
   open-order cleanup is recorded.
8. Start `serve`; confirm the per-channel activation boundary advanced and the
   service log reports it for the selected channel.
9. Monitor `trading status`, `trading intents`, and `notifications status`.

### OCO certainty follow-up review

Uncertainty takes precedence over a filled or working row for the same target;
multiple overlapping working rows require reconciliation. `filled` means a
completed allocation with sufficient recorded execution quantity, never active
protection. An `oco_active` summary requires working quantity to cover the
remaining recorded position (completed allocations do not add coverage). Two
completed allocations finalize only through the existing residual-position
check. These checks change status certainty, not submission authorization.


## Legacy trade and intent isolation (migrations 23-24)

At the owner's explicit direction, every pre-deployment non-terminal trade
record is moved to the terminal local state ignored_legacy. Startup recovery,
periodic trade reconciliation, tick handling, and the protection-derived
new-BUY block must ignore these records. Migration 23 clears the old global
new-BUY block once, while preserving closed/completed history. Migration 24 records
pre-deployment non-terminal order intents in a local ignore registry so they no
longer enter periodic reconciliation or planned-intent recovery.

This is a local bookkeeping boundary only: it does not query, cancel, replace,
or amend any existing MEXC order, and it does not claim that old positions are
closed or protected. Exchange open-order checks still apply to a symbol before
a new entry, so an actually open exchange order can still prevent a conflicting
new entry on that same symbol.
