# tg-signal-ingest

Telegram channel ingestion service for a single Telegram account and a single
selected signal channel. It persists every channel message (text, media,
edits, deletions, replies, forwards, albums) in a local SQLite database, parses
Spot signals, applies risk controls, and drives a durable order-intent state
machine against **Toobit Spot** (MEXC is retired).

> **Live trading is OFF by default.** The default `EXCHANGE_MODE=dry_run`
> reads real Toobit market data. Every order is validated with Toobit's
> `orderTest` (when keys are present) and then simulated on a local fake
> exchange. No real order is ever sent. Live orders need an explicit opt-in
> **and** a passing startup live guard. See
> [Toobit: dry-run, live guard and first live test](#toobit-dry-run-live-guard-and-first-live-test).

**Strategy.** Valid LONG/BUY signals from the selected channel are executed
with the owner's fixed quote amount (`TRADING_ORDER_QUOTE_AMOUNT`). The entry
is unchanged: a conditional LIMIT BUY at Entry, armed when the price reaches
Entry − 3 ticks (D3, `entry_trigger_offset_ticks`). Exits use **path 1**,
because Toobit Spot has no OCO and no stop orders:

1. The entry fills (fully or partly). Protected qty = executedQty − base-asset
   fee, floored to the step size.
2. That qty is split 50/50 into TP1 and TP2: two native LIMIT SELLs in one
   `batchOrders` call.
3. The stop-loss is **bot-managed** and fixed at the signal SL. When it
   triggers: cancel both TPs → re-query their executedQty → read the free
   balance → MARKET SELL the rest → verify the position is flat. Failures are
   retried with backoff and alerted.
4. Startup and periodic reconciliation (D6) rebuild state from open orders and
   balances. Missing TPs are placed, existing TPs are adopted, and the unfilled
   rest of a partial entry is cancelled.

A signal is **skipped before entry** when either tranche would fall below
minNotional at its TP price or at the SL price. The bot never increases the
trade size.

SHORT/SELL signals never execute. There is no withdrawal support, no
Futures/Margin execution, and no unofficial endpoint.

- Pause/resume and readiness are enforced at the submission boundary with a
  kernel file lock and a transactional check, not only in the UI.
- Every process start establishes a durable **per-channel** activation boundary
  from Telegram's newest visible message id plus the newest already-stored row,
  before live handlers are attached. Messages at/below it, and every
  backfill/recovery row, are stored and audited but never traded. If the boundary
  cannot be established, new entries fail closed.
- A planned intent that predates the current start is canceled locally and is
  never submitted after downtime. Existing open entries, fills, and OCO exits
  are reconciled read-only; an uncertain submission is never resubmitted.

- Runtime: Python 3.12 + Telethon (MTProto) with direct Telegram networking.
- Storage: SQLite with reproducible migrations.
- Config: `.env` (secrets) + private `config.toml` (runtime paths/options).
- CLI: `tg-ingest` (setup, auth, channels, backfill, serve, status, diagnostics,
  trading status/signals/intents/parse/reconcile/repair-signals/readiness/cleanup-open-orders,
  owner control bot).
- Exchange: Toobit Spot REST (`tg_signal_ingest/exchange/toobit.py`). It has
  HMAC-SHA256 signing, server-time sync and Decimal arithmetic. Order ids are
  deterministic (`newClientOrderId` from signal id + role). A 5xx or timeout on
  a create is resolved by querying the client order id, never by a blind
  retry. `429` waits for `X-Api-Limit-Reset-Timestamp`. Batches are limited to
  20 orders. Fill detection reads the user-data WebSocket, with REST polling
  as the primary path. Verified API facts:
  `docs/exchanges/TOOBIT_SPOT_API.md`.

See `docs/operations.md` for the full operator guide,
`docs/CONTROL_BOT_FA.md` for the Persian owner guide, and
`docs/LIVE_VERIFICATION.md` for the manual Telegram verification procedure.

## Reviewer quick start (offline)

The test suite is fully mocked: it needs no Telegram session, no exchange
credentials, no network, and no production database. Exchange tests run
against a scripted HTTP transport and an in-memory fake exchange
(`tg_signal_ingest/exchange/fake.py`).

```bash
python3.12 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q
.venv/bin/ruff check .
.venv/bin/mypy tg_signal_ingest
```

For a real installation, copy `.env.example` to `.env` and fill placeholders, or
run `.venv/bin/tg-ingest config init`. Then use `.venv/bin/tg-ingest config check`,
`auth login` in a trusted SSH terminal, `channels list`, and
`channel select <id-or-@username>` before `serve`. The database is created and
migrated when a normal repository is opened; `tg-ingest status` is an offline
status view, but may create or migrate the configured database.

Production service commands (owner/operator only):

```bash
sudo systemctl start tg-ingest.service
sudo systemctl restart tg-ingest.service
systemctl status tg-ingest.service tg-notification-worker.service
journalctl -u tg-ingest.service -f
.venv/bin/tg-ingest status
.venv/bin/tg-ingest trading status
.venv/bin/tg-ingest notifications status
.venv/bin/tg-ingest queue list
```

The notification worker is a separate, soft dependency; its failure never stops
or restarts trading. `notifications status` reports queue depth, oldest age,
dead-letter/ambiguous counts, and heartbeat staleness.

## Verification status

- The parser, the trading engine, the Toobit adapter, path-1 exits and
  reconciliation are tested offline with a scripted transport and a fake
  exchange. Passing tests are **not** proof of live exchange behaviour.
- **No real Toobit order has been placed by this code yet.** Follow the staged
  checklist below before trusting it with money.
- The structured parser covers the channel shape observed in the private
  development sample; it is not a universal parser.
- Pre-existing external positions are outside the bot trade lifecycle and are
  never adopted automatically.

## Toobit: dry-run, live guard and first live test

### Modes

| Setting | Values | Default |
| --- | --- | --- |
| `EXCHANGE` env / `[exchange] name` | `toobit`, `fake` (fully offline). `mexc` is refused | `toobit` |
| `EXCHANGE_MODE` env / `[exchange] mode` | `dry_run`, `live` | `dry_run` |
| `TOOBIT_LIVE_TRADING` env | must be exactly `I_ACCEPT_REAL_ORDERS` for live | unset |

Run a dry-run by starting the service normally (`tg-ingest serve`) with the
defaults. Market data comes from Toobit. Orders are checked with `orderTest`
when keys are set, then simulated. The simulated account (start balance
`dry_run_quote_balance`) is saved in `data/dry_run_exchange.json` and survives
restarts. With `EXCHANGE=fake`, everything runs offline.

### LIVE GUARD

`EXCHANGE_MODE=live` is refused at startup unless **all** of these hold
(`tg_signal_ingest/trading/live_guard.py`):

1. `EXCHANGE=toobit` and `TOOBIT_LIVE_TRADING=I_ACCEPT_REAL_ORDERS`.
2. Path-1 exits and D6 reconciliation are present in the build (they are
   covered by `tests/test_path1_*.py`).
3. `TOOBIT_API_KEY` / `TOOBIT_API_SECRET` are set in the environment.
4. The configured trade size can be split 50/50 above minNotional at a TP and
   at a conservative SL (−10 %) on every symbol in
   `[exchange] live_check_symbols`.
5. An `orderTest` preflight succeeds. This checks the signature, the clock and
   the trade permission. `orderTest` never matches an order.

Until the guard passes, the adapter's write guard blocks every create or
cancel before any request is built. Run `tg-ingest trading live-check
--as-if-live` to see the guard's verdict without arming anything.

### Trade size

The trade size is the configured `TRADING_ORDER_QUOTE_AMOUNT`
(`[trading] order_quote_amount`). The code default of 3 USDT is only a
placeholder. With Toobit's usual 5 USDT minNotional per order, **3 USDT makes
every signal skip**, because each TP tranche would be about 1.5 USDT. **About
12–15 USDT is a realistic minimum.** Each half must stay above 5 USDT even at
the SL price after the fee. A wide SL needs more. The bot never raises the
amount; the live guard refuses to start instead.

### API key

- Create a Toobit API key with **read + spot trade** permission only. It
  **never needs withdrawal permission; do not grant it.** Prefer an IP
  allowlist.
- Keys come from the environment only (`TOOBIT_API_KEY`,
  `TOOBIT_API_SECRET`). An `api_key`/`api_secret` in `config.toml` is
  rejected. Keys and signatures are never logged or printed (repr is
  redacted).

### Staged first live test (owner-run, one step at a time)

Each step needs the previous one to have passed. Do not skip steps.

1. **Read-only key.** Use a key with read permission only.
   `tg-ingest trading readiness --network` should show "Toobit read-only
   access" PASS (exchangeInfo + signed balances).
2. **orderTest.** Use a trade-permission key with the default dry-run.
   Start `tg-ingest serve` and let one real signal flow through. The log
   should show the entry and TP1/TP2 validated by `orderTest`, then
   simulated. Run `tg-ingest trading live-check --as-if-live`; it must PASS
   for your trade size.
3. **Far-from-market limit buy, then cancel.** Do this by hand in the Toobit UI
   or with a one-off script that you review yourself. Place a minimum LIMIT
   BUY at about −50 %. Confirm the bot leaves it untouched: orders without a
   bot client id are never adopted or cancelled. While the order is open, it
   blocks bot entries on that symbol. Then cancel it. (The bot itself never
   places this order. Its first real write is step 4.)
4. **One minimal full cycle.** Set `TRADING_ORDER_QUOTE_AMOUNT` to about 12–15,
   `EXCHANGE_MODE=live` and `TOOBIT_LIVE_TRADING=I_ACCEPT_REAL_ORDERS`.
   Restart and wait for one signal. Check:
   - the entry fills;
   - TP1/TP2 appear as two LIMIT SELLs with the expected qty;
   - one TP or the SL completes;
   - the SL sequence ends flat.

   Then set `EXCHANGE_MODE=dry_run` again.
5. **Bot-kill test.** While TPs are open, stop the service (`systemctl stop`).
   Optionally fill or cancel one TP by hand. Restart and confirm that
   reconciliation adopts the open TPs, records the fill, and never duplicates
   an order.

## Trading safety model

- Every intent is written to SQLite before submission. The idempotency key is
  based on Telegram `(channel, message)` identity, so edits cannot duplicate
  a trade. Exchange client order ids are deterministic per
  signal and role (entry, `tp1`, `tp2`, `sl`).
- An uncertain submission becomes `unknown_requires_reconciliation` and is
  never retried blindly. Reconciliation queries the exchange by client order
  id.
- An entry is never left without protection by design. A signal that cannot be
  protected (the 50/50 split is below minNotional) is skipped before entry.
  New BUYs are blocked while a filled position has no working TP orders.
  Reconciliation re-places missing TPs.
- The stop-loss is bot-managed. While the bot is down, the TPs stay on the
  exchange but **no stop-loss is watched**. This is the main residual risk of
  path 1 (see `docs/trading.md`).
- Spot BUY only. SHORT/SELL instructions, emergency stop, ambiguous or invalid
  signals, and unsupported symbols, precision or notionals fail closed.
- The optional Telegram control bot authenticates the personal session and
  selects the channel. `/pause` and `/resume` are enforced at the
  order-submission boundary with a kernel file lock and a transactional
  readiness check. See `docs/CONTROL_BOT_FA.md` (some MEXC wording there is
  historical).
- Before the first controlled start, run `tg-ingest trading readiness`.
  `tg-ingest trading cleanup-open-orders` inspects open orders without
  cancelling them.

## Known limitations (platform-imposed)

- **Deletions during downtime** are not recoverable: Telegram only pushes
  delete events to connected clients. What we can do (and do): mark deletions
  received live, and re-fetch edited messages in the recovery window.
- **Old edits outside the recovery window**: edits made while the service was
  offline and older than `recovery_sweep_size` messages may not be re-fetched.
- **Media contents** (photos/documents) are stored as references and metadata
  only; a photo carrying a signal is marked `requires_ocr` in its media meta
  and is never treated as parsed text. Downloading media is optional and
  disabled by default.
- Delete notifications bound to a channel are used only for that channel;
  the service never accesses unrelated private conversations.
- Ambiguous/rejected signals are stored with a reason but never traded. A live
  order whose final exchange state cannot be determined remains flagged for
  operator reconciliation; there is no automatic resubmission.
