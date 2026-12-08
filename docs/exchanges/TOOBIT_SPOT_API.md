# Toobit Spot API — verified facts used by the adapter

Source: official docs at https://api-docs.toobit.com (pages *Spot Account/Trade*,
*Market Data Endpoints*, *Code examples*, *Introduction*, *Spot WebSocket
account*, *Error Codes*). Last verified 2026-12-08. Implementation:
`tg_signal_ingest/exchange/toobit.py` (tests: `tests/test_toobit_adapter.py`,
mocked transport, no network).

Nothing in this document has been exercised against the live exchange yet.
Items marked **UNVERIFIED-LIVE** must be confirmed during the staged first live
test (see `docs/trading.md` → *First live test checklist*).

## Transport and signing

| Item | Verified value |
|---|---|
| Base URL | `https://api.toobit.com` |
| Auth header | `X-BB-APIKEY: <key>` |
| Signature | HMAC-SHA256 hex of the exact `k=v&k=v` string sent (insertion order), `signature` appended last |
| GET / DELETE | params + signature in the query string |
| POST | params + signature form-urlencoded in the body |
| `batchOrders` | JSON list body; `timestamp`/`signature` in the query string (shown by the curl example only) — **UNVERIFIED-LIVE**; on `-1022` the adapter falls back to single orders (nothing was placed) |
| `timestamp` | ms; adapter applies an offset from `GET /api/v1/time` and refuses signed writes without a fresh sample |
| `recvWindow` | default 5000, max 60000 |

## Endpoints

| Purpose | Endpoint | Weight | Notes |
|---|---|---|---|
| Server time | `GET /api/v1/time` | 1 | `{serverTime}` |
| Symbol rules | `GET /api/v1/exchangeInfo` | 1 | `status == "TRADING"`; filters below |
| Last price | `GET /quote/v1/ticker/price` | 1 | returns a **list** `[{s, p}]` even when `symbol` is set |
| Validate only | `POST /api/v1/spot/orderTest` | 1 | same params as `/order`; `{}` on success; never matched |
| New order | `POST /api/v1/spot/order` | 1 | `symbol, side, type, timeInForce?, quantity, price?, newClientOrderId?` |
| Batch orders | `POST /api/v1/spot/batchOrders` | 2 | ≤ 20 orders, **same symbol**, `newClientOrderId` mandatory, per-item `code` |
| Cancel one | `DELETE /api/v1/spot/order` | 1 | `orderId` **or `clientOrderId`** (not `origClientOrderId`) |
| Cancel by ids | `DELETE /api/v1/spot/cancelOrderByIds` | 5 | `ids` comma list ≤ 100; top-level `code` is always 0, failures listed in `result` |
| Cancel all | `DELETE /api/v1/spot/openOrders` | 5 | `symbol` optional — the adapter always sends one (account-wide refused) |
| Query order | `GET /api/v1/spot/order` | 1 | `orderId` **or `origClientOrderId`** |
| Open orders | `GET /api/v1/spot/openOrders` | 1 | `limit` default 500, max 1000 |
| Order history | `GET /api/v1/spot/tradeOrders` | 5 | default window: last 3 days |
| Balances | `GET /api/v1/account` | 5 | `{balances:[{coin|asset, total, free, locked}]}`; **no `canTrade`/permissions flag** |
| Fills | `GET /api/v1/account/trades` | 5 | **`symbol` required; no `orderId` filter** (adapter filters locally); `commission`, `commissionAsset`, plus `fee{}`, `feeAmount`, `feeCoinId`, `makerRebate`, `isBuyer`, `isMaker` |
| User stream | `POST/PUT/DELETE /api/v1/userDataStream` | — | listenKey valid 60 min; keep alive ~every 30 min; `wss://stream.toobit.com/api/v1/ws/<listenKey>` |

Order fields: `symbol, orderId, clientOrderId, price, origQty, executedQty,
cumulativeQuoteQty, status, timeInForce, type, side, stopPrice, time,
updateTime` (create responses use `transactTime`). `cumulativeQuoteQty` can be
`< 0` for some historical orders ("not available") — the adapter maps that to
0 and never uses it for sizing.

### exchangeInfo filters

| Filter | Fields | Use |
|---|---|---|
| `PRICE_FILTER` | `minPrice, maxPrice, tickSize` | price floor-to-tick |
| `LOT_SIZE` | `minQty, maxQty, stepSize` | qty floor-to-step |
| `MIN_NOTIONAL` | `minNotional` | min qty × price |
| `TRADE_AMOUNT` | `minAmount, maxAmount, minBuyPrice` | min/max order amount (also MARKET BUY by quote) |
| `LIMIT_TRADING` | `buyPriceUpRate, sellPriceDownRate, maxEntrustNum, …` | limit price band (example 0.1 = ±10 % of last) |
| `MARKET_TRADING` | `buyPriceUpRate, sellPriceDownRate` | market price protection band |

The adapter uses **effective min notional = max(minNotional, minAmount)**
(conservative: `-1140 ORDER_AMOUNT_TOO_SMALL` exists separately from the
notional filter).

## Order semantics

* `MARKET` + `BUY`: `quantity` is the **quote** amount (e.g. USDT).
* `MARKET` + `SELL`: `quantity` is the base amount.
* `LIMIT` / `LIMIT_MAKER`: `quantity` + `price`. `timeInForce` is empty or `GTC`.
* **No spot OCO, stop, or attached TP/SL endpoint** → exits are bot-managed (path 1).
* `newClientOrderId` is "unique **among open orders**" — after an order is
  terminal the id may be reusable, so the bot must never rely on the exchange
  to deduplicate a resend of a finished order. Deterministic ids are for
  *lookup*, not dedupe.

## Rate limits and errors

* `exchangeInfo.rateLimits` example: `REQUEST_WEIGHT` 3000 / 1 min, `ORDERS` 60 / 2 s
  (docs say the field will be removed; do not depend on it).
* HTTP 429: retry only after `X-Api-Limit-Reset-Timestamp`; repeated 404/429 can
  temp-ban the IP. Order-rate 429s arrive without `Retry-After`.
* Error codes (spot error page 404s; the shared table is on the USDT-M page):

| Code | Meaning | Neutral mapping |
|---|---|---|
| -1000/-1001/-1006/-1007/-1016 | unknown / disconnected / unexpected / timeout | `ExchangeServerError` (unknown outcome) |
| -1146 | order creation timeout | `ExchangeServerError` → query by client id |
| -1003, -1015, -1193 | too many requests / orders | `ExchangeRateLimitError` |
| -1021 | timestamp outside recvWindow | `ExchangeTimestampError` (reads resync+retry once; writes never) |
| -1002, -1022, -1107, -2014, -2015 | unauthorized / bad signature / bad key | `ExchangeAuthError` |
| -1005, -1023, -1204 | no permission / IP whitelist | `ExchangePermissionError` |
| -1121, -1151, -1157, -2016 | bad symbol / not open / no API trading / no trading window | `ExchangeSymbolError` |
| -1111, -1132…-1138, -1140, -1148, -1156, -1195…-1203, -1206 | precision / price / qty / amount bounds | `ExchangePrecisionError` |
| -1131 | insufficient balance | `ExchangeInsufficientBalance` |
| -1141 | duplicate clientOrderId | `ExchangeDuplicateOrder` → adapter queries and returns the existing order |
| -1139, -1142, -1143, -2013 on cancel | filled / cancelled / not on book / no such order | `ExchangeOrderNotFound` (caller re-queries) |
| -1147, -1150, -1144 on cancel | cancel timeout / failed / locked | `ExchangeServerError` (re-query) |
| -2013 on query | no such order | `ExchangeOrderNotFound` |
| -2013 on create | — | `ExchangeOrderStateUncertain` |
| -1149, -1194, -2010 | create failed / market forbidden / rejected | `ExchangeOrderRejected` |

## Differences from / additions to the brief (§3)

1. `TRADE_AMOUNT` (`minAmount/maxAmount/minBuyPrice`) and the `LIMIT_TRADING` /
   `MARKET_TRADING` price bands are additional symbol constraints.
2. `GET /api/v1/account/trades` requires `symbol` and cannot filter by `orderId`.
3. `newClientOrderId` uniqueness is only guaranteed among *open* orders.
4. `cancelOrderByIds` always returns top-level `code: 0`; failures are per item.
5. Single cancel uses `clientOrderId`; query uses `origClientOrderId`.
6. The `batchOrders` signature scheme is documented only by a curl example.
7. `GET /api/v1/account` has no trade-permission flag; trade permission must
   be proven with `orderTest` (the adapter's `account()` compat view reports
   `canTrade` = result of that preflight, fail-closed).
8. Ticker endpoint returns a list even for one symbol.
9. Extra error codes `-1146` (creation timeout → unknown outcome) and `-1139`
   (already filled) matter for path-1 SL sequencing.
10. The documented user-data feed is "not guaranteed during busy times" → REST
    polling stays authoritative.
