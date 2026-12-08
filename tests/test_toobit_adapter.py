"""Toobit Spot adapter tests against a scripted transport (no network)."""

from __future__ import annotations

import hashlib
import hmac
import json
import urllib.parse
from decimal import Decimal

import pytest

from tg_signal_ingest.exchange import (
    AccidentalOrderRiskError,
    ExchangeAuthError,
    ExchangeClockUnavailable,
    ExchangeInsufficientBalance,
    ExchangeOrderNotFound,
    ExchangeOrderRejected,
    ExchangeOrderStateUncertain,
    ExchangePrecisionError,
    ExchangeRateLimitError,
    ExchangeServerError,
    ExchangeSymbolError,
    ExchangeTimestampError,
)
from tg_signal_ingest.exchange.base import LimitOrderRequest
from tg_signal_ingest.exchange.toobit import (
    API_KEY_HEADER,
    HttpResponse,
    ToobitSpotAdapter,
    TransportTimeout,
    fmt_decimal,
    map_error,
    parse_fill,
    parse_symbol_filters,
)

KEY = "test-api-key-AAAA"
SECRET = "test-secret-BBBB"

EXCHANGE_INFO = {
    "timezone": "UTC",
    "symbols": [
        {
            "symbol": "ETHUSDT",
            "status": "TRADING",
            "baseAsset": "ETH",
            "quoteAsset": "USDT",
            "baseAssetPrecision": "0.0001",
            "quotePrecision": "0.01",
            "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "100000", "tickSize": "0.01"},
                {"filterType": "LOT_SIZE", "minQty": "0.0001", "maxQty": "4000", "stepSize": "0.0001"},
                {"filterType": "MIN_NOTIONAL", "minNotional": "5"},
                {"filterType": "TRADE_AMOUNT", "minAmount": "5", "maxAmount": "6600000", "minBuyPrice": "0.01"},
            ],
        },
        {
            "symbol": "HALTUSDT",
            "status": "HALT",
            "baseAsset": "HALT",
            "quoteAsset": "USDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                {"filterType": "LOT_SIZE", "minQty": "1", "stepSize": "1"},
            ],
        },
    ],
}


def _resp(payload, status=200, headers=None) -> HttpResponse:
    return HttpResponse(status=status, headers=headers or {}, body=json.dumps(payload).encode())


class ScriptedTransport:
    """Routes (method, path) to queued responses; records every request."""

    def __init__(self):
        self.routes: dict[tuple[str, str], list] = {}
        self.calls: list[dict] = []

    def add(self, method: str, path: str, *responses):
        self.routes.setdefault((method, path), []).extend(responses)

    def request(self, method, url, *, headers, body, timeout_s):
        parsed = urllib.parse.urlsplit(url)
        self.calls.append(
            {"method": method, "path": parsed.path, "query": parsed.query, "headers": dict(headers), "body": body}
        )
        queue = self.routes.get((method, parsed.path))
        if not queue:
            raise AssertionError(f"unexpected request {method} {parsed.path}")
        item = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(item, BaseException):
            raise item
        if callable(item):
            return item(method, url, headers, body)
        return item

    def calls_to(self, method, path):
        return [c for c in self.calls if c["method"] == method and c["path"] == path]


class FakeClock:
    def __init__(self, t=1_700_000_000.0):
        self.t = t
        self.slept: list[float] = []

    def __call__(self):
        return self.t

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.t += seconds


@pytest.fixture()
def env():
    transport = ScriptedTransport()
    clock = FakeClock()
    transport.add("GET", "/api/v1/time", lambda *a: _resp({"serverTime": int(clock.t * 1000) + 250}))
    transport.add("GET", "/api/v1/exchangeInfo", _resp(EXCHANGE_INFO))
    adapter = ToobitSpotAdapter(
        KEY, SECRET, transport=transport, clock=clock, sleep=clock.sleep, live_writes_enabled=True
    )
    return adapter, transport, clock


def _params(call) -> dict[str, str]:
    raw = call["query"] if call["method"] in ("GET", "DELETE") or call["path"].endswith("batchOrders") else (
        call["body"].decode()
    )
    return dict(urllib.parse.parse_qsl(raw, keep_blank_values=True))


def _assert_signed(call):
    raw = call["query"] if call["method"] in ("GET", "DELETE") or call["path"].endswith("batchOrders") else (
        call["body"].decode()
    )
    payload, _, sig = raw.rpartition("&signature=")
    expected = hmac.new(SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()
    assert sig == expected
    assert call["headers"][API_KEY_HEADER] == KEY
    params = dict(urllib.parse.parse_qsl(payload))
    assert params["recvWindow"] == "5000"
    assert int(params["timestamp"]) > 0
    return params


ORDER_NEW = {
    "symbol": "ETHUSDT", "orderId": "1001", "clientOrderId": "tsiABC", "price": "2000", "origQty": "0.01",
    "executedQty": "0", "status": "NEW", "timeInForce": "GTC", "type": "LIMIT", "side": "BUY",
    "transactTime": "1700000000000",
}


# ------------------------------------------------------------------ signing


def test_limit_order_is_signed_form_post_with_api_key_header(env):
    adapter, transport, clock = env
    transport.add("POST", "/api/v1/spot/order", _resp(ORDER_NEW))
    info = adapter.place_limit(symbol="ethusdt", side="buy", quantity=Decimal("0.0100"), price=Decimal("2000.00"),
                               client_order_id="tsiABC")
    call = transport.calls_to("POST", "/api/v1/spot/order")[0]
    assert call["headers"]["Content-Type"] == "application/x-www-form-urlencoded"
    assert call["query"] == ""
    params = _assert_signed(call)
    assert params["symbol"] == "ETHUSDT" and params["side"] == "BUY" and params["type"] == "LIMIT"
    assert params["quantity"] == "0.01" and params["price"] == "2000"
    assert params["newClientOrderId"] == "tsiABC" and params["timeInForce"] == "GTC"
    # server clock offset (+250ms) is applied to the timestamp
    assert int(params["timestamp"]) == int(clock.t * 1000) + 250
    assert info.order_id == "1001" and info.status == "NEW" and info.client_order_id == "tsiABC"


def test_get_requests_carry_signature_in_query(env):
    adapter, transport, _ = env
    transport.add("GET", "/api/v1/spot/order", _resp(ORDER_NEW))
    adapter.get_order(symbol="ETHUSDT", client_order_id="tsiABC")
    call = transport.calls_to("GET", "/api/v1/spot/order")[0]
    params = _assert_signed(call)
    assert params["origClientOrderId"] == "tsiABC"
    assert call["body"] is None


def test_secrets_never_in_repr_or_errors(env):
    adapter, transport, _ = env
    transport.add("GET", "/api/v1/account", _resp({"code": -2014, "msg": "API-key format invalid."}, status=400))
    assert SECRET not in repr(adapter) and KEY not in repr(adapter)
    with pytest.raises(ExchangeAuthError) as exc:
        adapter.get_balances()
    assert SECRET not in str(exc.value) and KEY not in str(exc.value) and "signature" not in str(exc.value)


def test_missing_credentials_fail_before_request():
    transport = ScriptedTransport()
    adapter = ToobitSpotAdapter(None, None, transport=transport)
    from tg_signal_ingest.exchange import ExchangeConfigError

    with pytest.raises(ExchangeConfigError):
        adapter.get_balances()
    assert transport.calls == []


def test_fmt_decimal_plain_notation():
    assert fmt_decimal(Decimal("1E+1")) == "10"
    assert fmt_decimal(Decimal("0.00010000")) == "0.0001"
    assert fmt_decimal(Decimal("12.0")) == "12"


# ------------------------------------------------------------ live guard


def test_writes_blocked_when_live_writes_disabled():
    transport = ScriptedTransport()
    adapter = ToobitSpotAdapter(KEY, SECRET, transport=transport)
    assert adapter.live_writes_enabled is False
    for call in (
        lambda: adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("1"), price=Decimal("1"),
                                    client_order_id="x1"),
        lambda: adapter.place_market(symbol="ETHUSDT", side="SELL", quantity=Decimal("1"), client_order_id="x2"),
        lambda: adapter.place_batch_limits([LimitOrderRequest("ETHUSDT", "SELL", Decimal("1"), Decimal("1"), "x3")]),
        lambda: adapter.cancel(symbol="ETHUSDT", order_id="1"),
        lambda: adapter.cancel_many(symbol="ETHUSDT", order_ids=["1"]),
        lambda: adapter.cancel_all_open("ETHUSDT"),
    ):
        with pytest.raises(AccidentalOrderRiskError):
            call()
    assert transport.calls == []


def test_order_test_allowed_in_dry_run():
    transport = ScriptedTransport()
    clock = FakeClock()
    transport.add("GET", "/api/v1/time", _resp({"serverTime": int(clock.t * 1000)}))
    transport.add("POST", "/api/v1/spot/orderTest", _resp({}))
    adapter = ToobitSpotAdapter(KEY, SECRET, transport=transport, clock=clock)
    adapter.test_order(symbol="ETHUSDT", side="BUY", order_type="LIMIT", quantity=Decimal("0.01"),
                       price=Decimal("1500"))
    call = transport.calls_to("POST", "/api/v1/spot/orderTest")[0]
    params = _assert_signed(call)
    assert params["type"] == "LIMIT" and params["quantity"] == "0.01" and params["price"] == "1500"
    assert "newClientOrderId" not in params


def test_order_test_market_buy_sends_quote_amount_as_quantity(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/orderTest", _resp({}))
    adapter.test_order(symbol="ETHUSDT", side="BUY", order_type="MARKET", quote_amount=Decimal("12"))
    params = _params(transport.calls_to("POST", "/api/v1/spot/orderTest")[0])
    assert params["quantity"] == "12" and "price" not in params and "timeInForce" not in params


# --------------------------------------------------------- market orders


def test_market_buy_is_quote_sized_and_market_sell_is_base_sized(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", _resp({**ORDER_NEW, "type": "MARKET", "status": "FILLED"}))
    adapter.place_market(symbol="ETHUSDT", side="BUY", quote_amount=Decimal("12.5"), client_order_id="mb1")
    adapter.place_market(symbol="ETHUSDT", side="SELL", quantity=Decimal("0.005"), client_order_id="ms1")
    buy, sell = (_params(c) for c in transport.calls_to("POST", "/api/v1/spot/order"))
    assert buy["quantity"] == "12.5" and buy["type"] == "MARKET" and "price" not in buy
    assert sell["quantity"] == "0.005" and sell["side"] == "SELL"
    with pytest.raises(ValueError):
        adapter.place_market(symbol="ETHUSDT", side="BUY", quantity=Decimal("1"), client_order_id="bad")
    with pytest.raises(ValueError):
        adapter.place_market(symbol="ETHUSDT", side="SELL", quote_amount=Decimal("1"), client_order_id="bad")


def test_client_order_id_length_enforced(env):
    adapter, _, _ = env
    with pytest.raises(ValueError):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("1"), price=Decimal("1"),
                            client_order_id="x" * 33)


# ------------------------------------------------- unknown outcome handling


def test_timeout_on_create_queries_by_client_id_and_returns_existing_order(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", TransportTimeout("read timeout"))
    transport.add("GET", "/api/v1/spot/order", _resp(ORDER_NEW))
    info = adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                               client_order_id="tsiABC")
    assert info.order_id == "1001"
    assert len(transport.calls_to("POST", "/api/v1/spot/order")) == 1  # never resent
    q = _params(transport.calls_to("GET", "/api/v1/spot/order")[0])
    assert q["origClientOrderId"] == "tsiABC"


def test_5xx_on_create_with_order_not_visible_raises_uncertain_and_never_resends(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", _resp({"msg": "bad gateway"}, status=502))
    transport.add("GET", "/api/v1/spot/order", _resp({"code": -2013, "msg": "Order does not exist."}, status=400))
    with pytest.raises(ExchangeOrderStateUncertain):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                            client_order_id="tsiABC")
    assert len(transport.calls_to("POST", "/api/v1/spot/order")) == 1


def test_creation_timeout_code_is_unknown_outcome(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", _resp({"code": -1146, "msg": "Order creation timeout"}, status=400))
    transport.add("GET", "/api/v1/spot/order", _resp({**ORDER_NEW, "status": "FILLED", "executedQty": "0.01"}))
    info = adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                               client_order_id="tsiABC")
    assert info.status == "FILLED"


def test_uncertain_create_with_failing_query_reraises_original(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", TransportTimeout("t"))
    transport.add("GET", "/api/v1/spot/order", TransportTimeout("t"))
    from tg_signal_ingest.exchange import ExchangeNetworkError

    with pytest.raises(ExchangeNetworkError):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                            client_order_id="tsiABC")


def test_duplicate_client_id_returns_existing_order(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", _resp({"code": -1141, "msg": "Duplicate clientOrderId"}, status=400))
    transport.add("GET", "/api/v1/spot/order", _resp(ORDER_NEW))
    info = adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                               client_order_id="tsiABC")
    assert info.order_id == "1001"


def test_definitive_rejections_are_not_resolved(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", _resp({"code": -1131, "msg": "Balance insufficient"}, status=400))
    with pytest.raises(ExchangeInsufficientBalance):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                            client_order_id="tsiABC")
    assert transport.calls_to("GET", "/api/v1/spot/order") == []


# --------------------------------------------------------------- 429 / -1021


def test_read_429_waits_for_reset_header_then_retries(env):
    adapter, transport, clock = env
    reset_ms = int((clock.t + 2) * 1000)
    transport.add(
        "GET", "/api/v1/account",
        _resp({"code": -1003, "msg": "Too many requests"}, status=429, headers={"x-api-limit-reset-timestamp": str(reset_ms)}),
        _resp({"balances": [{"coin": "USDT", "total": "20", "free": "15", "locked": "5"}]}),
    )
    balances = adapter.get_balances()
    assert balances[0].asset == "USDT" and balances[0].free == Decimal("15") and balances[0].locked == Decimal("5")
    assert clock.slept and abs(sum(clock.slept) - 2.0) < 0.01


def test_write_429_raises_and_sets_cooldown_without_retry(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", _resp({"code": -1015, "msg": "Too many new orders"}, status=429))
    with pytest.raises(ExchangeRateLimitError) as exc:
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                            client_order_id="tsiABC")
    assert exc.value.retry_after_s and exc.value.retry_after_s > 0
    assert len(transport.calls_to("POST", "/api/v1/spot/order")) == 1
    # During the cooldown a write is refused locally (nothing sent).
    with pytest.raises(ExchangeRateLimitError):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                            client_order_id="tsiABD")
    assert len(transport.calls_to("POST", "/api/v1/spot/order")) == 1


def test_read_429_gives_up_after_bounded_retries(env):
    adapter, transport, _ = env
    transport.add("GET", "/api/v1/account", _resp({"code": -1003, "msg": "x"}, status=429))
    with pytest.raises(ExchangeRateLimitError):
        adapter.get_balances()
    assert len(transport.calls_to("GET", "/api/v1/account")) == 3  # 1 + max_read_retries


def test_timestamp_error_on_read_resyncs_once(env):
    adapter, transport, _ = env
    transport.add(
        "GET", "/api/v1/account",
        _resp({"code": -1021, "msg": "Timestamp outside recvWindow"}, status=400),
        _resp({"balances": []}),
    )
    assert adapter.get_balances() == []
    assert len(transport.calls_to("GET", "/api/v1/time")) == 2


def test_timestamp_error_on_write_is_not_retried(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/order", _resp({"code": -1021, "msg": "ts"}, status=400))
    with pytest.raises(ExchangeTimestampError):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                            client_order_id="tsiABC")
    assert len(transport.calls_to("POST", "/api/v1/spot/order")) == 1


def test_write_without_server_time_is_refused_locally():
    transport = ScriptedTransport()
    transport.add("GET", "/api/v1/time", TransportTimeout("t"))
    adapter = ToobitSpotAdapter(KEY, SECRET, transport=transport, live_writes_enabled=True)
    with pytest.raises(ExchangeClockUnavailable):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("1"), price=Decimal("1"),
                            client_order_id="x1")
    assert transport.calls_to("POST", "/api/v1/spot/order") == []


# ------------------------------------------------------------ batch orders


def _batch_reqs(n=2):
    return [
        LimitOrderRequest("ETHUSDT", "SELL", Decimal("0.005"), Decimal("2100") + i, f"t{i}-abc") for i in range(n)
    ]


def test_batch_orders_json_body_signed_query(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/batchOrders", _resp({"code": 0, "result": [
        {"code": 0, "order": {**ORDER_NEW, "orderId": "2001", "clientOrderId": "t0-abc", "side": "SELL"}},
        {"code": -1136, "msg": "Order quantity lower than the minimum."},
    ]}))
    results = adapter.place_batch_limits(_batch_reqs())
    call = transport.calls_to("POST", "/api/v1/spot/batchOrders")[0]
    assert call["headers"]["Content-Type"] == "application/json"
    _assert_signed(call)
    body = json.loads(call["body"])
    assert [b["newClientOrderId"] for b in body] == ["t0-abc", "t1-abc"]
    assert body[0]["price"] == "2100" and body[0]["quantity"] == "0.005" and body[0]["type"] == "LIMIT"
    assert results[0].ok and results[0].order.order_id == "2001"
    assert not results[1].ok and isinstance(results[1].error, ExchangePrecisionError)


def test_batch_limits_validation(env):
    adapter, _, _ = env
    with pytest.raises(ValueError):
        adapter.place_batch_limits(_batch_reqs(21))
    mixed = [_batch_reqs(1)[0], LimitOrderRequest("BTCUSDT", "SELL", Decimal("1"), Decimal("1"), "zz")]
    with pytest.raises(ValueError):
        adapter.place_batch_limits(mixed)
    dup = _batch_reqs(1) * 2
    with pytest.raises(ValueError):
        adapter.place_batch_limits(dup)


def test_batch_timeout_resolves_each_item_by_client_id(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/batchOrders", TransportTimeout("t"))

    def lookup(method, url, headers, body):
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        if q["origClientOrderId"] == "t0-abc":
            return _resp({**ORDER_NEW, "orderId": "2001", "clientOrderId": "t0-abc"})
        return _resp({"code": -2013, "msg": "Order does not exist."}, status=400)

    transport.add("GET", "/api/v1/spot/order", lookup)
    results = adapter.place_batch_limits(_batch_reqs())
    assert results[0].ok and results[0].order.order_id == "2001"
    assert isinstance(results[1].error, ExchangeOrderStateUncertain)
    assert len(transport.calls_to("POST", "/api/v1/spot/batchOrders")) == 1
    assert transport.calls_to("POST", "/api/v1/spot/order") == []


def test_batch_signature_rejection_falls_back_to_singles(env):
    adapter, transport, _ = env
    transport.add("POST", "/api/v1/spot/batchOrders", _resp({"code": -1022, "msg": "Signature invalid"}, status=400))
    transport.add("POST", "/api/v1/spot/order", _resp({**ORDER_NEW, "side": "SELL"}))
    results = adapter.place_batch_limits(_batch_reqs())
    assert all(r.ok for r in results)
    assert len(transport.calls_to("POST", "/api/v1/spot/order")) == 2


# ----------------------------------------------------------------- cancel


def test_cancel_by_client_id_and_not_open_maps_to_not_found(env):
    adapter, transport, _ = env
    transport.add(
        "DELETE", "/api/v1/spot/order",
        _resp({**ORDER_NEW, "status": "CANCELED"}),
        _resp({"code": -1139, "msg": "Order has been filled."}, status=400),
    )
    info = adapter.cancel(symbol="ETHUSDT", client_order_id="tsiABC")
    assert info.status == "CANCELED"
    assert _params(transport.calls_to("DELETE", "/api/v1/spot/order")[0])["clientOrderId"] == "tsiABC"
    with pytest.raises(ExchangeOrderNotFound):
        adapter.cancel(symbol="ETHUSDT", order_id="1001")


def test_cancel_timeout_code_is_uncertain(env):
    adapter, transport, _ = env
    transport.add("DELETE", "/api/v1/spot/order", _resp({"code": -1147, "msg": "cancel timeout"}, status=400))
    with pytest.raises(ExchangeServerError):
        adapter.cancel(symbol="ETHUSDT", order_id="1001")


def test_cancel_many_reports_per_item_failures(env):
    adapter, transport, _ = env
    transport.add("DELETE", "/api/v1/spot/cancelOrderByIds",
                  _resp({"code": 0, "result": [{"orderId": "2", "code": -2013}]}))
    failures = adapter.cancel_many(symbol="ETHUSDT", order_ids=["1", "2"])
    assert set(failures) == {"2"} and isinstance(failures["2"], ExchangeOrderNotFound)
    assert _params(transport.calls_to("DELETE", "/api/v1/spot/cancelOrderByIds")[0])["ids"] == "1,2"


def test_cancel_all_open_requires_symbol(env):
    adapter, transport, _ = env
    transport.add("DELETE", "/api/v1/spot/openOrders", _resp({"success": True}))
    adapter.cancel_all_open("ethusdt")
    assert _params(transport.calls_to("DELETE", "/api/v1/spot/openOrders")[0])["symbol"] == "ETHUSDT"
    with pytest.raises(ValueError):
        adapter.cancel_all_open("")


# ------------------------------------------------------------------ reads


def test_exchange_info_filters_and_registry(env):
    adapter, transport, _ = env
    f = adapter.get_symbol_filters("ethusdt")
    assert f.tick_size == Decimal("0.01") and f.step_size == Decimal("0.0001")
    assert f.min_qty == Decimal("0.0001") and f.min_notional == Decimal("5") and f.min_amount == Decimal("5")
    assert f.base_asset == "ETH" and f.quote_asset == "USDT" and f.tradable
    assert adapter.get_symbol_filters("HALTUSDT").tradable is False
    rules = adapter.symbols.get("ETHUSDT")
    assert rules.quantize_quantity(Decimal("0.123456")) == Decimal("0.1234")
    with pytest.raises(ExchangeSymbolError):
        adapter.get_symbol_filters("NOPEUSDT")
    # cached: a single initial load + one forced refresh for the unknown symbol
    assert len(transport.calls_to("GET", "/api/v1/exchangeInfo")) == 2


def test_effective_min_notional_is_max_of_min_notional_and_trade_amount():
    entry = {**EXCHANGE_INFO["symbols"][0]}
    entry["filters"] = [
        {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
        {"filterType": "LOT_SIZE", "minQty": "0.001", "stepSize": "0.001"},
        {"filterType": "MIN_NOTIONAL", "minNotional": "1"},
        {"filterType": "TRADE_AMOUNT", "minAmount": "5"},
    ]
    assert parse_symbol_filters(entry).min_notional == Decimal("5")


def test_prices(env):
    adapter, transport, _ = env
    transport.add(
        "GET", "/quote/v1/ticker/price",
        _resp([{"s": "ETHUSDT", "p": "2000.5"}]),
        _resp([{"s": "ETHUSDT", "p": "2000.5"}, {"s": "BTCUSDT", "p": "90000"}, {"s": "BAD", "p": "0"}]),
    )
    assert adapter.get_price("ETHUSDT") == Decimal("2000.5")
    assert adapter.get_prices() == {"ETHUSDT": Decimal("2000.5"), "BTCUSDT": Decimal("90000")}
    assert _params(transport.calls_to("GET", "/quote/v1/ticker/price")[0]) == {"symbol": "ETHUSDT"}


def test_trades_filter_by_order_and_parse_commission(env):
    adapter, transport, _ = env
    transport.add("GET", "/api/v1/account/trades", _resp([
        {"id": "1", "symbol": "ETHUSDT", "orderId": "1001", "price": "2000", "qty": "0.006",
         "commission": "0.000006", "commissionAsset": "ETH", "time": "1700000000000", "isBuyer": True,
         "isMaker": True, "fee": {"feeCoinId": "ETH", "fee": "0.000006"}, "feeAmount": "0.000006"},
        {"id": "2", "symbol": "ETHUSDT", "orderId": "9999", "price": "2000", "qty": "1", "commission": "0",
         "commissionAsset": "USDT", "isBuyer": False},
    ]))
    fills = adapter.get_trades(symbol="ETHUSDT", order_id="1001")
    assert len(fills) == 1
    f = fills[0]
    assert f.side == "BUY" and f.qty == Decimal("0.006") and f.commission == Decimal("0.000006")
    assert f.commission_asset == "ETH" and f.quote_qty == Decimal("12.000")
    assert _params(transport.calls_to("GET", "/api/v1/account/trades")[0])["symbol"] == "ETHUSDT"
    legacy = adapter.my_trades(symbol="ETHUSDT", order_id="1001")
    assert legacy[0]["isBuyer"] is True and legacy[0]["commissionAsset"] == "ETH"


def test_fill_falls_back_to_fee_fields():
    f = parse_fill({"id": "1", "symbol": "X", "orderId": "1", "price": "1", "qty": "2", "isBuyer": False,
                    "feeAmount": "0.01", "feeCoinId": "usdt"})
    assert f.commission == Decimal("0.01") and f.commission_asset == "USDT" and f.side == "SELL"


def test_open_orders_history_and_balance_validation(env):
    adapter, transport, _ = env
    transport.add("GET", "/api/v1/spot/openOrders", _resp([ORDER_NEW]))
    transport.add("GET", "/api/v1/spot/tradeOrders",
                  _resp([{**ORDER_NEW, "status": "CANCELED", "cumulativeQuoteQty": "-1"}]))
    transport.add("GET", "/api/v1/account", _resp({"balances": [
        {"coin": "USDT", "free": "1", "locked": "0"}, {"coin": "USDT", "free": "1", "locked": "0"},
    ]}))
    assert adapter.get_open_orders("ETHUSDT")[0].order_id == "1001"
    hist = adapter.get_order_history(symbol="ETHUSDT")
    assert hist[0].status == "CANCELED" and hist[0].cumulative_quote_qty == Decimal("0")
    from tg_signal_ingest.exchange import ExchangeUnexpectedResponse

    with pytest.raises(ExchangeUnexpectedResponse):
        adapter.get_balances()


def test_query_not_found_maps_to_order_not_found(env):
    adapter, transport, _ = env
    transport.add("GET", "/api/v1/spot/order", _resp({"code": -2013, "msg": "Order does not exist."}, status=400))
    with pytest.raises(ExchangeOrderNotFound):
        adapter.get_order(symbol="ETHUSDT", order_id="1")


# ------------------------------------------------------------ error table


@pytest.mark.parametrize(
    ("code", "context", "expected"),
    [
        (-1003, "read", ExchangeRateLimitError),
        (-1015, "create", ExchangeRateLimitError),
        (-1121, "create", ExchangeSymbolError),
        (-1141, "create", ExchangeOrderRejected),  # ExchangeDuplicateOrder subclasses it
        (-1142, "cancel", ExchangeOrderNotFound),
        (-1145, "cancel", ExchangeOrderRejected),
        (-1147, "cancel", ExchangeServerError),
        (-1149, "create", ExchangeOrderRejected),
        (-1194, "create", ExchangeOrderRejected),
        (-2010, "create", ExchangeOrderRejected),
        (-2013, "query", ExchangeOrderNotFound),
        (-2013, "create", ExchangeOrderStateUncertain),
        (-2014, "read", ExchangeAuthError),
        (-1022, "read", ExchangeAuthError),
        (-2016, "create", ExchangeSymbolError),
        (-1007, "create", ExchangeServerError),
        (-1136, "create", ExchangePrecisionError),
        (-1131, "create", ExchangeInsufficientBalance),
    ],
)
def test_error_mapping(code, context, expected):
    assert isinstance(map_error(code, "m", http_status=400, context=context), expected)


def test_5xx_maps_to_server_error():
    assert isinstance(map_error(None, "x", http_status=503), ExchangeServerError)
