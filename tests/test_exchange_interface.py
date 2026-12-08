"""Exchange-neutral interface: error re-rooting, symbol rules, legacy compat layer."""

from __future__ import annotations

import inspect
import pkgutil
from decimal import Decimal

import pytest

import tg_signal_ingest.exchange as exchange
from tg_signal_ingest.exchange import (
    Balance,
    BatchItemResult,
    ExchangeAdapter,
    ExchangeConfigError,
    ExchangeOrderNotFound,
    ExchangeUnexpectedResponse,
    Fill,
    LimitOrderRequest,
    OrderInfo,
    SymbolFilters,
    SymbolRules,
    SymbolRulesRegistry,
    chunk_batch,
    client_supports,
    floor_to_step,
    normalize_status,
)
from tg_signal_ingest.exchange import errors as neutral
from tg_signal_ingest.mexc import errors as mexc_errors
from tg_signal_ingest.mexc.symbols import SymbolValidationError as MexcSymbolValidationError
from tg_signal_ingest.trading.balance import parse_account

# ---------------------------------------------------------------- errors

_PAIRS = [
    ("MexcConfigError", "ExchangeConfigError"),
    ("MexcAuthError", "ExchangeAuthError"),
    ("MexcPermissionError", "ExchangePermissionError"),
    ("MexcSymbolError", "ExchangeSymbolError"),
    ("MexcPrecisionError", "ExchangePrecisionError"),
    ("MexcInsufficientBalance", "ExchangeInsufficientBalance"),
    ("MexcRateLimitError", "ExchangeRateLimitError"),
    ("MexcWafError", "ExchangeWafError"),
    ("MexcTimestampError", "ExchangeTimestampError"),
    ("MexcClockError", "ExchangeClockError"),
    ("MexcClockUnavailable", "ExchangeClockUnavailable"),
    ("MexcNetworkError", "ExchangeNetworkError"),
    ("MexcServerError", "ExchangeServerError"),
    ("MexcUnexpectedResponse", "ExchangeUnexpectedResponse"),
    ("MexcOrderRejected", "ExchangeOrderRejected"),
    ("MexcOrderNotFound", "ExchangeOrderNotFound"),
    ("MexcOrderStateUncertain", "ExchangeOrderStateUncertain"),
    ("MexcDuplicateOrder", "ExchangeDuplicateOrder"),
]


@pytest.mark.parametrize(("legacy", "neutral_name"), _PAIRS)
def test_every_legacy_error_is_caught_by_its_neutral_class(legacy: str, neutral_name: str) -> None:
    legacy_cls = getattr(mexc_errors, legacy)
    neutral_cls = getattr(neutral, neutral_name)
    assert issubclass(legacy_cls, neutral_cls)
    assert issubclass(legacy_cls, mexc_errors.MexcError)
    assert issubclass(legacy_cls, neutral.ExchangeError)
    with pytest.raises(neutral_cls):
        raise legacy_cls("boom")


def test_legacy_constructor_keywords_survive_rerooting() -> None:
    dup = mexc_errors.MexcDuplicateOrder("dup", client_order_id="tsi1", code=-1141, http_status=400)
    assert (dup.client_order_id, dup.code, dup.http_status, dup.cooldown_set_s) == ("tsi1", -1141, 400, None)
    rl = mexc_errors.MexcRateLimitError("slow", retry_after_s=2.5, http_status=429)
    assert rl.retry_after_s == 2.5 and rl.http_status == 429
    waf = mexc_errors.MexcWafError("waf", retry_after_s=60)
    assert waf.retry_after_s == 60
    # duplicate is a (terminal-looking) rejection on both hierarchies
    assert isinstance(dup, mexc_errors.MexcOrderRejected)
    assert isinstance(dup, neutral.ExchangeOrderRejected)


def test_symbol_validation_error_is_dual_rooted() -> None:
    assert issubclass(MexcSymbolValidationError, neutral.SymbolValidationError)
    assert issubclass(MexcSymbolValidationError, mexc_errors.MexcSymbolError)
    # local validation failures stay non-retryable symbol errors on both roots
    assert issubclass(neutral.SymbolValidationError, neutral.ExchangeSymbolError)


def test_accidental_order_guard_is_one_class_on_both_import_paths() -> None:
    assert mexc_errors.AccidentalOrderRiskError is neutral.AccidentalOrderRiskError
    assert issubclass(neutral.AccidentalOrderRiskError, neutral.ExchangeError)


def test_strategy_modules_import_no_venue_package() -> None:
    import tg_signal_ingest.trading.engine as engine_mod
    import tg_signal_ingest.trading.trade_manager as tm_mod

    for module in (engine_mod, tm_mod):
        for line in inspect.getsource(module).splitlines():
            stripped = line.strip()
            if stripped.startswith(("import ", "from ")):
                assert ".mexc" not in stripped and "toobit" not in stripped, (module.__name__, stripped)


def test_mexc_only_classes_stay_out_of_the_neutral_namespace() -> None:
    for name in ("MexcCliError", "MexcCliUnavailable", "MexcCliIncompatible", "MexcCliConfirmationRequired"):
        assert not hasattr(neutral, name)
        assert issubclass(getattr(mexc_errors, name), neutral.ExchangeError)


def test_exchange_package_never_imports_a_venue_package() -> None:
    import tg_signal_ingest.exchange as pkg

    for info in pkgutil.iter_modules(pkg.__path__):
        module = __import__(f"{pkg.__name__}.{info.name}", fromlist=["_"])
        source = inspect.getsource(module)
        for line in source.splitlines():
            stripped = line.strip()
            if stripped.startswith(("import ", "from ")):
                assert "mexc" not in stripped and "toobit" not in stripped, (info.name, stripped)


# ---------------------------------------------------------------- symbols


def _filters(**overrides: object) -> SymbolFilters:
    base: dict[str, object] = {
        "symbol": "BTCUSDT",
        "base_asset": "BTC",
        "quote_asset": "USDT",
        "tradable": True,
        "tick_size": Decimal("0.01"),
        "step_size": Decimal("0.0001"),
        "min_qty": Decimal("0.0001"),
        "max_qty": Decimal("100"),
        "min_notional": Decimal("5"),
        "min_amount": Decimal("5"),
        "max_amount": Decimal("200000"),
    }
    base.update(overrides)
    return SymbolFilters(**base)  # type: ignore[arg-type]


def test_floor_to_step_handles_non_power_of_ten_ticks() -> None:
    assert floor_to_step(Decimal("101.37"), Decimal("0.5")) == Decimal("101.0")
    assert floor_to_step(Decimal("1234"), Decimal("5")) == Decimal("1230")
    assert floor_to_step(Decimal("0.123456"), Decimal("0.001")) == Decimal("0.123")
    assert str(floor_to_step(Decimal("1E+1"), Decimal("1"))) == "10"


def test_rules_quantize_down_and_validate_limit() -> None:
    rules = SymbolRules(_filters())
    assert rules.quantize_price(Decimal("65000.129")) == Decimal("65000.12")
    assert rules.quantize_quantity(Decimal("0.00019")) == Decimal("0.0001")
    rules.validate_order(
        side="BUY", order_type="LIMIT", quantity=Decimal("0.001"), quote_amount=None, price=Decimal("65000")
    )
    with pytest.raises(neutral.SymbolValidationError, match="below minimum"):
        rules.validate_order(
            side="BUY", order_type="LIMIT", quantity=Decimal("0.0001"), quote_amount=None, price=Decimal("100")
        )
    with pytest.raises(neutral.SymbolValidationError, match="tick size"):
        rules.validate_order(
            side="SELL", order_type="LIMIT", quantity=Decimal("0.001"), quote_amount=None, price=Decimal("65000.001")
        )
    with pytest.raises(neutral.SymbolValidationError, match="step size"):
        rules.validate_order(
            side="SELL", order_type="LIMIT", quantity=Decimal("0.00015"), quote_amount=None, price=Decimal("65000")
        )


def test_rules_market_buy_is_quote_sized_and_market_sell_is_base_sized() -> None:
    rules = SymbolRules(_filters())
    rules.validate_order(side="BUY", order_type="MARKET", quantity=None, quote_amount=Decimal("10"), price=None)
    with pytest.raises(neutral.SymbolValidationError, match="quote amount"):
        rules.validate_order(side="BUY", order_type="MARKET", quantity=Decimal("1"), quote_amount=None, price=None)
    rules.validate_order(side="SELL", order_type="MARKET", quantity=Decimal("0.01"), quote_amount=None, price=None)
    with pytest.raises(neutral.SymbolValidationError, match="base quantity"):
        rules.validate_order(side="SELL", order_type="MARKET", quantity=None, quote_amount=Decimal("10"), price=None)


def test_rules_reject_untradable_and_unknown_types() -> None:
    with pytest.raises(neutral.SymbolValidationError, match="not enabled"):
        SymbolRules(_filters(tradable=False)).validate_order(
            side="BUY", order_type="LIMIT", quantity=Decimal("1"), quote_amount=None, price=Decimal("10")
        )
    with pytest.raises(neutral.SymbolValidationError, match="does not support"):
        SymbolRules(_filters()).validate_order(
            side="BUY", order_type="STOP_LOSS", quantity=Decimal("1"), quote_amount=None, price=Decimal("10")
        )


def test_filters_reject_non_positive_steps() -> None:
    with pytest.raises(neutral.SymbolValidationError):
        _filters(tick_size=Decimal("0"))


def test_registry_caches_with_ttl() -> None:
    calls: list[str] = []
    now = [0.0]

    class Source:
        def get_symbol_filters(self, symbol: str) -> SymbolFilters:
            calls.append(symbol)
            return _filters(symbol=symbol)

    reg = SymbolRulesRegistry(Source(), ttl_s=10, clock=lambda: now[0])
    assert reg.get(" btcusdt ").symbol == "BTCUSDT"
    reg.get("BTCUSDT")
    assert calls == ["BTCUSDT"]
    now[0] = 11
    reg.get("BTCUSDT")
    assert calls == ["BTCUSDT", "BTCUSDT"]
    with pytest.raises(neutral.SymbolValidationError):
        reg.get("  ")


# ---------------------------------------------------------------- adapter


class MiniAdapter(ExchangeAdapter):
    name = "mini"

    def __init__(self) -> None:
        super().__init__()
        self.orders: dict[str, OrderInfo] = {}
        self.calls: list[tuple[str, dict]] = []

    def get_price(self, symbol: str) -> Decimal:
        return Decimal("65000.5")

    def get_prices(self) -> dict[str, Decimal]:
        return {"BTCUSDT": Decimal("65000.5"), "ETHUSDT": Decimal("3000")}

    def get_symbol_filters(self, symbol: str) -> SymbolFilters:
        return _filters(symbol=symbol)

    def place_limit(self, *, symbol, side, quantity, price, client_order_id, time_in_force="GTC") -> OrderInfo:
        self.calls.append(("limit", {"symbol": symbol, "side": side, "q": quantity, "p": price, "tif": time_in_force}))
        info = OrderInfo(symbol, "1001", client_order_id, side, "LIMIT", "NEW", price, quantity)
        self.orders[client_order_id] = info
        return info

    def place_market(self, *, symbol, side, client_order_id, quantity=None, quote_amount=None) -> OrderInfo:
        self.calls.append(("market", {"symbol": symbol, "side": side, "q": quantity, "quote": quote_amount}))
        return OrderInfo(symbol, "1002", client_order_id, side, "MARKET", "FILLED", None, quantity,
                         quantity or Decimal("0"), Decimal("10"))

    def place_batch_limits(self, orders):
        return [BatchItemResult(o, order=self.place_limit(**{
            "symbol": o.symbol, "side": o.side, "quantity": o.quantity, "price": o.price,
            "client_order_id": o.client_order_id})) for o in orders]

    def cancel(self, *, symbol, order_id=None, client_order_id=None) -> OrderInfo:
        self.calls.append(("cancel", {"order_id": order_id, "client_order_id": client_order_id}))
        if client_order_id not in self.orders:
            raise ExchangeOrderNotFound("unknown order", code=-2013)
        return OrderInfo(symbol, "1001", client_order_id, "BUY", "LIMIT", "CANCELED")

    def get_order(self, *, symbol, order_id=None, client_order_id=None) -> OrderInfo:
        self.calls.append(("get", {"order_id": order_id, "client_order_id": client_order_id}))
        return self.orders[client_order_id] if client_order_id else next(iter(self.orders.values()))

    def get_open_orders(self, symbol=None):
        return list(self.orders.values())

    def get_balances(self):
        return [Balance("USDT", Decimal("100.5"), Decimal("1")), Balance("BTC", Decimal("0"))]

    def get_trades(self, *, symbol, order_id=None, limit=1000):
        return [Fill(symbol, "1001", None, "BUY", Decimal("65000"), Decimal("0.001"),
                     commission=Decimal("0.065"), commission_asset="USDT", time_ms=5)]

    def subscribe_fills(self, callback):
        raise ExchangeConfigError("no fill stream")


def test_adapter_abc_requires_every_primitive() -> None:
    abstract = set(ExchangeAdapter.__abstractmethods__)
    assert abstract == {
        "get_price", "get_prices", "get_symbol_filters", "place_limit", "place_market",
        "place_batch_limits", "cancel", "get_order", "get_open_orders", "get_balances",
        "get_trades", "subscribe_fills",
    }
    with pytest.raises(TypeError):
        ExchangeAdapter()  # type: ignore[abstract]


def test_default_capabilities_are_conservative() -> None:
    a = MiniAdapter()
    assert a.supports_oco is False
    assert a.supports_attached_protection is False
    assert a.supports_fill_stream is False
    assert a.max_batch_orders == 20


def test_client_supports_defaults_differ_for_legacy_clients() -> None:
    class LegacyClient:
        pass

    assert client_supports(LegacyClient(), "supports_oco", legacy_default=True) is True
    assert client_supports(MiniAdapter(), "supports_oco", legacy_default=True) is False


def test_legacy_ticker_price_both_forms() -> None:
    a = MiniAdapter()
    assert a.ticker_price(symbol="btcusdt") == {"symbol": "BTCUSDT", "price": "65000.5"}
    assert a.ticker_price() == [
        {"symbol": "BTCUSDT", "price": "65000.5"},
        {"symbol": "ETHUSDT", "price": "3000"},
    ]


def test_legacy_account_is_fail_closed_until_trade_permission_verified() -> None:
    from tg_signal_ingest.trading.balance import BalanceError

    a = MiniAdapter()
    raw = a.account()
    assert raw["balances"][0] == {"asset": "USDT", "free": "100.5", "locked": "1"}
    with pytest.raises(BalanceError, match="canTrade"):
        parse_account(raw, fetched_at=0.0)
    a.mark_trade_permission(True)
    snap = parse_account(a.account(), fetched_at=0.0)
    assert snap.can_trade is True
    assert snap.balances["USDT"].free == Decimal("100.5")


def test_legacy_place_order_routes_limit_and_market() -> None:
    a = MiniAdapter()
    resp = a.place_order(symbol="BTCUSDT", side="buy", order_type="LIMIT", quantity=Decimal("0.001"),
                         price=Decimal("65000"), client_order_id="tsi-abc")
    assert resp["orderId"] == "1001" and resp["status"] == "NEW"
    assert resp["clientOrderId"] == "tsi-abc" and resp["executedQty"] == "0"
    assert a.calls[-1] == ("limit", {"symbol": "BTCUSDT", "side": "BUY", "q": Decimal("0.001"),
                                     "p": Decimal("65000"), "tif": "GTC"})
    resp = a.place_order(symbol="BTCUSDT", side="SELL", order_type="MARKET", quantity=Decimal("0.001"),
                         client_order_id="sl-1")
    assert resp["status"] == "FILLED" and resp["cumulativeQuoteQty"] == "10"
    with pytest.raises(ValueError, match="client_order_id"):
        a.place_order(symbol="BTCUSDT", side="BUY", order_type="LIMIT", quantity=Decimal("1"), price=Decimal("1"))
    with pytest.raises(ValueError, match="unsupported"):
        a.place_order(symbol="BTCUSDT", side="BUY", order_type="STOP_LOSS_LIMIT", client_order_id="x")


def test_legacy_cancel_and_query_translate_keywords_and_errors() -> None:
    a = MiniAdapter()
    a.place_order(symbol="BTCUSDT", side="BUY", order_type="LIMIT", quantity=Decimal("1"),
                  price=Decimal("10"), client_order_id="c1")
    assert a.query_order(symbol="BTCUSDT", order_id=None, orig_client_order_id="c1")["clientOrderId"] == "c1"
    assert a.cancel_order(symbol="BTCUSDT", order_id=None, orig_client_order_id="c1")["status"] == "CANCELED"
    with pytest.raises(ExchangeOrderNotFound) as info:
        a.cancel_order(symbol="BTCUSDT", order_id=None, orig_client_order_id="missing")
    assert info.value.code == -2013


def test_legacy_my_trades_shape_matches_store_add_fill() -> None:
    row = MiniAdapter().my_trades(symbol="BTCUSDT", order_id="1001", limit=1000)[0]
    assert row == {
        "symbol": "BTCUSDT", "orderId": "1001", "price": "65000", "qty": "0.001", "quoteQty": "65.000",
        "commission": "0.065", "commissionAsset": "USDT", "isBuyer": True, "isMaker": False, "time": 5,
    }


def test_legacy_all_orders_without_history_raises_neutral_unexpected() -> None:
    with pytest.raises(ExchangeUnexpectedResponse, match="order history"):
        MiniAdapter().all_orders(symbol="BTCUSDT", start_time_ms=0, end_time_ms=1, limit=1000)


def test_adapter_symbols_registry_feeds_strategy_meta_surface() -> None:
    a = MiniAdapter()
    meta = a.symbols.get("BTCUSDT")
    assert meta is a.symbols.get("BTCUSDT")
    assert meta.quantize_price(Decimal("1.239")) == Decimal("1.23")
    sentinel = object()
    a.symbols = sentinel
    assert a.symbols is sentinel


def test_order_info_helpers() -> None:
    info = OrderInfo("BTCUSDT", "1", "c", "BUY", "LIMIT", "PARTIALLY_FILLED", Decimal("10"), Decimal("2"),
                     Decimal("1"), Decimal("10"))
    assert info.average_price == Decimal("10")
    assert not info.is_terminal
    assert normalize_status("cancelled") == "CANCELED"
    assert normalize_status("") == "NEW"
    assert normalize_status("filled") == "FILLED"


def test_chunk_batch_groups_by_symbol_and_size() -> None:
    reqs = [LimitOrderRequest("BTCUSDT", "SELL", Decimal("1"), Decimal("1"), f"b{i}") for i in range(45)]
    reqs.append(LimitOrderRequest("ethusdt", "SELL", Decimal("1"), Decimal("1"), "e0"))
    chunks = chunk_batch(reqs, 20)
    assert [len(c) for c in chunks] == [20, 20, 5, 1]
    with pytest.raises(ValueError):
        chunk_batch(reqs, 0)


def test_public_namespace_exports() -> None:
    for name in exchange.__all__:
        assert hasattr(exchange, name), name
