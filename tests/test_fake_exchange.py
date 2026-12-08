"""Offline FakeExchange behaviour + real TradingEngine entry leg against it (no network)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tests.channel_template import channel_signal
from tg_signal_ingest.exchange import (
    ExchangeInsufficientBalance,
    ExchangeNetworkError,
    ExchangeOrderNotFound,
    ExchangeOrderStateUncertain,
    ExchangeRateLimitError,
    ExchangeServerError,
)
from tg_signal_ingest.exchange.base import LimitOrderRequest
from tg_signal_ingest.exchange.fake import FakeExchange, FakeExchangeState, default_symbol
from tg_signal_ingest.normalize import message_to_record
from tg_signal_ingest.repository import QueueItem
from tg_signal_ingest.trading import TradingEngine
from tg_signal_ingest.trading.trade_manager import TradeManager
from tg_signal_ingest.trading.trade_store import TradeStore


def _fx(price="2000", usdt="100", eth="0", **kw) -> FakeExchange:
    fx = FakeExchange(clock=lambda: 1_700_000_000.0, **kw)
    fx.add_symbol(default_symbol("ETHUSDT"), price)
    fx.set_balance("USDT", usdt)
    fx.set_balance("ETH", eth)
    return fx


# ------------------------------------------------------------ order matching


def test_limit_buy_rests_then_fills_on_price_cross_with_base_fee():
    fx = _fx()
    o = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    assert o.status == "NEW"
    assert fx.free("USDT") == Decimal("80.1") and fx.locked_balance("USDT") == Decimal("19.9")
    assert fx.set_price("ETHUSDT", "1995") == []
    fills = fx.set_price("ETHUSDT", "1989")
    assert len(fills) == 1 and fills[0].price == Decimal("1990")  # resting order fills at its limit
    assert fills[0].commission == Decimal("0.00001") and fills[0].commission_asset == "ETH"
    assert fx.get_order(symbol="ETHUSDT", client_order_id="e1").status == "FILLED"
    assert fx.free("ETH") == Decimal("0.00999") and fx.locked_balance("USDT") == 0


def test_marketable_limit_fills_immediately_at_better_price():
    fx = _fx(price="1980")
    o = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("2000"),
                       client_order_id="e1")
    assert o.status == "FILLED" and o.cumulative_quote_qty == Decimal("19.80")
    assert fx.free("USDT") == Decimal("80.20")  # price improvement refunded


def test_market_buy_by_quote_and_market_sell_by_base():
    fx = _fx()
    b = fx.place_market(symbol="ETHUSDT", side="BUY", quote_amount=Decimal("12"), client_order_id="m1")
    assert b.status == "FILLED" and b.executed_qty == Decimal("0.0060")
    s = fx.place_market(symbol="ETHUSDT", side="SELL", quantity=Decimal("0.0059"), client_order_id="m2")
    assert s.status == "FILLED"
    trades = fx.get_trades(symbol="ETHUSDT", order_id=s.order_id)
    assert trades[0].commission_asset == "USDT" and trades[0].commission == Decimal("0.0118")


def test_partial_fills_accumulate():
    fx = _fx(partial_fill_fraction=Decimal("0.5"))
    fx.set_balance("ETH", "0.02")
    o = fx.place_limit(symbol="ETHUSDT", side="SELL", quantity=Decimal("0.01"), price=Decimal("2100"),
                       client_order_id="tp1")
    fx.set_price("ETHUSDT", "2100")
    assert fx.get_order(symbol="ETHUSDT", order_id=o.order_id).status == "PARTIALLY_FILLED"
    assert fx.get_order(symbol="ETHUSDT", order_id=o.order_id).executed_qty == Decimal("0.005")
    fx.set_price("ETHUSDT", "2101")
    final = fx.get_order(symbol="ETHUSDT", order_id=o.order_id)
    assert final.status == "FILLED" and final.executed_qty == Decimal("0.01")


def test_explicit_partial_fill_then_cancel_refunds_remaining_lock():
    fx = _fx()
    o = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    fx.fill(order_id=o.order_id, qty=Decimal("0.004"))
    c = fx.cancel(symbol="ETHUSDT", client_order_id="e1")
    assert c.status == "CANCELED" and c.executed_qty == Decimal("0.004")
    assert fx.locked_balance("USDT") == 0 and fx.free("USDT") == Decimal("100") - Decimal("0.004") * 1990
    with pytest.raises(ExchangeOrderNotFound):
        fx.cancel(symbol="ETHUSDT", order_id=o.order_id)


def test_validation_and_balance_errors():
    fx = _fx(usdt="5")
    with pytest.raises(ExchangeInsufficientBalance):
        fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    from tg_signal_ingest.exchange import SymbolValidationError

    with pytest.raises(SymbolValidationError):  # below min notional 5
        fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.001"), price=Decimal("1990"),
                       client_order_id="e2")
    with pytest.raises(SymbolValidationError):  # off-step quantity
        fx.test_order(symbol="ETHUSDT", side="BUY", order_type="LIMIT", quantity=Decimal("0.00011"),
                      price=Decimal("1990"))


def test_client_id_unique_among_open_orders_only():
    fx = _fx()
    first = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                           client_order_id="dup")
    again = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                           client_order_id="dup")
    assert again.order_id == first.order_id  # duplicate resolved to the existing open order
    fx.cancel(symbol="ETHUSDT", order_id=first.order_id)
    reused = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                            client_order_id="dup")
    assert reused.order_id != first.order_id


def test_batch_and_fill_callbacks():
    fx = _fx(eth="0.02")
    seen = []
    unsubscribe = fx.subscribe_fills(seen.append)
    results = fx.place_batch_limits([
        LimitOrderRequest("ETHUSDT", "SELL", Decimal("0.005"), Decimal("2100"), "t1"),
        LimitOrderRequest("ETHUSDT", "SELL", Decimal("0.005"), Decimal("2200"), "t2"),
    ])
    assert all(r.ok for r in results)
    fx.set_price("ETHUSDT", "2150")
    assert [f.client_order_id for f in seen] == ["t1"]
    unsubscribe()
    fx.set_price("ETHUSDT", "2200")
    assert len(seen) == 1
    with pytest.raises(ValueError):
        fx.place_batch_limits([LimitOrderRequest("ETHUSDT", "SELL", Decimal("1"), Decimal("1"), f"x{i}")
                               for i in range(21)])


# ------------------------------------------------------------ fault injection


def test_network_before_on_create_is_uncertain_and_nothing_placed():
    fx = _fx()
    fx.inject("place", "network_before")
    with pytest.raises(ExchangeOrderStateUncertain):
        fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    with pytest.raises(ExchangeOrderNotFound):
        fx.get_order(symbol="ETHUSDT", client_order_id="e1")
    assert fx.free("USDT") == Decimal("100")


def test_network_after_on_create_resolves_to_existing_order():
    fx = _fx()
    fx.inject("place", "network_after")
    o = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    assert o.status == "NEW" and fx.get_order(symbol="ETHUSDT", client_order_id="e1").order_id == o.order_id


def test_hidden_after_create_becomes_visible_after_lag():
    fx = _fx()
    fx.inject("place", "hidden_after", hidden_queries=2)
    with pytest.raises(ExchangeOrderStateUncertain):
        fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    for _ in range(2):
        with pytest.raises(ExchangeOrderNotFound):
            fx.get_order(symbol="ETHUSDT", client_order_id="e1")
    assert fx.get_order(symbol="ETHUSDT", client_order_id="e1").status == "NEW"


def test_rate_limit_and_server_error_apply_nothing():
    fx = _fx()
    fx.inject("place", "rate_limit")
    with pytest.raises(ExchangeRateLimitError) as exc:
        fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    assert exc.value.retry_after_s == 1.0
    fx.inject("get_balances", "server_error")
    with pytest.raises(ExchangeServerError):
        fx.get_balances()
    fx.inject("get_order", "network_after")
    with pytest.raises(ExchangeNetworkError):
        fx.get_order(symbol="ETHUSDT", client_order_id="e1")
    assert fx.get_open_orders("ETHUSDT") == []


def test_cancel_network_after_applies_cancel():
    fx = _fx()
    o = fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                       client_order_id="e1")
    fx.inject("cancel", "network_after")
    with pytest.raises(ExchangeNetworkError):
        fx.cancel(symbol="ETHUSDT", order_id=o.order_id)
    assert fx.get_order(symbol="ETHUSDT", order_id=o.order_id).status == "CANCELED"


# ------------------------------------------------------------ restart / persistence


def test_restart_keeps_venue_state_and_json_round_trip(tmp_path):
    fx = _fx()
    fx.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                   client_order_id="e1")
    fx.set_price("ETHUSDT", "1985")
    restarted = fx.restart()
    assert restarted is not fx and restarted.state is fx.state
    assert restarted.get_order(symbol="ETHUSDT", client_order_id="e1").status == "FILLED"
    path = tmp_path / "fake.json"
    fx.state.save(path)
    loaded = FakeExchange(FakeExchangeState.load(path))
    assert loaded.get_order(symbol="ETHUSDT", client_order_id="e1").executed_qty == Decimal("0.01")
    assert loaded.free("ETH") == fx.free("ETH")
    assert loaded.get_trades(symbol="ETHUSDT")[0].commission == Decimal("0.00001")
    assert loaded.get_symbol_filters("ETHUSDT").step_size == Decimal("0.0001")


def test_legacy_compat_surface():
    fx = _fx()
    acct = fx.account()
    assert acct["canTrade"] is True and {"asset": "USDT", "free": "100", "locked": "0"} in acct["balances"]
    placed = fx.place_order(symbol="ETHUSDT", side="BUY", order_type="LIMIT", client_order_id="e1",
                            quantity=Decimal("0.01"), price=Decimal("2000"))
    assert placed["status"] == "FILLED"
    q = fx.query_order(symbol="ETHUSDT", orig_client_order_id="e1")
    assert q["executedQty"] == "0.01"
    trades = fx.my_trades(symbol="ETHUSDT", order_id=placed["orderId"])
    assert trades[0]["isBuyer"] is True and trades[0]["commissionAsset"] == "ETH"
    assert fx.ticker_price("ETHUSDT") == {"symbol": "ETHUSDT", "price": "2000"}


# ------------------------------------------------------------ real engine, entry leg

NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)


class _Msg:
    def __init__(self, mid, text):
        self.id = mid
        self.message = text
        self.date = NOW - timedelta(seconds=20)
        self.edit_date = None
        self.media = None

    def to_dict(self):
        return {}


def _item(mid: int) -> QueueItem:
    return QueueItem(queue_id=0, channel_id=100, message_id=mid, item_type="message", status="processing",
                     targets_version=0, attempts=0, available_at="", created_at="")


def test_real_engine_entry_leg_runs_offline_against_fake_exchange(cfg, repo):
    fx = FakeExchange(clock=lambda: NOW.timestamp())
    fx.add_symbol(default_symbol("BTCUSDT", tick="0.01", step="0.0001", min_notional="5"), "100")
    fx.set_balance("USDT", "1000")
    cfg.trading.order_quote_amount = 20.0
    cfg.trading.order_quote_amount_source = "test"
    engine = TradingEngine(cfg, repo, client=fx, now=lambda: NOW)
    engine.store.set_app_state_once("trading.activation_boundary_message_id", "0")
    tm = TradeManager(cfg.trading, TradeStore(repo.db, cfg.trading), engine=engine, client=fx)
    engine.trade_manager = tm

    repo.upsert_message(message_to_record(100, _Msg(1, channel_signal(entry="100", stop="95")), "live"))
    record = repo.get_message_raw(100, 1)
    intent = engine.process_item(_item(1), record)
    assert intent is not None and intent["exchange_order_id"]
    order = fx.order(order_id=intent["exchange_order_id"])
    assert order.side == "BUY" and order.order_type == "LIMIT" and order.price == Decimal("100")
    assert order.status == "FILLED"  # marketable at 100
    trade = tm.store.get_trade_by_intent(intent["intent_id"])
    assert trade is not None
    # The fill (and its base-asset fee) were synced from the fake's account trades.
    assert Decimal(trade["acquired_base_qty"]) == Decimal("0.2")
    assert fx.free("BTC") + fx.locked_balance("BTC") == Decimal("0.1998")
    assert trade["trade_state"] == "exits_active"  # path-1 TPs placed right after the fill
