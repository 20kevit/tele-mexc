"""Real TradingEngine + TradeManager running path-1 exits over the offline FakeExchange (no network)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tests.channel_template import channel_signal
from tg_signal_ingest.exchange.fake import FakeExchange, default_symbol
from tg_signal_ingest.normalize import message_to_record
from tg_signal_ingest.repository import QueueItem
from tg_signal_ingest.trading import TradingEngine
from tg_signal_ingest.trading.exits import exit_client_order_id
from tg_signal_ingest.trading.trade_manager import TradeManager
from tg_signal_ingest.trading.trade_store import TradeStore

D = Decimal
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


class Env:
    def __init__(self, cfg, repo, *, price="100", quote=20.0, usdt="1000"):
        self.fx = FakeExchange(clock=lambda: NOW.timestamp())
        self.fx.add_symbol(default_symbol("BTCUSDT", tick="0.01", step="0.0001", min_notional="5"), price)
        self.fx.set_balance("USDT", usdt)
        cfg.trading.order_quote_amount = quote
        cfg.trading.order_quote_amount_source = "test"
        cfg.trading.stop_loss_retry_backoff_s = (0.0,)
        self.repo = repo
        self.now = NOW
        self.engine = TradingEngine(cfg, repo, client=self.fx, now=lambda: self.now)
        self.engine.store.set_app_state_once("trading.activation_boundary_message_id", "0")
        self.mono = 1000.0
        self.tm = TradeManager(cfg.trading, TradeStore(repo.db, cfg.trading), engine=self.engine, client=self.fx,
                               clock=lambda: self.mono, now=lambda: self.now)
        self.engine.trade_manager = self.tm
        self.mid = 0

    def signal(self, **kw):
        self.mid += 1
        self.repo.upsert_message(message_to_record(100, _Msg(self.mid, channel_signal(**kw)), "live"))
        record = self.repo.get_message_raw(100, self.mid)
        item = QueueItem(queue_id=0, channel_id=100, message_id=self.mid, item_type="message", status="processing",
                         targets_version=0, attempts=0, available_at="", created_at="")
        return self.engine.process_item(item, record)

    def later(self, seconds=600):
        self.now += timedelta(seconds=seconds)
        self.mono += seconds

    def trade(self, intent):
        return self.tm.store.get_trade_by_intent(intent["intent_id"])

    def plan(self, intent):
        return self.tm.exits.store.get(self.trade(intent)["trade_id"])

    def tick(self, price):
        self.fx.set_price("BTCUSDT", price)
        self.tm.on_tick("BTCUSDT", D(price), self.mono)


@pytest.fixture
def env(cfg, repo):
    return Env(cfg, repo)


def test_entry_fill_places_two_native_tps_with_deterministic_ids(env):
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    trade = env.trade(intent)
    assert trade["trade_state"] == "exits_active"
    plan = env.plan(intent)
    assert plan["tp1_coid"] == exit_client_order_id(trade["signal_id"], "tp1")
    tp1 = env.fx.order(client_order_id=plan["tp1_coid"])
    tp2 = env.fx.order(client_order_id=plan["tp2_coid"])
    # 0.2 BTC bought, 0.0002 BTC fee → protected 0.1998 → 0.0999 / 0.0999
    assert (tp1.price, tp1.orig_qty, tp2.price, tp2.orig_qty) == (D("110"), D("0.0999"), D("120"), D("0.0999"))
    assert D(trade["tp1_allocated_qty"]) == D("0.0999")
    assert env.tm.store.buy_block_reason() in (None, "")


def test_full_cycle_tp1_then_sl_leaves_account_flat(env):
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.tick("110")  # TP1 fills on the fake
    env.tm.reconcile_all_open()
    assert env.trade(intent)["trade_state"] == "exits_active"
    assert D(env.trade(intent)["tp1_sold_qty"]) == D("0.0999")
    env.tick("94")  # SL: cancel TP2 → re-query → MARKET SELL the rest
    trade = env.trade(intent)
    assert trade["trade_state"] == "closed" and trade["sl_state"] == "completed"
    assert D(trade["sl_executed_qty"]) == D("0.0999")
    assert env.fx.free("BTC") == 0 and env.fx.get_open_orders("BTCUSDT") == []


def test_both_tps_fill_closes_trade(env):
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.tick("121")
    env.tm.reconcile_all_open()
    trade = env.trade(intent)
    assert trade["trade_state"] == "closed" and D(trade["tp2_sold_qty"]) == D("0.0999")


def test_three_usdt_trade_size_skips_signal_before_any_order(cfg, repo):
    env = Env(cfg, repo, quote=3.0)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    assert intent is None or intent.get("state") == "rejected"
    assert env.fx.state.orders == {}  # no BUY: nothing to protect, so nothing is bought
    assert env.tm.store.list_trades() == []


def test_partial_entry_cancels_remainder_and_protects_what_filled(cfg, repo):
    env = Env(cfg, repo, price="101")  # LIMIT BUY at 100 rests
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    assert env.trade(intent)["trade_state"] == "entry_active"
    env.fx.fill(order_id=intent["exchange_order_id"], qty=D("0.12"))
    env.later()
    env.tm.reconcile_all_open()
    entry = env.fx.order(order_id=intent["exchange_order_id"])
    assert entry.status == "CANCELED" and entry.executed_qty == D("0.12")
    plan = env.plan(intent)
    assert D(plan["protected_qty"]) == D("0.1198")  # 0.12 − 0.00012 fee, floored to step
    assert D(plan["tp1_qty"]) + D(plan["tp2_qty"]) == D("0.1198")
    assert env.trade(intent)["trade_state"] == "exits_active"


def test_restart_with_lost_plan_adopts_existing_tps(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    trade = env.trade(intent)
    before = {o.order_id for o in env.fx.get_open_orders("BTCUSDT")}
    repo.db.conn.execute("DELETE FROM exit_plans")
    env.tm.store.update_trade_state(trade["trade_id"], "position_open", note="simulated state loss")
    restarted = TradeManager(cfg.trading, TradeStore(repo.db, cfg.trading), engine=env.engine,
                             client=env.fx.restart(), clock=lambda: env.mono)
    restarted.recover_on_startup()
    assert {o.order_id for o in env.fx.get_open_orders("BTCUSDT")} == before
    assert restarted.store.get_trade(trade["trade_id"])["trade_state"] == "exits_active"


def test_valid_entry_but_impossible_split_is_skipped_with_reason(cfg, repo):
    env = Env(cfg, repo, quote=10.0)  # 0.1 BTC entry is fine; 0.0499 BTC × SL 95 = 4.74 < minNotional 5
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    assert env.fx.state.orders == {}
    row = repo.db.conn.execute("SELECT state, reject_reason FROM order_intents").fetchone()
    assert row["state"] == "rejected" and "skipped before entry" in row["reject_reason"]
    assert "TP1/TP2 split" in row["reject_reason"] and "would be needed" in row["reject_reason"]
    assert intent is not None  # the returned dict is the pre-rejection snapshot; the DB row is authoritative
    assert cfg.trading.order_quote_amount == 10.0  # never raised automatically
