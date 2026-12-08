"""Brief §5 gaps for path 1: conditional entry, idempotency, fees, 429, stale ticks (offline)."""

from __future__ import annotations

from decimal import Decimal

from tests.test_path1_engine import Env
from tg_signal_ingest.exchange.fake import default_symbol
from tg_signal_ingest.repository import QueueItem
from tg_signal_ingest.trading.exits import split_protected_qty

D = Decimal


def test_conditional_entry_waits_for_trigger_then_enters_and_protects(cfg, repo):
    env = Env(cfg, repo, price="90")  # below Entry 100 and below trigger 99.97 (3 ticks of 0.01)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    trade = env.trade(intent)
    assert trade["entry_mode"] == "conditional" and D(trade["trigger_price"]) == D("99.97")
    assert env.fx.state.orders == {}
    env.tick("99.96")
    assert env.fx.state.orders == {}  # D3: price >= trigger is required
    env.fx.set_price("BTCUSDT", "99.98")
    env.tm.on_tick("BTCUSDT", D("99.98"), env.mono)  # trigger crossed: LIMIT BUY at Entry 100 → fills at 99.98
    trade = env.trade(intent)
    assert trade["trade_state"] == "exits_active"
    assert len(env.fx.get_open_orders("BTCUSDT")) == 2


def test_duplicate_telegram_delivery_creates_one_entry_and_one_plan(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    record = repo.get_message_raw(100, env.mid)
    item = QueueItem(queue_id=0, channel_id=100, message_id=env.mid, item_type="message", status="processing",
                     targets_version=0, attempts=1, available_at="", created_at="")
    env.engine.process_item(item, record)
    env.tm.reconcile_all_open()
    buys = [o for o in env.fx.state.orders.values() if o.side == "BUY"]
    assert len(buys) == 1
    assert repo.db.conn.execute("SELECT COUNT(*) FROM exit_plans").fetchone()[0] == 1
    assert env.trade(intent)["trade_state"] == "exits_active"


def test_split_with_quote_asset_fee_protects_whole_executed_qty():
    s = split_protected_qty(D("0.2"), D("0"), D("0.0001"))
    assert (s.protected_qty, s.tp1_qty, s.tp2_qty) == (D("0.2"), D("0.1"), D("0.1"))
    odd = split_protected_qty(D("0.0003"), D("0"), D("0.0001"))
    assert (odd.tp1_qty, odd.tp2_qty) == (D("0.0001"), D("0.0002"))  # remainder goes to TP2, all on step


def test_rate_limited_tp_batch_is_retried_by_reconciliation(cfg, repo):
    env = Env(cfg, repo)
    env.fx.inject("batch", "rate_limit")  # the whole TP batch gets a 429; the entry is unaffected
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    assert env.trade(intent)["trade_state"] == "exits_placing"
    assert env.fx.get_open_orders("BTCUSDT") == []
    assert env.tm.store.buy_block_reason()  # no working TP yet → new BUYs blocked
    env.tm.reconcile_all_open()
    assert env.trade(intent)["trade_state"] == "exits_active"
    coids = [o.client_order_id for o in env.fx.state.orders.values() if o.side == "SELL"]
    assert len(coids) == 2 == len(set(coids))
    assert env.tm.store.buy_block_reason() in (None, "")


def test_rate_limit_during_sl_is_retried_with_backoff(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.fx.inject("get_balances", "rate_limit", times=1)
    env.tick("94")
    trade = env.trade(intent)
    assert trade["trade_state"] == "closed" and env.fx.free("BTC") == 0


def test_stale_tick_never_triggers_the_stop_loss(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.fx.set_price("BTCUSDT", "94")
    env.tm.on_tick("BTCUSDT", D("94"), env.mono - 3600)  # an hour-old observation
    assert env.trade(intent)["trade_state"] == "exits_active"
    env.tm.reconcile_all_open()  # reconciliation re-reads the live price and acts
    assert env.trade(intent)["trade_state"] == "closed"


def test_min_notional_tranche_check_uses_sl_price(cfg, repo):
    env = Env(cfg, repo, quote=12.0)
    env.fx.add_symbol(default_symbol("BTCUSDT", tick="0.01", step="0.0001", min_notional="5"), "100")
    # 0.12 BTC → 0.0599/0.06; at SL 80 the TP1 tranche is 4.79 < 5 → skip; at SL 95 it would pass
    env.signal(entry="100", stop="80", tp1="110", tp2="120")
    assert env.fx.state.orders == {}
    row = repo.db.conn.execute("SELECT reject_reason FROM order_intents ORDER BY rowid DESC").fetchone()
    assert "at SL 80" in row["reject_reason"]
    env.signal(entry="100", stop="95", tp1="110", tp2="121")
    assert any(o.side == "BUY" for o in env.fx.state.orders.values())
