"""D6: startup + periodic reconciliation for path-1 trades, in every state (offline FakeExchange)."""

from __future__ import annotations

from decimal import Decimal

from tests.test_path1_engine import Env
from tg_signal_ingest.trading.trade_manager import TradeManager
from tg_signal_ingest.trading.trade_store import TradeStore

D = Decimal


class Notes:
    def __init__(self):
        self.items: list[tuple[str, str]] = []

    def notify_trade(self, trade, key, text, **extra):
        self.items.append((key, text))

    def notify_intent(self, intent, key, text):
        self.items.append((key, text))

    def keys(self):
        return [k for k, _ in self.items]


def _restart(env, cfg, notes=None):
    """New TradeManager over the same DB + a new adapter instance on the same venue state."""

    env.fx = env.fx.restart()
    env.engine.client = env.fx
    tm = TradeManager(cfg.trading, TradeStore(env.repo.db, cfg.trading), engine=env.engine, client=env.fx,
                      notifier=notes, clock=lambda: env.mono, now=lambda: env.now)
    env.engine.trade_manager = tm
    env.tm = tm
    return tm


def _lose_plan(env, trade):
    env.repo.db.conn.execute("DELETE FROM exit_plans WHERE trade_id = ?", (trade["trade_id"],))
    env.tm.store.update_trade_state(trade["trade_id"], "position_open", note="simulated crash: exit state lost")


def test_entry_filled_but_no_tps_placed_places_them_on_startup(cfg, repo):
    env = Env(cfg, repo)
    env.fx.inject("batch", "network_before")  # crash-like: the TP batch never reached the exchange
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    trade = env.trade(intent)
    assert env.fx.get_open_orders("BTCUSDT") == []
    _lose_plan(env, trade)
    _restart(env, cfg).recover_on_startup()
    assert env.trade(intent)["trade_state"] == "exits_active"
    assert sorted(o.price for o in env.fx.get_open_orders("BTCUSDT")) == [D("110"), D("120")]


def test_tps_exist_but_state_lost_are_adopted_not_duplicated(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    ids = {o.order_id for o in env.fx.get_open_orders("BTCUSDT")}
    _lose_plan(env, env.trade(intent))
    _restart(env, cfg).recover_on_startup()
    assert {o.order_id for o in env.fx.get_open_orders("BTCUSDT")} == ids
    assert len(env.fx.state.orders) == 3  # entry + 2 TPs, nothing new


def test_one_tp_filled_while_down_with_state_intact(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.fx.set_price("BTCUSDT", "111")  # TP1 fills while the bot is down (no tick delivered)
    _restart(env, cfg).recover_on_startup()
    trade = env.trade(intent)
    assert trade["trade_state"] == "exits_active" and D(trade["tp1_sold_qty"]) == D("0.0999")
    assert [o.price for o in env.fx.get_open_orders("BTCUSDT")] == [D("120")]


def test_one_tp_filled_and_state_lost_adopts_filled_and_working_tp(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.fx.set_price("BTCUSDT", "111")
    _lose_plan(env, env.trade(intent))
    _restart(env, cfg).recover_on_startup()
    trade = env.trade(intent)
    assert trade["trade_state"] == "exits_active" and D(trade["tp1_sold_qty"]) == D("0.0999")
    assert len(env.fx.state.orders) == 3
    env.tick("94")  # SL still covers the rest
    assert env.trade(intent)["trade_state"] == "closed" and env.fx.free("BTC") == 0


def test_sl_crossed_while_down_is_executed_on_startup(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.fx.set_price("BTCUSDT", "94")
    _restart(env, cfg).recover_on_startup()
    trade = env.trade(intent)
    assert trade["trade_state"] == "closed" and trade["sl_state"] == "completed"
    assert env.fx.free("BTC") == 0 and env.fx.get_open_orders("BTCUSDT") == []


def test_interrupted_sl_resumes_on_startup(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.fx.inject("get_balances", "server_error", times=50)
    env.tick("94")
    assert env.trade(intent)["trade_state"] == "sl_selling"
    assert env.tm.store.buy_block_reason()  # failed SL blocks new BUYs
    env.fx.clear_faults()
    _restart(env, cfg).recover_on_startup()
    assert env.trade(intent)["trade_state"] == "closed" and env.fx.free("BTC") == 0
    assert env.tm.store.buy_block_reason() in (None, "")


def test_partial_entry_on_startup_cancels_rest_and_protects(cfg, repo):
    env = Env(cfg, repo, price="101")
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    env.fx.fill(order_id=intent["exchange_order_id"], qty=D("0.15"))
    env.later()
    _restart(env, cfg).recover_on_startup()
    entry = env.fx.order(order_id=intent["exchange_order_id"])
    assert entry.status == "CANCELED" and entry.executed_qty == D("0.15")
    plan = env.plan(intent)
    assert plan["state"] == "active" and D(plan["protected_qty"]) == D("0.1498")
    assert env.trade(intent)["trade_state"] == "exits_active"


def test_periodic_reconcile_replaces_externally_cancelled_tp(cfg, repo):
    env = Env(cfg, repo)
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    plan = env.plan(intent)
    env.fx.cancel(symbol="BTCUSDT", client_order_id=plan["tp1_coid"])
    env.tm.reconcile_all_open()
    plan = env.plan(intent)
    assert plan["tp1_coid"].endswith("-tp1r1") and env.fx.order(client_order_id=plan["tp1_coid"]).is_open
    assert env.trade(intent)["trade_state"] == "exits_active"


def test_orphan_bot_order_is_reported_and_left_untouched(cfg, repo):
    env = Env(cfg, repo)
    env.fx.set_balance("BTC", "1")
    env.fx.place_limit(symbol="BTCUSDT", side="SELL", quantity=D("0.1"), price=D("150"),
                       client_order_id="x0123456789abcdef012345-tp1")
    env.fx.place_limit(symbol="BTCUSDT", side="SELL", quantity=D("0.1"), price=D("160"),
                       client_order_id="manual-order")
    notes = Notes()
    _restart(env, cfg, notes).recover_on_startup()
    orphans = [t for k, t in notes.items if k == "EXIT_ORPHAN_ORDER"]
    assert len(orphans) == 1 and "x0123456789abcdef012345-tp1" in orphans[0]
    assert len(env.fx.get_open_orders("BTCUSDT")) == 2


def test_balance_short_is_alerted_once(cfg, repo):
    env = Env(cfg, repo)
    notes = Notes()
    intent = env.signal(entry="100", stop="95", tp1="110", tp2="120")
    plan = env.plan(intent)
    env.fx.cancel(symbol="BTCUSDT", client_order_id=plan["tp2_coid"])
    env.fx.place_market(symbol="BTCUSDT", side="SELL", quantity=D("0.0999"), client_order_id="manual-sell")
    tm = _restart(env, cfg, notes)
    tm.exits.max_tp_replacements = 0
    tm.reconcile_all_open()
    tm.reconcile_all_open()
    assert notes.keys().count("EXIT_BALANCE_SHORT") == 1
