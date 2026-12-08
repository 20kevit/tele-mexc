"""Path-1 exits (D2/D4/D5/D7) against the offline FakeExchange: sizing, TPs, bot-managed SL."""

from __future__ import annotations

from decimal import Decimal

import pytest

from tg_signal_ingest.db import Database
from tg_signal_ingest.exchange.fake import FakeExchange, default_symbol
from tg_signal_ingest.trading.exits import (
    ACTIVE,
    CLOSED,
    PLACING,
    SL_FAILED,
    UNPROTECTABLE,
    ExitPlanStore,
    Path1Exits,
    entry_sizing_problem,
    exit_client_order_id,
    min_quote_for_split,
    split_protected_qty,
)

D = Decimal
F = default_symbol("ETHUSDT", tick="0.01", step="0.0001", min_notional="5")


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "x.sqlite3")
    database.migrate()
    yield database
    database.close()


def _setup(db, *, eth="0.00999", usdt="0", notes=None, **kw):
    fx = FakeExchange(clock=lambda: 1_700_000_000.0)
    fx.add_symbol(F, "2000")
    fx.set_balance("ETH", eth)
    fx.set_balance("USDT", usdt)
    sleeps: list[float] = []
    alerts = notes if notes is not None else []
    ex = Path1Exits(fx, ExitPlanStore(db), notify=lambda p, k, t: alerts.append((k, t)), sleep=sleeps.append, **kw)
    return fx, ex, sleeps, alerts


def _protect(ex, qty="0.01", fee="0.00001", tp1="2100", tp2="2200", sl="1900", trade_id="t1"):
    return ex.protect(trade_id=trade_id, signal_id=f"-100:{trade_id}:0", symbol="ETHUSDT", executed_qty=D(qty),
                      base_fee=D(fee), tp1_price=D(tp1), tp2_price=D(tp2), sl_price=D(sl))


# ------------------------------------------------------------------ pure sizing


def test_split_floors_fee_adjusted_qty_to_step_and_halves():
    s = split_protected_qty(D("0.01"), D("0.00001"), D("0.0001"))
    assert s.protected_qty == D("0.0099") and s.tp1_qty == D("0.0049") and s.tp2_qty == D("0.0050")
    assert s.tp1_qty + s.tp2_qty == s.protected_qty


def test_entry_sizing_skips_when_tranche_below_min_notional_and_never_upsizes():
    common = dict(entry_price=D("2000"), tp1_price=D("2100"), tp2_price=D("2200"), sl_price=D("1900"),
                  filters=F, fee_rate=D("0.001"))
    problem = entry_sizing_problem(quote_amount=D("3"), **common)
    assert problem is not None and "below the exchange minimum" in problem
    problem = entry_sizing_problem(quote_amount=D("10"), **common)  # 0.005 ETH → 2×0.0024/0.0025 < 5 at SL
    assert problem is not None and "TP1/TP2 split" in problem and "SL" in problem
    assert entry_sizing_problem(quote_amount=D("12"), **common) is None
    need = min_quote_for_split(**common)
    assert D("10") < need <= D("12")
    assert entry_sizing_problem(quote_amount=need, **common) is None


def test_client_ids_are_deterministic_and_short():
    a = exit_client_order_id("-1001:55:0", "tp1")
    assert a == exit_client_order_id("-1001:55:0", "tp1") and a != exit_client_order_id("-1001:55:0", "tp2")
    assert len(exit_client_order_id("x" * 500, "tp2r2")) <= 32
    with pytest.raises(ValueError):
        exit_client_order_id("s", "bad role!")


# ------------------------------------------------------------------ TPs


def test_protect_places_two_limit_sells_in_one_batch_idempotently(db):
    fx, ex, _, _ = _setup(db)
    plan = _protect(ex)
    assert plan["state"] == ACTIVE
    tp1 = fx.order(client_order_id=plan["tp1_coid"])
    tp2 = fx.order(client_order_id=plan["tp2_coid"])
    assert (tp1.side, tp1.order_type, tp1.price, tp1.orig_qty) == ("SELL", "LIMIT", D("2100"), D("0.0049"))
    assert (tp2.price, tp2.orig_qty) == (D("2200"), D("0.005"))
    again = _protect(ex)
    assert again["tp1_order_id"] == plan["tp1_order_id"] and len(fx.get_open_orders("ETHUSDT")) == 2


def test_protect_adopts_existing_tps_after_state_loss(db, tmp_path):
    fx, ex, _, _ = _setup(db)
    plan = _protect(ex)
    other = Database(tmp_path / "fresh.sqlite3")
    other.migrate()
    try:
        ex2 = Path1Exits(fx.restart(), ExitPlanStore(other), sleep=lambda s: None)
        adopted = _protect(ex2)
        assert adopted["state"] == ACTIVE
        assert adopted["tp1_order_id"] == plan["tp1_order_id"] and adopted["tp2_order_id"] == plan["tp2_order_id"]
        assert len(fx.get_open_orders("ETHUSDT")) == 2
    finally:
        other.close()


def test_small_partial_entry_falls_back_to_single_tranche_or_unprotectable(db):
    fx, ex, _, alerts = _setup(db, eth="0.0040")
    plan = _protect(ex, qty="0.0040", fee="0.000004")
    assert plan["state"] == ACTIVE and D(plan["tp2_qty"]) == 0 and plan["tp2_coid"] is None
    assert D(plan["tp1_qty"]) == D("0.0039") and alerts[0][0] == "EXIT_SINGLE_TRANCHE"
    plan2 = _protect(ex, qty="0.0020", fee="0", trade_id="t2")
    assert plan2["state"] == UNPROTECTABLE and alerts[-1][0] == "EXIT_UNPROTECTABLE"


def test_uncertain_tp_create_is_resolved_by_client_id_not_resent(db):
    fx, ex, _, _ = _setup(db)
    fx.inject("place", "hidden_after", hidden_queries=1)
    plan = _protect(ex)
    assert plan["state"] == PLACING  # tp1 outcome unknown
    plan = ex.reconcile("t1", price=D("2000"))  # hidden lookup → NotFound would resend; lag=1 consumed already
    assert plan["state"] == ACTIVE
    coids = [o.client_order_id for o in fx.state.orders.values()]
    assert coids.count(plan["tp1_coid"]) == 1  # never duplicated


def test_network_before_on_batch_retries_with_same_ids(db):
    fx, ex, _, _ = _setup(db)
    fx.inject("batch", "network_before")
    plan = _protect(ex)
    assert plan["state"] == PLACING and fx.get_open_orders("ETHUSDT") == []
    plan = ex.reconcile("t1", price=D("2000"))
    assert plan["state"] == ACTIVE and len(fx.get_open_orders("ETHUSDT")) == 2


def test_tp1_fill_keeps_sl_for_the_rest_and_both_fills_close(db):
    fx, ex, _, alerts = _setup(db)
    _protect(ex)
    fx.set_price("ETHUSDT", "2100")
    plan = ex.reconcile("t1", price=D("2100"))
    assert plan["state"] == ACTIVE and plan["tp1_status"] == "FILLED"
    assert ex.remaining_qty(plan) == D("0.005") and plan["sl_price"] == "1900"
    fx.set_price("ETHUSDT", "2200")
    plan = ex.reconcile("t1", price=D("2200"))
    assert plan["state"] == CLOSED and alerts[-1][0] == "EXIT_CLOSED_BY_TP"


def test_externally_cancelled_tp_is_replaced_with_new_deterministic_id(db):
    fx, ex, _, _ = _setup(db)
    plan = _protect(ex)
    fx.cancel(symbol="ETHUSDT", client_order_id=plan["tp2_coid"])
    plan = ex.reconcile("t1", price=D("2000"))
    assert plan["state"] == ACTIVE and plan["tp2_coid"] == exit_client_order_id("-100:t1:0", "tp2r1")
    assert fx.order(client_order_id=plan["tp2_coid"]).is_open


# ------------------------------------------------------------------ stop-loss


def test_sl_cancels_tps_and_market_sells_rest_to_flat(db):
    fx, ex, _, alerts = _setup(db)
    _protect(ex)
    fx.set_price("ETHUSDT", "1890")
    plan = ex.on_price("t1", D("1890"))
    assert plan["state"] == CLOSED and D(plan["sl_sold_qty"]) == D("0.0099")
    assert fx.get_open_orders("ETHUSDT") == []
    assert fx.free("ETH") == D("0.00009")  # only the pre-existing rounding dust remains
    sell = fx.order(client_order_id=exit_client_order_id("-100:t1:0", "sl1"))
    assert (sell.side, sell.order_type) == ("SELL", "MARKET")
    assert [k for k, _ in alerts] == ["EXIT_SL_TRIGGERED", "EXIT_SL_DONE"]


def test_sl_counts_tp_that_filled_while_cancelling(db):
    fx, ex, _, _ = _setup(db)
    plan = _protect(ex)
    fx.fill(client_order_id=plan["tp1_coid"])  # TP1 fills between the trigger and our cancel
    plan = ex.on_price("t1", D("1890"))
    assert plan["state"] == CLOSED and plan["tp1_status"] == "FILLED"
    assert D(plan["sl_sold_qty"]) == D("0.005") and ex.remaining_qty(plan) == 0


def test_sl_partial_tp_fill_then_cancel_sells_only_the_rest(db):
    fx, ex, _, _ = _setup(db)
    plan = _protect(ex)
    fx.fill(client_order_id=plan["tp2_coid"], qty=D("0.002"))
    plan = ex.on_price("t1", D("1890"))
    assert plan["state"] == CLOSED and D(plan["tp2_executed"]) == D("0.002")
    assert D(plan["sl_sold_qty"]) == D("0.0079")


def test_sl_retries_with_backoff_then_alerts_and_reconcile_resumes(db):
    fx, ex, sleeps, alerts = _setup(db, max_retries=2, backoff_s=(1, 2))
    _protect(ex)
    fx.inject("get_balances", "server_error", times=3)
    plan = ex.on_price("t1", D("1890"))
    assert plan["state"] == SL_FAILED and sleeps == [1, 2]
    assert alerts[-1][0] == "EXIT_SL_FAILED"
    assert fx.get_open_orders("ETHUSDT") == []  # TPs already cancelled; SL keeps the whole remainder
    plan = ex.reconcile("t1")
    assert plan["state"] == CLOSED and D(plan["sl_sold_qty"]) == D("0.0099")


def test_sl_uncertain_market_sell_is_resolved_not_doubled(db):
    fx, ex, sleeps, _ = _setup(db)
    _protect(ex)
    fx.inject("place", "hidden_after", hidden_queries=1)
    plan = ex.on_price("t1", D("1890"))
    assert plan["state"] == CLOSED
    sells = [o for o in fx.state.orders.values() if o.order_type == "MARKET"]
    assert len(sells) == 1 and sells[0].executed_qty == D("0.0099")
    assert len(sleeps) >= 1


def test_sl_never_sells_more_than_the_bot_bought(db):
    fx, ex, _, _ = _setup(db, eth="5")  # the user holds unrelated ETH on the same account
    _protect(ex)
    ex.on_price("t1", D("1890"))
    assert fx.free("ETH") == D("5") - D("0.0099")


def test_sl_leaves_dust_as_residual(db):
    fx, ex, _, alerts = _setup(db)
    plan = _protect(ex)
    fx.fill(client_order_id=plan["tp1_coid"])
    fx.fill(client_order_id=plan["tp2_coid"], qty=D("0.0049"))  # 0.0001 left → 0.19 USDT < minNotional
    plan = ex.on_price("t1", D("1890"))
    assert plan["state"] == CLOSED and D(plan["residual_qty"]) == D("0.0001")
    assert alerts[-1][0] == "EXIT_SL_RESIDUAL"


def test_sl_resumes_after_restart_mid_sequence(db):
    fx, ex, _, _ = _setup(db)
    _protect(ex)
    fx.inject("get_price", "network_after", times=10)
    ex.max_retries = 0
    plan = ex.on_price("t1", D("1890"))
    assert plan["state"] == SL_FAILED
    fx.clear_faults()
    restarted = Path1Exits(fx.restart(), ExitPlanStore(db), sleep=lambda s: None)
    plan = restarted.reconcile("t1")
    assert plan["state"] == CLOSED and D(plan["sl_sold_qty"]) == D("0.0099")
