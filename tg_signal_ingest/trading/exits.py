"""Toobit "path 1" exits: two native LIMIT SELL take-profits + a bot-managed stop-loss.

Toobit Spot has no OCO and no stop order type (see
``docs/exchanges/TOOBIT_SPOT_API.md``), so the exits are:

* **Protected quantity**:
  ``floor_to_step(entry executedQty − entry commission paid in base, stepSize)``.
* **TP1 / TP2**: the protected quantity is split by ``tp1_allocation_pct``
  (default 50 %) into two native GTC LIMIT SELLs.  Both are placed in one
  ``batchOrders`` call with deterministic client ids (signal id + role).
* **Stop-loss**: the bot owns it.  When price ≤ SL (ticks or periodic
  reconciliation), it runs one sequence:
  cancel TPs → re-query their executedQty → read free base balance →
  MARKET SELL ``min(remaining, free)`` → verify.  The sequence is retried
  with backoff and alerts when it fails.  The SL price never moves.
* **Pre-entry sizing**: each tranche must clear ``minNotional`` at its TP
  price *and* at the SL price.  Otherwise the signal is skipped before any
  BUY.  The configured trade size is never increased.

Every exchange call goes through the neutral :class:`ExchangeAdapter`, so the
same code runs against :class:`ToobitSpotAdapter` and the offline
:class:`FakeExchange`.  All state is durable (``exit_plans`` table).  An
uncertain write is resolved by querying its deterministic client order id
and is never resent blindly.
"""

from __future__ import annotations

import hashlib
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from ..exchange.base import LimitOrderRequest, OrderInfo
from ..exchange.errors import (
    ExchangeError,
    ExchangeInsufficientBalance,
    ExchangeNetworkError,
    ExchangeOrderNotFound,
    ExchangeOrderStateUncertain,
    ExchangeRateLimitError,
    ExchangeServerError,
)
from ..exchange.symbols import SymbolFilters, floor_to_step

log = logging.getLogger(__name__)

ZERO = Decimal("0")

# Durable plan states.
PLACING = "placing"  # TPs being placed / not all confirmed yet (SL still monitored)
ACTIVE = "active"  # every non-zero TP is working or filled; SL monitored
SL_EXECUTING = "sl_executing"  # stop-loss sequence started (resumed after a restart)
SL_FAILED = "sl_failed"  # retries exhausted; alerted; reconciliation keeps retrying
CLOSED = "closed"  # flat (or only unsellable dust left, recorded as residual)
UNPROTECTABLE = "unprotectable"  # quantity too small for any exit order; operator alerted

OPEN_PLAN_STATES = (PLACING, ACTIVE, SL_EXECUTING, SL_FAILED)

#: Read by the live guard.  They are True only because step 4 (exits) and step 5
#: (D6 reconciliation) are implemented here and covered by
#: tests/test_path1_exits.py, test_path1_engine.py and test_path1_reconciliation.py.
PATH1_EXITS_READY = True
RECONCILIATION_READY = True
TP_ROLES = ("tp1", "tp2")
LIVE_ORDER_STATUSES = ("NEW", "PARTIALLY_FILLED", "PENDING_NEW")
DEAD_ORDER_STATUSES = ("CANCELED", "REJECTED", "EXPIRED", "PENDING_CANCEL_FAILED")

_TRANSIENT = (ExchangeNetworkError, ExchangeServerError, ExchangeRateLimitError, ExchangeOrderStateUncertain)


def _d(value: Any, default: Decimal = ZERO) -> Decimal:
    if value is None or value == "":
        return default
    try:
        out = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return default
    return out if out.is_finite() else default


def _s(value: Decimal | None) -> str | None:
    if value is None:
        return None
    text = format(value.normalize(), "f")
    return text if text not in ("-0",) else "0"


# ---------------------------------------------------------------- identities


def exit_client_order_id(signal_id: str, role: str) -> str:
    """Deterministic ≤32-char ASCII client id: ``x`` + 22 hex of the signal id + ``-`` + role.

    The same signal and role always give the same id, so restart
    reconciliation can find (adopt) orders that it placed before a crash.
    """

    if not role or len(role) > 8 or not role.replace("_", "").isalnum():
        raise ValueError(f"invalid exit role {role!r}")
    digest = hashlib.sha256(str(signal_id).encode("utf-8")).hexdigest()[:22]
    return f"x{digest}-{role}"


# ---------------------------------------------------------------- sizing (pure)


@dataclass(frozen=True)
class TrancheSplit:
    protected_qty: Decimal
    tp1_qty: Decimal
    tp2_qty: Decimal

    @property
    def single(self) -> bool:
        return self.tp2_qty == 0


def split_protected_qty(
    executed_qty: Decimal, base_fee: Decimal, step: Decimal, tp1_pct: Decimal = Decimal("50")
) -> TrancheSplit:
    """Protected qty = floor(executed − base fee, step), split into TP1/TP2 on the step grid."""

    protected = floor_to_step(max(ZERO, executed_qty - max(ZERO, base_fee)), step)
    pct = min(max(tp1_pct, ZERO), Decimal("100"))
    tp1 = floor_to_step(protected * pct / Decimal("100"), step)
    tp2 = protected - tp1
    return TrancheSplit(protected, tp1, tp2)


def _tranche_problem(
    label: str,
    qty: Decimal,
    tp_price: Decimal,
    sl_price: Decimal,
    filters: SymbolFilters,
) -> str | None:
    min_notional = filters.min_notional or ZERO
    if qty <= 0:
        return f"{label} quantity rounds to zero at step {filters.step_size}"
    if filters.min_qty and qty < filters.min_qty:
        return f"{label} quantity {qty} is below the minimum quantity {filters.min_qty}"
    if qty * tp_price < min_notional:
        return f"{label} notional {qty * tp_price} at TP {tp_price} is below minNotional {min_notional}"
    if qty * sl_price < min_notional:
        return f"{label} notional {qty * sl_price} at SL {sl_price} is below minNotional {min_notional}"
    return None


def split_problem(
    split: TrancheSplit, tp1_price: Decimal, tp2_price: Decimal, sl_price: Decimal, filters: SymbolFilters
) -> str | None:
    """Why the two tranches cannot both be placed and stopped out, or ``None``."""

    return _tranche_problem("TP1 tranche", split.tp1_qty, tp1_price, sl_price, filters) or _tranche_problem(
        "TP2 tranche", split.tp2_qty, tp2_price, sl_price, filters
    )


def entry_sizing_problem(
    *,
    quote_amount: Decimal,
    entry_price: Decimal,
    tp1_price: Decimal,
    tp2_price: Decimal,
    sl_price: Decimal,
    filters: SymbolFilters,
    fee_rate: Decimal,
    tp1_pct: Decimal = Decimal("50"),
) -> str | None:
    """Pre-entry check (D5): skip a signal whose 50/50 split cannot meet minNotional.

    It uses the *configured* quote amount and never suggests or applies a
    larger one.  The BUY commission is assumed to be charged in the base
    asset at ``fee_rate`` (worst case for the protected quantity).
    """

    if quote_amount <= 0 or entry_price <= 0:
        return "configured trade size or entry price is not positive"
    if not filters.tradable:
        return f"{filters.symbol} is not tradable"
    min_notional = filters.min_notional or ZERO
    est_qty = floor_to_step(quote_amount / entry_price, filters.step_size)
    if est_qty <= 0 or est_qty * entry_price < min_notional or (filters.min_qty and est_qty < filters.min_qty):
        return (
            f"trade size {quote_amount} buys {est_qty} {filters.base_asset} at entry {entry_price}, "
            f"below the exchange minimum (minNotional {min_notional}, minQty {filters.min_qty})"
        )
    split = split_protected_qty(est_qty, est_qty * max(fee_rate, ZERO), filters.step_size, tp1_pct)
    problem = split_problem(split, tp1_price, tp2_price, sl_price, filters)
    if problem is not None:
        return f"trade size {quote_amount} is too small for the TP1/TP2 split: {problem}"
    return None


def min_quote_for_split(
    *,
    entry_price: Decimal,
    tp1_price: Decimal,
    tp2_price: Decimal,
    sl_price: Decimal,
    filters: SymbolFilters,
    fee_rate: Decimal,
    tp1_pct: Decimal = Decimal("50"),
) -> Decimal:
    """Approximate smallest quote amount for which :func:`entry_sizing_problem` passes.

    Only used for operator messages and the startup check.  It never feeds
    back into the order size.
    """

    lo, hi = Decimal("0.01"), Decimal("1000000")
    if entry_sizing_problem(quote_amount=hi, entry_price=entry_price, tp1_price=tp1_price, tp2_price=tp2_price,
                            sl_price=sl_price, filters=filters, fee_rate=fee_rate, tp1_pct=tp1_pct):
        return hi
    for _ in range(60):
        mid = ((lo + hi) / 2).quantize(Decimal("0.01"))
        if mid in (lo, hi):
            break
        problem = entry_sizing_problem(quote_amount=mid, entry_price=entry_price, tp1_price=tp1_price,
                                       tp2_price=tp2_price, sl_price=sl_price, filters=filters,
                                       fee_rate=fee_rate, tp1_pct=tp1_pct)
        if problem is None:
            hi = mid
        else:
            lo = mid
    return hi


# ---------------------------------------------------------------- durable store


_PLAN_COLUMNS = (
    "trade_id", "signal_id", "symbol", "base_asset", "state", "entry_qty", "base_fee", "protected_qty",
    "tp1_price", "tp2_price", "sl_price", "tp1_qty", "tp2_qty", "tp1_coid", "tp2_coid", "tp1_order_id",
    "tp2_order_id", "tp1_status", "tp2_status", "tp1_executed", "tp2_executed", "tp1_prior_filled",
    "tp2_prior_filled", "tp1_replacements", "tp2_replacements", "sl_attempt", "sl_coid", "sl_coid_settled",
    "sl_sold_qty", "sl_reason", "residual_qty", "last_error", "created_at", "updated_at",
)


class ExitPlanStore:
    """``exit_plans`` rows (migration 26).  Decimals are stored as strings."""

    def __init__(self, db: Any, *, now: Callable[[], datetime] | None = None):
        self.db = db
        self._now = now or (lambda: datetime.now(UTC))

    def _ts(self) -> str:
        return self._now().isoformat(timespec="seconds").replace("+00:00", "Z")

    def get(self, trade_id: str) -> dict[str, Any] | None:
        row = self.db.conn.execute("SELECT * FROM exit_plans WHERE trade_id = ?", (trade_id,)).fetchone()
        return dict(row) if row is not None else None

    def list_open(self) -> list[dict[str, Any]]:
        marks = ", ".join("?" for _ in OPEN_PLAN_STATES)
        rows = self.db.conn.execute(
            f"SELECT * FROM exit_plans WHERE state IN ({marks}) ORDER BY created_at", OPEN_PLAN_STATES
        ).fetchall()
        return [dict(r) for r in rows]

    def create(self, **fields: Any) -> dict[str, Any]:
        """Insert once; an existing row for the trade is returned unchanged (idempotent)."""

        now = self._ts()
        values = {k: fields.get(k) for k in _PLAN_COLUMNS if k in fields}
        values.setdefault("created_at", now)
        values["updated_at"] = now
        for key, value in list(values.items()):
            if isinstance(value, Decimal):
                values[key] = _s(value)
        cols = ", ".join(values)
        marks = ", ".join("?" for _ in values)
        with self.db.transaction() as conn:
            conn.execute(f"INSERT OR IGNORE INTO exit_plans ({cols}) VALUES ({marks})", tuple(values.values()))
        plan = self.get(str(fields["trade_id"]))
        assert plan is not None
        return plan

    def update(self, trade_id: str, **fields: Any) -> dict[str, Any]:
        unknown = set(fields) - set(_PLAN_COLUMNS)
        if unknown:
            raise KeyError(f"unknown exit_plans columns: {sorted(unknown)}")
        fields["updated_at"] = self._ts()
        values = [(_s(v) if isinstance(v, Decimal) else v) for v in fields.values()]
        sets = ", ".join(f"{k} = ?" for k in fields)
        with self.db.transaction() as conn:
            conn.execute(f"UPDATE exit_plans SET {sets} WHERE trade_id = ?", (*values, trade_id))
        plan = self.get(trade_id)
        assert plan is not None
        return plan


# ---------------------------------------------------------------- controller


Notify = Callable[[dict[str, Any], str, str], None]


class Path1Exits:
    """Place, monitor, stop out and reconcile path-1 exits for one exchange adapter."""

    def __init__(
        self,
        adapter: Any,
        store: ExitPlanStore,
        *,
        notify: Notify | None = None,
        sleep: Callable[[float], None] = time.sleep,
        max_retries: int = 3,
        backoff_s: Sequence[float] = (1.0, 2.0, 4.0, 8.0),
        tp1_pct: Decimal = Decimal("50"),
        max_tp_replacements: int = 2,
    ):
        self.adapter = adapter
        self.store = store
        self._notify_cb = notify
        self._sleep = sleep
        self.max_retries = max(0, int(max_retries))
        self.backoff_s = tuple(backoff_s) or (1.0,)
        self.tp1_pct = Decimal(str(tp1_pct))
        self.max_tp_replacements = max(0, int(max_tp_replacements))
        self._balance_alerts: dict[str, str] = {}  # alert-on-change de-duplication

    # ------------------------------------------------------------ helpers

    def _notify(self, plan: dict[str, Any], key: str, text: str) -> None:
        log.warning("path1 %s %s: %s", plan.get("trade_id"), key, text)
        if self._notify_cb is None:
            return
        try:
            self._notify_cb(plan, key, text)
        except Exception as exc:  # noqa: BLE001 - alerts never block exits
            log.warning("path1 notify failed: %s", exc)

    def _filters(self, symbol: str) -> SymbolFilters:
        return self.adapter.get_symbol_filters(symbol)

    def _tp_remaining(self, plan: dict[str, Any], role: str) -> Decimal:
        return max(ZERO, _d(plan[f"{role}_qty"]) - _d(plan[f"{role}_prior_filled"]) - _d(plan[f"{role}_executed"]))

    def tp_filled(self, plan: dict[str, Any], role: str) -> Decimal:
        return _d(plan[f"{role}_prior_filled"]) + _d(plan[f"{role}_executed"])

    def remaining_qty(self, plan: dict[str, Any]) -> Decimal:
        """Protected quantity that has not been sold by a TP or the stop-loss yet."""

        sold = self.tp_filled(plan, "tp1") + self.tp_filled(plan, "tp2") + _d(plan["sl_sold_qty"])
        return max(ZERO, _d(plan["protected_qty"]) - sold)

    def working_tp_qty(self, plan: dict[str, Any]) -> Decimal:
        """Quantity covered by confirmed working TP orders."""

        return sum(
            (self._tp_remaining(plan, r) for r in TP_ROLES if plan.get(f"{r}_status") in LIVE_ORDER_STATUSES),
            ZERO,
        )

    def _record_order(self, plan: dict[str, Any], role: str, order: OrderInfo) -> dict[str, Any]:
        executed = max(_d(plan[f"{role}_executed"]), order.executed_qty)  # monotonic
        return self.store.update(
            plan["trade_id"],
            **{f"{role}_order_id": order.order_id, f"{role}_status": order.status, f"{role}_executed": executed},
        )

    # ------------------------------------------------------------ protect

    def protect(
        self,
        *,
        trade_id: str,
        signal_id: str,
        symbol: str,
        executed_qty: Decimal,
        base_fee: Decimal,
        tp1_price: Decimal,
        tp2_price: Decimal,
        sl_price: Decimal,
    ) -> dict[str, Any]:
        """Create (once) the plan for a terminal entry and place its TPs.  Idempotent."""

        plan = self.store.get(trade_id)
        if plan is None:
            filters = self._filters(symbol)
            split = split_protected_qty(executed_qty, base_fee, filters.step_size, self.tp1_pct)
            state = PLACING
            note = None
            problem = split_problem(split, tp1_price, tp2_price, sl_price, filters)
            if problem is not None:
                # The fill came in smaller than planned (e.g. partial entry).
                # Protect everything with one TP1 order if that order alone is valid.
                single = TrancheSplit(split.protected_qty, split.protected_qty, ZERO)
                single_problem = _tranche_problem("single tranche", single.tp1_qty, tp1_price, sl_price, filters)
                if single_problem is None:
                    note = f"50/50 split impossible ({problem}); whole quantity protected by TP1"
                    split = single
                else:
                    state = UNPROTECTABLE
                    note = f"no valid exit order possible: {single_problem}"
            plan = self.store.create(
                trade_id=trade_id,
                signal_id=signal_id,
                symbol=symbol,
                base_asset=filters.base_asset,
                state=state,
                entry_qty=executed_qty,
                base_fee=base_fee,
                protected_qty=split.protected_qty,
                tp1_price=tp1_price,
                tp2_price=tp2_price,
                sl_price=sl_price,
                tp1_qty=split.tp1_qty,
                tp2_qty=split.tp2_qty,
                tp1_coid=exit_client_order_id(signal_id, "tp1"),
                tp2_coid=exit_client_order_id(signal_id, "tp2") if split.tp2_qty > 0 else None,
                last_error=note,
            )
            if state == UNPROTECTABLE:
                self._notify(plan, "EXIT_UNPROTECTABLE", note or "unprotectable")
                return plan
            if note:
                self._notify(plan, "EXIT_SINGLE_TRANCHE", note)
        if plan["state"] == PLACING:
            plan = self.place_missing_tps(plan)
        return plan

    def place_missing_tps(self, plan: dict[str, Any]) -> dict[str, Any]:
        """Adopt TPs that already exist by client id; place only the missing ones (one batch)."""

        symbol = plan["symbol"]
        requests: list[tuple[str, LimitOrderRequest]] = []
        undecided = False
        for role in TP_ROLES:
            coid = plan.get(f"{role}_coid")
            if not coid or _d(plan[f"{role}_qty"]) <= 0:
                continue
            if plan.get(f"{role}_status") in ("FILLED", *LIVE_ORDER_STATUSES):
                continue
            try:
                order = self.adapter.get_order(symbol=symbol, client_order_id=coid)
            except ExchangeOrderNotFound:
                order = None
            except ExchangeError as exc:
                undecided = True
                plan = self.store.update(plan["trade_id"], last_error=f"{role} lookup failed: {exc}"[:500])
                continue
            if order is not None:
                plan = self._record_order(plan, role, order)
                if order.status in DEAD_ORDER_STATUSES:
                    plan = self._roll_tp_replacement(plan, role)
                    if plan.get(f"{role}_status") == "EXHAUSTED":
                        continue
                else:
                    continue  # adopted (working or filled)
            remaining = self._tp_remaining(plan, role)
            if remaining <= 0:
                continue
            requests.append(
                (
                    role,
                    LimitOrderRequest(
                        symbol=symbol,
                        side="SELL",
                        quantity=remaining,
                        price=_d(plan[f"{role}_price"]),
                        client_order_id=str(plan[f"{role}_coid"]),
                    ),
                )
            )
        if requests:
            try:
                results = self.adapter.place_batch_limits([req for _, req in requests])
            except ExchangeError as exc:
                # Whole-batch failure: outcome of each item is resolved by client id later.
                plan = self.store.update(plan["trade_id"], last_error=f"TP batch failed: {exc}"[:500])
                self._notify(plan, "EXIT_TP_PLACEMENT_RETRY", f"TP placement failed, will reconcile: {exc}")
                return plan
            for (role, _req), result in zip(requests, results, strict=False):
                if result.ok and result.order is not None:
                    plan = self._record_order(plan, role, result.order)
                    continue
                err = result.error
                if isinstance(err, _TRANSIENT):
                    undecided = True  # resolved by client id on the next pass
                    plan = self.store.update(plan["trade_id"], last_error=f"{role} uncertain: {err}"[:500])
                else:
                    plan = self.store.update(
                        plan["trade_id"], **{f"{role}_status": "REJECTED"}, last_error=f"{role} rejected: {err}"[:500]
                    )
                    self._notify(plan, "EXIT_TP_REJECTED", f"{role} rejected by the exchange: {err}")
        if not undecided and all(
            plan.get(f"{r}_status") in ("FILLED", "EXHAUSTED", *LIVE_ORDER_STATUSES)
            for r in TP_ROLES
            if plan.get(f"{r}_coid") and _d(plan[f"{r}_qty"]) > 0
        ):
            plan = self.store.update(plan["trade_id"], state=ACTIVE)
        return self._maybe_closed_by_tps(plan)

    def _roll_tp_replacement(self, plan: dict[str, Any], role: str) -> dict[str, Any]:
        """A TP died without us cancelling it: bank its fills, give it a new deterministic id."""

        count = int(plan[f"{role}_replacements"] or 0)
        prior = _d(plan[f"{role}_prior_filled"]) + _d(plan[f"{role}_executed"])
        if count >= self.max_tp_replacements:
            plan = self.store.update(
                plan["trade_id"], **{f"{role}_prior_filled": prior, f"{role}_executed": ZERO,
                                     f"{role}_status": "EXHAUSTED"},
                last_error=f"{role} cancelled externally {count + 1}x; not re-placed, stop-loss still covers it",
            )
            self._notify(plan, "EXIT_TP_EXHAUSTED", plan["last_error"])
            return plan
        new_role = f"{role}r{count + 1}"
        return self.store.update(
            plan["trade_id"],
            **{
                f"{role}_prior_filled": prior,
                f"{role}_executed": ZERO,
                f"{role}_replacements": count + 1,
                f"{role}_coid": exit_client_order_id(plan["signal_id"], new_role),
                f"{role}_order_id": None,
                f"{role}_status": None,
            },
        )

    def _maybe_closed_by_tps(self, plan: dict[str, Any]) -> dict[str, Any]:
        if plan["state"] in (PLACING, ACTIVE) and self.remaining_qty(plan) <= 0 and _d(plan["protected_qty"]) > 0:
            plan = self.store.update(plan["trade_id"], state=CLOSED, residual_qty=ZERO)
            self._notify(plan, "EXIT_CLOSED_BY_TP", "both take-profits filled; position flat")
        return plan

    # ------------------------------------------------------------ monitor

    def on_price(self, trade_id: str, price: Decimal) -> dict[str, Any] | None:
        """Price observation: start the stop-loss when price ≤ SL.  Returns the plan."""

        plan = self.store.get(trade_id)
        if plan is None:
            return None
        if plan["state"] in (PLACING, ACTIVE) and price <= _d(plan["sl_price"]):
            return self.stop_loss(trade_id, reason=f"price {price} <= SL {plan['sl_price']}")
        return plan

    def refresh_tps(self, plan: dict[str, Any]) -> dict[str, Any]:
        """Read each TP's latest status/executedQty (by client id)."""

        for role in TP_ROLES:
            coid = plan.get(f"{role}_coid")
            if not coid or plan.get(f"{role}_status") in (None, "EXHAUSTED", "REJECTED"):
                continue
            try:
                order = self.adapter.get_order(symbol=plan["symbol"], client_order_id=coid)
            except ExchangeOrderNotFound:
                continue
            plan = self._record_order(plan, role, order)
        return plan

    def reconcile(self, trade_id: str, *, price: Decimal | None = None) -> dict[str, Any] | None:
        """Periodic / startup pass: adopt, re-place, finish, or resume the stop-loss."""

        plan = self.store.get(trade_id)
        if plan is None:
            return None
        state = plan["state"]
        if state in (SL_EXECUTING, SL_FAILED):
            return self.stop_loss(trade_id, reason=plan.get("sl_reason") or "resume stop-loss")
        if state not in (PLACING, ACTIVE):
            return plan
        try:
            plan = self.refresh_tps(plan)
        except ExchangeError as exc:
            return self.store.update(trade_id, last_error=f"TP refresh failed: {exc}"[:500])
        plan = self._maybe_closed_by_tps(plan)
        if plan["state"] == CLOSED:
            return plan
        if price is None:
            try:
                price = self.adapter.get_price(plan["symbol"])
            except ExchangeError:
                price = None
        if price is not None and price <= _d(plan["sl_price"]):
            return self.stop_loss(trade_id, reason=f"reconcile: price {price} <= SL {plan['sl_price']}")
        plan = self._check_balance(plan)
        dead = [r for r in TP_ROLES if plan.get(f"{r}_status") in DEAD_ORDER_STATUSES]
        if plan["state"] == PLACING or dead:
            if dead:
                plan = self.store.update(trade_id, state=PLACING)
            plan = self.place_missing_tps(plan)
        return plan

    def _check_balance(self, plan: dict[str, Any]) -> dict[str, Any]:
        """Alert (once per change) when the account holds less base than the plan still covers."""

        try:
            balances = self.adapter.get_balances()
            step = self._filters(plan["symbol"]).step_size
        except ExchangeError:
            return plan
        held = ZERO
        for bal in balances:
            if bal.asset.upper() == str(plan["base_asset"]).upper():
                held = bal.total
                break
        remaining = self.remaining_qty(plan)
        if held + step <= remaining:
            text = f"balance short: holds {held} {plan['base_asset']} but {remaining} is still to be exited"
            if self._balance_alerts.get(plan["trade_id"]) != text:
                self._balance_alerts[plan["trade_id"]] = text
                plan = self.store.update(plan["trade_id"], last_error=text)
                self._notify(plan, "EXIT_BALANCE_SHORT", text + " (manual sale or transfer?)")
        return plan

    def find_orphans(self, known_client_ids: set[str], prefixes: Sequence[str] = ("x",)) -> list[OrderInfo]:
        """Open orders that look bot-owned (client id prefix) but belong to no known plan/intent."""

        out: list[OrderInfo] = []
        for order in self.adapter.get_open_orders(None):
            coid = order.client_order_id or ""
            if coid and coid not in known_client_ids and any(coid.startswith(p) for p in prefixes):
                out.append(order)
        return out

    def known_client_ids(self) -> set[str]:
        rows = self.store.db.conn.execute("SELECT tp1_coid, tp2_coid, sl_coid FROM exit_plans").fetchall()
        return {str(v) for row in rows for v in tuple(row) if v}

    # ------------------------------------------------------------ stop-loss

    def stop_loss(self, trade_id: str, *, reason: str) -> dict[str, Any]:
        """cancel TPs → re-query executedQty → free balance → MARKET SELL rest → verify; retried."""

        plan = self.store.get(trade_id)
        if plan is None:
            raise KeyError(trade_id)
        if plan["state"] in (CLOSED, UNPROTECTABLE):
            return plan
        if plan["state"] not in (SL_EXECUTING, SL_FAILED):
            plan = self.store.update(trade_id, state=SL_EXECUTING, sl_reason=reason[:300])
            self._notify(plan, "EXIT_SL_TRIGGERED", reason)
        else:
            plan = self.store.update(trade_id, state=SL_EXECUTING)
        last_error = ""
        for attempt in range(self.max_retries + 1):
            try:
                if self._stop_loss_step(trade_id):
                    return self.store.get(trade_id) or plan
            except ExchangeError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                self.store.update(trade_id, last_error=f"SL attempt {attempt + 1}: {last_error}"[:500])
                log.warning("path1 SL attempt %s for %s failed: %s", attempt + 1, trade_id, exc)
            if attempt < self.max_retries:
                delay = self.backoff_s[min(attempt, len(self.backoff_s) - 1)]
                if isinstance(last_error, str) and "RateLimit" in last_error:
                    delay = max(delay, 1.0)
                self._sleep(delay)
        plan = self.store.update(trade_id, state=SL_FAILED)
        self._notify(
            plan,
            "EXIT_SL_FAILED",
            f"stop-loss could not be completed after {self.max_retries + 1} attempts "
            f"(remaining {self.remaining_qty(plan)} {plan['base_asset']}): {last_error or 'not flat yet'}; "
            "reconciliation keeps retrying",
        )
        return plan

    def _stop_loss_step(self, trade_id: str) -> bool:
        """One pass of the SL sequence.  True when flat (or only dust left)."""

        plan = self.store.get(trade_id)
        assert plan is not None
        symbol = plan["symbol"]
        # 1) cancel every TP that may still be working
        for role in TP_ROLES:
            coid = plan.get(f"{role}_coid")
            if not coid or plan.get(f"{role}_status") in ("FILLED", "EXHAUSTED", "REJECTED", "CANCELED"):
                continue
            try:
                order = self.adapter.cancel(symbol=symbol, client_order_id=coid)
                plan = self._record_order(plan, role, order)
            except ExchangeOrderNotFound:
                pass  # already filled / cancelled / never placed: the re-query decides
        # 2) re-query executedQty: a TP may have filled while we were cancelling
        for role in TP_ROLES:
            coid = plan.get(f"{role}_coid")
            if not coid or plan.get(f"{role}_status") in ("EXHAUSTED", "REJECTED"):
                continue
            try:
                order = self.adapter.get_order(symbol=symbol, client_order_id=coid)
            except ExchangeOrderNotFound:
                if plan.get(f"{role}_status") in LIVE_ORDER_STATUSES:
                    raise ExchangeOrderStateUncertain(f"{role} {coid} was working but is not visible now")
                plan = self.store.update(trade_id, **{f"{role}_status": "CANCELED"})
                continue
            plan = self._record_order(plan, role, order)
            if not order.is_terminal:
                raise ExchangeOrderStateUncertain(f"{role} {coid} is still {order.status} after cancel")
        # 3) settle a previous SL market order whose outcome we did not verify
        plan = self._settle_sl_order(plan)
        remaining = self.remaining_qty(plan)
        filters = self._filters(symbol)
        free = ZERO
        for bal in self.adapter.get_balances():
            if bal.asset.upper() == str(plan["base_asset"]).upper():
                free = bal.free
                break
        sell_qty = floor_to_step(min(remaining, free), filters.step_size)
        price = self.adapter.get_price(symbol)
        min_notional = filters.min_notional or ZERO
        if (
            sell_qty <= 0
            or (filters.min_qty and sell_qty < filters.min_qty)
            or sell_qty * price < min_notional
        ):
            residual = remaining
            self.store.update(trade_id, state=CLOSED, residual_qty=residual)
            closed = self.store.get(trade_id) or plan
            if residual > 0:
                self._notify(
                    closed,
                    "EXIT_SL_RESIDUAL",
                    f"stop-loss finished; {residual} {plan['base_asset']} left unsold "
                    f"(free {free}, below the exchange minimum at {price})",
                )
            else:
                self._notify(closed, "EXIT_SL_DONE", "stop-loss completed; position flat")
            return True
        # 4) MARKET SELL the rest with a deterministic id for this attempt
        attempt = int(plan["sl_attempt"] or 0) + 1
        coid = exit_client_order_id(plan["signal_id"], f"sl{attempt}")
        plan = self.store.update(trade_id, sl_attempt=attempt, sl_coid=coid, sl_coid_settled=0)
        try:
            order = self.adapter.place_market(symbol=symbol, side="SELL", quantity=sell_qty, client_order_id=coid)
        except ExchangeInsufficientBalance:
            # Balance moved (e.g. a TP filled in between); re-run the sequence.
            self.store.update(trade_id, sl_coid_settled=1)
            raise
        except _TRANSIENT:
            raise  # outcome unknown: _settle_sl_order resolves it by client id first
        # 5) verify
        if not order.is_terminal:
            try:
                order = self.adapter.get_order(symbol=symbol, client_order_id=coid)
            except ExchangeOrderNotFound as exc:
                raise ExchangeOrderStateUncertain(f"SL order {coid} not visible after placement") from exc
        plan = self._settle_sl_order(plan, known=order)
        remaining = self.remaining_qty(plan)
        if floor_to_step(remaining, filters.step_size) <= 0:
            self.store.update(trade_id, state=CLOSED, residual_qty=remaining)
            self._notify(self.store.get(trade_id) or plan, "EXIT_SL_DONE", "stop-loss completed; position flat")
            return True
        return False  # partially sold: next pass sells the rest

    def _settle_sl_order(self, plan: dict[str, Any], known: OrderInfo | None = None) -> dict[str, Any]:
        """Bank the executed qty of the current SL order once it is terminal."""

        coid = plan.get("sl_coid")
        if not coid or int(plan.get("sl_coid_settled") or 0) == 1:
            return plan  # 0 = unverified, 2 = missing once, 1 = settled
        order = known
        if order is None:
            try:
                order = self.adapter.get_order(symbol=plan["symbol"], client_order_id=coid)
            except ExchangeOrderNotFound as exc:
                # Not visible.  It may be a create that is still propagating, so it
                # must be missing on two separate passes (with backoff in between)
                # before we treat it as never placed.  Only then may a new SL order
                # be sent.
                if int(plan.get("sl_coid_settled") or 0) == 0:
                    self.store.update(plan["trade_id"], sl_coid_settled=2)
                    raise ExchangeOrderStateUncertain(f"SL order {coid} not visible yet") from exc
                return self.store.update(plan["trade_id"], sl_coid_settled=1)
        if not order.is_terminal:
            raise ExchangeOrderStateUncertain(f"SL order {coid} is still {order.status}")
        return self.store.update(
            plan["trade_id"],
            sl_sold_qty=_d(plan["sl_sold_qty"]) + order.executed_qty,
            sl_coid_settled=1,
        )


__all__ = [
    "ACTIVE",
    "CLOSED",
    "ExitPlanStore",
    "OPEN_PLAN_STATES",
    "PLACING",
    "Path1Exits",
    "SL_EXECUTING",
    "SL_FAILED",
    "TrancheSplit",
    "UNPROTECTABLE",
    "entry_sizing_problem",
    "exit_client_order_id",
    "min_quote_for_split",
    "split_problem",
    "split_protected_qty",
]
