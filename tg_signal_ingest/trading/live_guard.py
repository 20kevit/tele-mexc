"""Hard LIVE GUARD: refuse live Toobit orders unless every precondition holds.

Live writes on :class:`ToobitSpotAdapter` stay disabled (every write raises
``AccidentalOrderRiskError`` before a request is built) until
:func:`enforce_live_guard` passes and the runtime arms the adapter.  The
guard refuses when any of these is missing:

1. ``EXCHANGE=toobit`` and ``EXCHANGE_MODE=live`` with
   ``TOOBIT_LIVE_TRADING=I_ACCEPT_REAL_ORDERS`` (exact value);
2. the path-1 exits (step 4) and D6 reconciliation (step 5) are present in
   this build (``LIVE_PREREQUISITES``);
3. Toobit API key and secret come from the environment;
4. the configured trade size allows the 50/50 TP1/TP2 split on every
   configured check symbol.  Each tranche must clear minNotional at its TP
   and at the SL, with a conservative SL distance.  The trade size is never
   raised; the operator must change the config;
5. an ``orderTest`` preflight succeeds: signature, clock and trade
   permission work.  ``orderTest`` never matches an order.

The guard only reads (exchangeInfo, prices) and calls ``orderTest``.  It never
places, cancels or modifies an order.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from ..config import AppConfig, ConfigError
from ..exchange.symbols import floor_to_step
from . import exits

log = logging.getLogger(__name__)

#: Each entry names a capability that must exist (and is covered by tests in
#: ``tests/test_path1_*.py``) before live trading may be armed.
LIVE_PREREQUISITES: dict[str, bool] = {
    "path1_exits": bool(getattr(exits, "PATH1_EXITS_READY", False)),
    "reconciliation": bool(getattr(exits, "RECONCILIATION_READY", False)),
}

#: Conservative shape used for the startup split check on "common symbols".
CHECK_TP1_UP = Decimal("1.02")
CHECK_TP2_UP = Decimal("1.04")
CHECK_SL_DOWN = Decimal("0.90")  # 10 % below entry: tranche notional at SL is the binding constraint


@dataclass
class SymbolViability:
    symbol: str
    ok: bool
    detail: str
    min_quote: Decimal | None = None


@dataclass
class LiveGuardReport:
    passed: bool
    problems: list[str] = field(default_factory=list)
    symbols: list[SymbolViability] = field(default_factory=list)


def split_viability(
    adapter: Any,
    symbols: tuple[str, ...] | list[str],
    quote_amount: Decimal,
    fee_rate: Decimal,
    tp1_pct: Decimal = Decimal("50"),
) -> list[SymbolViability]:
    """Read-only: can ``quote_amount`` be split 50/50 on each symbol at today's price?"""

    out: list[SymbolViability] = []
    for sym in symbols:
        try:
            filters = adapter.get_symbol_filters(sym)
            price = adapter.get_price(sym)
        except Exception as exc:  # noqa: BLE001 - reported per symbol
            out.append(SymbolViability(sym, False, f"not checkable ({exc.__class__.__name__})"))
            continue
        tick = filters.tick_size
        entry = price
        tp1 = floor_to_step(price * CHECK_TP1_UP, tick)
        tp2 = floor_to_step(price * CHECK_TP2_UP, tick)
        sl = floor_to_step(price * CHECK_SL_DOWN, tick)
        problem = exits.entry_sizing_problem(
            quote_amount=quote_amount, entry_price=entry, tp1_price=tp1, tp2_price=tp2, sl_price=sl,
            filters=filters, fee_rate=fee_rate, tp1_pct=tp1_pct,
        )
        need = exits.min_quote_for_split(
            entry_price=entry, tp1_price=tp1, tp2_price=tp2, sl_price=sl, filters=filters, fee_rate=fee_rate,
            tp1_pct=tp1_pct,
        )
        if problem is None:
            out.append(SymbolViability(sym, True, f"ok (needs about {need} {filters.quote_asset})", need))
        else:
            out.append(SymbolViability(sym, False, f"{problem}; needs about {need} {filters.quote_asset}", need))
    return out


def evaluate_live_guard(
    cfg: AppConfig,
    adapter: Any,
    *,
    prerequisites: dict[str, bool] | None = None,
    preflight: Callable[[Any, str], None] | None = None,
) -> LiveGuardReport:
    """Collect every reason live mode must be refused (empty list → may arm)."""

    problems: list[str] = []
    x = cfg.exchange
    if x.name != "toobit":
        problems.append(f"live trading is only supported on Toobit (exchange={x.name})")
    if not x.live_requested:
        problems.append("EXCHANGE_MODE is not live")
    elif not x.live_confirmed:
        problems.append("TOOBIT_LIVE_TRADING must be set to I_ACCEPT_REAL_ORDERS to arm live orders")
    prereq = LIVE_PREREQUISITES if prerequisites is None else prerequisites
    missing = sorted(name for name, ready in prereq.items() if not ready)
    if missing:
        problems.append("live prerequisites not implemented/tested: " + ", ".join(missing))
    if not (x.toobit.api_key and x.toobit.api_secret):
        problems.append("TOOBIT_API_KEY / TOOBIT_API_SECRET are missing from the environment")
    quote = Decimal(str(cfg.trading.order_quote_amount or 0))
    if quote <= 0:
        problems.append("trading.order_quote_amount must be a positive configured value")
    report = LiveGuardReport(passed=False, problems=problems)
    if problems:
        return report  # do not touch the network for a configuration that cannot pass

    fee = Decimal(str(cfg.trading.exit_fee_rate_estimate))
    tp1_pct = Decimal(str(cfg.trading.tp1_allocation_pct_of_acquired))
    report.symbols = split_viability(adapter, list(x.live_check_symbols), quote, fee, tp1_pct)
    if not report.symbols:
        problems.append("no live_check_symbols configured for the trade-size check")
    failed = [s for s in report.symbols if not s.ok]
    if failed:
        problems.append(
            f"trade size {quote} cannot be split 50/50 above minNotional on: "
            + "; ".join(f"{s.symbol}: {s.detail}" for s in failed)
            + ". Raise TRADING_ORDER_QUOTE_AMOUNT yourself (about 12-15 USDT is realistic); the bot never does"
        )
    if not problems:
        try:
            (preflight or _order_test_preflight)(adapter, x.live_check_symbols[0])
        except Exception as exc:  # noqa: BLE001 - any failure refuses live mode
            problems.append(f"orderTest preflight failed ({exc.__class__.__name__}: {str(exc)[:200]})")
    report.passed = not problems
    return report


def _order_test_preflight(adapter: Any, symbol: str) -> None:
    """Validate-only order far below market: signature, clock and trade permission."""

    filters = adapter.get_symbol_filters(symbol)
    price = adapter.get_price(symbol)
    far = floor_to_step(price * Decimal("0.5"), filters.tick_size)
    min_notional = filters.min_notional or Decimal("5")
    qty = floor_to_step((min_notional * Decimal("1.2")) / far, filters.step_size) + filters.step_size
    adapter.test_order(symbol=symbol, side="BUY", order_type="LIMIT", quantity=qty, price=far)


def enforce_live_guard(cfg: AppConfig, adapter: Any, *, checker: Callable[..., LiveGuardReport] | None = None) -> None:
    """Raise :class:`ConfigError` unless live mode may be armed.  Never writes."""

    if bool(getattr(adapter, "live_writes_enabled", False)):
        raise ConfigError("refusing: the adapter was armed before the live guard ran")
    report = (checker or evaluate_live_guard)(cfg, adapter)
    if not report.passed:
        log.error("LIVE GUARD refused live mode: %s", " | ".join(report.problems))
        raise ConfigError("live Toobit trading refused: " + " | ".join(report.problems))
    log.warning("LIVE GUARD passed: %s", ", ".join(f"{s.symbol} {s.detail}" for s in report.symbols))


__all__ = [
    "LIVE_PREREQUISITES",
    "LiveGuardReport",
    "SymbolViability",
    "enforce_live_guard",
    "evaluate_live_guard",
    "split_viability",
]
