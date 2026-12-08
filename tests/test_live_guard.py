"""Hard LIVE GUARD: live Toobit orders are refused unless every precondition holds (no network)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tests.channel_template import channel_signal
from tests.test_toobit_adapter import EXCHANGE_INFO, KEY, SECRET, FakeClock, ScriptedTransport, _resp
from tg_signal_ingest.config import ConfigError
from tg_signal_ingest.exchange import AccidentalOrderRiskError
from tg_signal_ingest.exchange.toobit import ToobitSpotAdapter
from tg_signal_ingest.normalize import message_to_record
from tg_signal_ingest.repository import QueueItem
from tg_signal_ingest.trading import live_guard
from tg_signal_ingest.trading.live_guard import enforce_live_guard, evaluate_live_guard
from tg_signal_ingest.trading.runtime import build_exchange_client, build_trading_engine

NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)


def _adapter(*, keys=True, price="2000"):
    transport = ScriptedTransport()
    clock = FakeClock()
    transport.add("GET", "/api/v1/time", lambda *a: _resp({"serverTime": int(clock.t * 1000)}))
    transport.add("GET", "/api/v1/exchangeInfo", _resp(EXCHANGE_INFO))
    transport.add("GET", "/quote/v1/ticker/price", _resp([{"s": "ETHUSDT", "p": price}]))
    transport.add("POST", "/api/v1/spot/orderTest", _resp({}))
    adapter = ToobitSpotAdapter(KEY if keys else None, SECRET if keys else None, transport=transport, clock=clock,
                                sleep=clock.sleep)
    return adapter, transport


def _live_cfg(cfg, *, amount=15.0, confirm=True):
    cfg.exchange.mode = "live"
    cfg.exchange.live_confirmation = "I_ACCEPT_REAL_ORDERS" if confirm else None
    cfg.exchange.toobit.api_key = KEY
    cfg.exchange.toobit.api_secret = SECRET
    cfg.exchange.live_check_symbols = ("ETHUSDT",)
    cfg.trading.order_quote_amount = amount
    return cfg


def _writes(transport):
    return [c for c in transport.calls if c["method"] in ("POST", "DELETE") and "orderTest" not in c["path"]]


def test_default_is_dry_run_and_never_live(cfg):
    client = build_exchange_client(cfg)
    assert client.live_writes_enabled is False and client.venue.live_writes_enabled is False


def test_live_without_confirmation_is_refused_before_any_request(cfg):
    _live_cfg(cfg, confirm=False)
    with pytest.raises(ConfigError, match="I_ACCEPT_REAL_ORDERS"):
        build_exchange_client(cfg)  # conftest blocks sockets: reaching the network would also fail


def test_live_without_keys_is_refused(cfg):
    _live_cfg(cfg)
    cfg.exchange.toobit.api_key = None
    with pytest.raises(ConfigError, match="TOOBIT_API_KEY"):
        build_exchange_client(cfg)


def test_live_refused_when_exits_or_reconciliation_are_missing(cfg, monkeypatch):
    _live_cfg(cfg)
    adapter, transport = _adapter()
    monkeypatch.setattr(live_guard, "LIVE_PREREQUISITES", {"path1_exits": True, "reconciliation": False})
    with pytest.raises(ConfigError, match="reconciliation"):
        enforce_live_guard(cfg, adapter)
    assert transport.calls == [] and adapter.live_writes_enabled is False


def test_live_refused_when_trade_size_cannot_be_split(cfg):
    _live_cfg(cfg, amount=3.0)
    adapter, transport = _adapter()
    report = evaluate_live_guard(cfg, adapter)
    assert not report.passed
    text = " ".join(report.problems)
    assert "cannot be split 50/50" in text and "ETHUSDT" in text and "never does" in text
    assert cfg.trading.order_quote_amount == 3.0  # never increased
    assert _writes(transport) == [] and transport.calls_to("POST", "/api/v1/spot/orderTest") == []


def test_live_refused_when_order_test_preflight_fails(cfg):
    _live_cfg(cfg)
    adapter, transport = _adapter()
    transport.routes[("POST", "/api/v1/spot/orderTest")] = [_resp({"code": -2015, "msg": "no permission"}, 401)]
    report = evaluate_live_guard(cfg, adapter)
    assert not report.passed and "orderTest preflight failed" in " ".join(report.problems)


def test_live_guard_passes_only_with_everything_in_place(cfg):
    _live_cfg(cfg)
    adapter, transport = _adapter()
    report = evaluate_live_guard(cfg, adapter)
    assert report.passed, report.problems
    assert report.symbols[0].ok and report.symbols[0].min_quote <= Decimal("15")
    assert len(transport.calls_to("POST", "/api/v1/spot/orderTest")) == 1
    assert _writes(transport) == []  # the guard itself never writes
    enforce_live_guard(cfg, adapter)
    assert adapter.live_writes_enabled is False  # arming is the runtime's explicit next step


def test_guard_refuses_an_adapter_armed_too_early(cfg):
    _live_cfg(cfg)
    adapter, _ = _adapter()
    adapter.live_writes_enabled = True
    with pytest.raises(ConfigError, match="armed before"):
        enforce_live_guard(cfg, adapter)


class _Msg:
    def __init__(self, mid, text):
        self.id = mid
        self.message = text
        self.date = NOW - timedelta(seconds=20)
        self.edit_date = None
        self.media = None

    def to_dict(self):
        return {}


def test_engine_with_unarmed_toobit_adapter_sends_no_order(cfg, repo):
    """Even when wired straight into the engine, an unarmed adapter blocks every write."""

    adapter, transport = _adapter()
    with pytest.raises(AccidentalOrderRiskError):
        adapter.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                            client_order_id="e1")
    cfg.trading.order_quote_amount = 20.0
    cfg.trading.order_quote_amount_source = "test"
    transport.add("GET", "/api/v1/account", _resp({"balances": [{"asset": "USDT", "free": "100", "locked": "0"}]}))
    transport.add("GET", "/api/v1/spot/openOrders", _resp([]))
    engine = build_trading_engine(cfg, repo, client=adapter)
    engine._now = lambda: NOW
    engine.store.set_app_state_once("trading.activation_boundary_message_id", "0")
    text = channel_signal(symbol="ETHUSDT", entry="2000", stop="1900", tp1="2100", tp2="2200")
    repo.upsert_message(message_to_record(100, _Msg(1, text), "live"))
    item = QueueItem(queue_id=0, channel_id=100, message_id=1, item_type="message", status="processing",
                     targets_version=0, attempts=0, available_at="", created_at="")
    try:
        engine.process_item(item, repo.get_message_raw(100, 1))
    except Exception:  # noqa: BLE001 - any refusal is fine; the point is no write went out
        pass
    assert transport.calls_to("POST", "/api/v1/spot/order") == []
    assert transport.calls_to("POST", "/api/v1/spot/batchOrders") == []


def test_runtime_arms_writes_only_after_the_guard_passes(cfg):
    _live_cfg(cfg)
    seen = []

    def refuse(cfg_, adapter):
        seen.append(adapter.live_writes_enabled)
        return live_guard.LiveGuardReport(passed=False, problems=["nope"])

    with pytest.raises(ConfigError, match="nope"):
        build_exchange_client(cfg, live_guard=refuse)
    assert seen == [False]
    armed = build_exchange_client(cfg, live_guard=lambda c, a: live_guard.LiveGuardReport(passed=True))
    assert isinstance(armed, ToobitSpotAdapter) and armed.live_writes_enabled is True


def test_live_check_cli_never_arms_and_reports_missing_keys(cfg, monkeypatch, capsys):
    import argparse

    from tg_signal_ingest import main as cli

    monkeypatch.setattr(cli, "_load_or_exit", lambda **kw: cfg)
    rc = cli.cmd_trading_live_check(argparse.Namespace(as_if_live=True))
    out = capsys.readouterr().out
    assert rc == 1 and "TOOBIT_API_KEY" in out and "live mode stays refused" in out
    assert cfg.exchange.mode == "dry_run"  # the evaluated copy never leaks back
