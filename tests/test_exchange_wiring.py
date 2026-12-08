"""Exchange selection/wiring: config, runtime factory, dry-run venue, endpoint labels (no network)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tests.channel_template import channel_signal
from tests.test_toobit_adapter import EXCHANGE_INFO, KEY, SECRET, FakeClock, ScriptedTransport, _resp
from tg_signal_ingest.config import ConfigError, load_config
from tg_signal_ingest.exchange.dry_run import DryRunExchange
from tg_signal_ingest.exchange.fake import FakeExchange, FakeExchangeState
from tg_signal_ingest.exchange.toobit import ToobitSpotAdapter
from tg_signal_ingest.normalize import message_to_record
from tg_signal_ingest.repository import QueueItem
from tg_signal_ingest.trading.runtime import build_exchange_client, build_trading_engine

BASE_ENV = {"TELEGRAM_API_ID": "1", "TELEGRAM_API_HASH": "a" * 32}
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)


def _load(tmp_path, extra=None, toml=""):
    (tmp_path / "config").mkdir(exist_ok=True)
    (tmp_path / "config" / "config.toml").write_text(toml)
    return load_config(tmp_path, environ={**BASE_ENV, **(extra or {})}, require_credentials=False)


# ------------------------------------------------------------------ config


def test_defaults_are_toobit_dry_run(tmp_path):
    cfg = _load(tmp_path)
    assert (cfg.exchange.name, cfg.exchange.mode) == ("toobit", "dry_run")
    assert not cfg.exchange.live_requested and not cfg.exchange.live_confirmed


def test_mexc_is_retired_and_keys_never_come_from_toml(tmp_path):
    with pytest.raises(ConfigError, match="retired"):
        _load(tmp_path, {"EXCHANGE": "mexc"})
    with pytest.raises(ConfigError, match="must not be stored in config.toml"):
        _load(tmp_path, toml='[exchange]\napi_key = "abc"\n')


def test_keys_from_env_are_never_printed(tmp_path):
    cfg = _load(tmp_path, {"TOOBIT_API_KEY": "SUPERSECRETKEY", "TOOBIT_API_SECRET": "SUPERSECRETSECRET"})
    assert cfg.exchange.toobit.api_key == "SUPERSECRETKEY"
    text = repr(cfg.exchange)
    assert "SUPERSECRET" not in text and "credentials=set" in text


def test_live_confirmation_needs_exact_value(tmp_path):
    cfg = _load(tmp_path, {"EXCHANGE_MODE": "live", "TOOBIT_LIVE_TRADING": "yes"})
    assert cfg.exchange.live_requested and not cfg.exchange.live_confirmed
    cfg = _load(tmp_path, {"EXCHANGE_MODE": "live", "TOOBIT_LIVE_TRADING": "I_ACCEPT_REAL_ORDERS"})
    assert cfg.exchange.live_confirmed


# ------------------------------------------------------------------ factory


def test_default_factory_builds_dry_run_over_toobit_with_writes_disabled(cfg):
    client = build_exchange_client(cfg)
    assert isinstance(client, DryRunExchange)
    assert isinstance(client.venue, ToobitSpotAdapter) and client.venue.live_writes_enabled is False
    assert client.validate_orders is False  # no keys: simulate without orderTest
    assert client.endpoint_label("place_order") == "dry-run POST /api/v1/spot/order"


def test_fake_exchange_factory_is_offline_and_persistent(cfg):
    cfg.exchange.name = "fake"
    client = build_exchange_client(cfg)
    assert isinstance(client, FakeExchange) and client.free("USDT") == Decimal("1000")
    cfg.exchange.mode = "live"
    with pytest.raises(ConfigError):
        build_exchange_client(cfg)


def test_build_trading_engine_wires_path1_exits_for_adapters(cfg, repo):
    cfg.exchange.name = "fake"
    engine = build_trading_engine(cfg, repo)
    assert isinstance(engine.client, FakeExchange)
    assert engine.trade_manager.exits is not None  # path 1, not OCO
    assert engine.registry is None


# ------------------------------------------------------------------ dry-run end-to-end


class _Msg:
    def __init__(self, mid, text):
        self.id = mid
        self.message = text
        self.date = NOW - timedelta(seconds=20)
        self.edit_date = None
        self.media = None

    def to_dict(self):
        return {}


def _toobit_dry_run(tmp_path, *, with_keys=True):
    transport = ScriptedTransport()
    clock = FakeClock()
    price = {"ETHUSDT": "2000"}
    transport.add("GET", "/api/v1/time", lambda *a: _resp({"serverTime": int(clock.t * 1000)}))
    transport.add("GET", "/api/v1/exchangeInfo", _resp(EXCHANGE_INFO))
    transport.add("GET", "/quote/v1/ticker/price",
                  lambda m, url, h, b: _resp([{"s": "ETHUSDT", "p": price["ETHUSDT"]}]))
    transport.add("POST", "/api/v1/spot/orderTest", _resp({}))
    venue = ToobitSpotAdapter(KEY if with_keys else None, SECRET if with_keys else None, transport=transport,
                              clock=clock, sleep=clock.sleep)
    dry = DryRunExchange.with_state_file(venue, tmp_path / "dry.json", quote_balance=Decimal("500"))
    return dry, transport, price


def test_toobit_dry_run_runs_full_cycle_with_order_test_and_no_real_orders(cfg, repo, tmp_path):
    dry, transport, price = _toobit_dry_run(tmp_path)
    cfg.trading.order_quote_amount = 20.0
    cfg.trading.order_quote_amount_source = "test"
    cfg.trading.stop_loss_retry_backoff_s = (0.0,)
    engine = build_trading_engine(cfg, repo, client=dry)
    engine._now = lambda: NOW
    engine.store.set_app_state_once("trading.activation_boundary_message_id", "0")
    text = channel_signal(symbol="ETHUSDT", entry="2000", stop="1900", tp1="2100", tp2="2200")
    repo.upsert_message(message_to_record(100, _Msg(1, text), "live"))
    item = QueueItem(queue_id=0, channel_id=100, message_id=1, item_type="message", status="processing",
                     targets_version=0, attempts=0, available_at="", created_at="")
    intent = engine.process_item(item, repo.get_message_raw(100, 1))
    assert intent is not None
    trade = engine.trade_manager.store.get_trade_by_intent(intent["intent_id"])
    assert trade["trade_state"] == "exits_active"
    # entry + TP1 + TP2 were each validated by orderTest; nothing was really placed
    assert len(transport.calls_to("POST", "/api/v1/spot/orderTest")) == 3
    assert transport.calls_to("POST", "/api/v1/spot/order") == []
    assert transport.calls_to("POST", "/api/v1/spot/batchOrders") == []
    assert len(dry.sim.get_open_orders("ETHUSDT")) == 2
    # the simulated account survives a restart
    state = json.loads((tmp_path / "dry.json").read_text())
    assert len(state["orders"]) == 3
    # SL from real (scripted) market data: market sell is orderTested too, then simulated
    price["ETHUSDT"] = "1890"
    engine.trade_manager.reconcile_all_open()
    trade = engine.trade_manager.store.get_trade(trade["trade_id"])
    assert trade["trade_state"] == "closed"
    assert len(transport.calls_to("POST", "/api/v1/spot/orderTest")) == 4
    assert transport.calls_to("POST", "/api/v1/spot/order") == []
    ops = repo.db.conn.execute("SELECT DISTINCT endpoint FROM exchange_operations").fetchall()
    endpoints = {r[0] for r in ops}
    assert "dry-run POST /api/v1/spot/order" in endpoints
    assert not any("/api/v3" in str(e) for e in endpoints)


def test_dry_run_rejects_order_when_order_test_rejects(tmp_path):
    dry, transport, _ = _toobit_dry_run(tmp_path)
    transport.routes[("POST", "/api/v1/spot/orderTest")] = [_resp({"code": -1013, "msg": "Filter failure"}, 400)]
    with pytest.raises(Exception):  # noqa: B017 - neutral rejection subclass
        dry.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                        client_order_id="e1")
    assert dry.sim.state.orders == {}


def test_dry_run_state_reload(tmp_path):
    dry, _, _ = _toobit_dry_run(tmp_path, with_keys=False)
    dry.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                    client_order_id="e1")
    state = FakeExchangeState.load(tmp_path / "dry.json")
    assert len(state.orders) == 1 and state.free["USDT"] == Decimal("500") - Decimal("19.9")


def test_keys_and_signatures_never_reach_logs(cfg, repo, tmp_path, caplog):
    import logging

    caplog.set_level(logging.DEBUG)
    dry, transport, price = _toobit_dry_run(tmp_path)
    dry.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1990"),
                    client_order_id="e1")
    transport.routes[("POST", "/api/v1/spot/orderTest")] = [_resp({"code": -1022, "msg": "bad signature"}, 400)]
    with pytest.raises(Exception):  # noqa: B017
        dry.place_limit(symbol="ETHUSDT", side="BUY", quantity=Decimal("0.01"), price=Decimal("1980"),
                        client_order_id="e2")
    signatures = [c for c in transport.calls if "signature=" in (c["query"] or "") + str(c["body"] or "")]
    assert signatures  # requests were signed...
    text = caplog.text + repr(dry) + repr(dry.venue)
    assert KEY not in text and SECRET not in text  # ...but nothing secret was logged
    assert "signature=" not in text


def test_market_monitor_price_readers_work_over_toobit_dry_run(cfg, repo, tmp_path):
    dry, transport, price = _toobit_dry_run(tmp_path)
    transport.routes[("GET", "/quote/v1/ticker/price")] = [
        lambda m, url, h, b: _resp([{"s": "ETHUSDT", "p": price["ETHUSDT"]}, {"s": "BTCUSDT", "p": "90000"}])
    ]
    engine = build_trading_engine(cfg, repo, client=dry)
    assert engine.fetch_market_price("ETHUSDT") == Decimal("2000")
    assert engine.fetch_market_prices(["ETHUSDT", "BTCUSDT"]) == {"ETHUSDT": Decimal("2000"), "BTCUSDT": Decimal("90000")}
