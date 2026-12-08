"""Fill detection: Toobit executionReport parsing, user-data stream, polling fallback, stale fault."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from decimal import Decimal

import pytest

from tg_signal_ingest.exchange.base import OrderInfo
from tg_signal_ingest.exchange.errors import ExchangeNetworkError, ExchangeOrderNotFound
from tg_signal_ingest.exchange.toobit_stream import (
    ToobitUserDataStream,
    iter_events,
    parse_execution_report,
)
from tg_signal_ingest.exchange.ws import OP_PING, OP_TEXT, encode_frame
from tg_signal_ingest.trading.fills import FillDetector

REPORT = {
    "e": "executionReport", "E": "1700000000500", "s": "ETHUSDT", "c": "tsiABC", "S": "BUY", "o": "LIMIT",
    "f": "GTC", "q": "0.01", "p": "2000", "X": "PARTIALLY_FILLED", "i": "1001", "l": "0.004", "z": "0.004",
    "L": "2000", "n": "0.000004", "N": "ETH", "m": True, "O": "1700000000000", "Z": "8",
}


class Clock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


def _info(status="NEW", executed="0", client="tsiABC", order_id="1001"):
    return OrderInfo(symbol="ETHUSDT", order_id=order_id, client_order_id=client, side="BUY", order_type="LIMIT",
                     status=status, executed_qty=Decimal(executed))


# ------------------------------------------------------------ parsing


def test_parse_execution_report_order_and_fill():
    info, fill = parse_execution_report(REPORT)
    assert info.order_id == "1001" and info.client_order_id == "tsiABC" and info.status == "PARTIALLY_FILLED"
    assert info.executed_qty == Decimal("0.004") and info.cumulative_quote_qty == Decimal("8")
    assert fill is not None and fill.qty == Decimal("0.004") and fill.price == Decimal("2000")
    assert fill.commission == Decimal("0.000004") and fill.commission_asset == "ETH" and fill.is_maker is True


def test_parse_execution_report_without_fill():
    info, fill = parse_execution_report({**REPORT, "X": "CANCELED", "l": "0", "L": "0"})
    assert info.status == "CANCELED" and fill is None
    with pytest.raises(ValueError):
        parse_execution_report({"e": "outboundAccountInfo"})


def test_iter_events_accepts_list_or_object():
    assert iter_events([REPORT, 1]) == [REPORT]
    assert iter_events(REPORT) == [REPORT]
    assert iter_events("x") == []


# ------------------------------------------------------------ detector


class PollAdapter:
    def __init__(self):
        self.responses: dict[str, object] = {}
        self.calls = 0

    def get_order(self, *, symbol, order_id=None, client_order_id=None):
        self.calls += 1
        r = self.responses.get(client_order_id or order_id)
        if isinstance(r, Exception):
            raise r
        return r


def _detector(adapter, clock, updates, faults, recovers=None):
    return FillDetector(
        adapter, on_update=updates.append, on_fault=faults.append,
        on_recover=(lambda: recovers.append(1)) if recovers is not None else None,
        clock=clock, stale_after_s=60, poll_interval_s=5, stream_poll_interval_s=30,
    )


def test_polling_detects_partial_then_full_fill_monotonic():
    adapter, clock, updates, faults = PollAdapter(), Clock(), [], []
    det = _detector(adapter, clock, updates, faults)
    det.watch("ETHUSDT", client_order_id="tsiABC")
    adapter.responses["tsiABC"] = _info("PARTIALLY_FILLED", "0.004")
    assert det.tick() == 1
    adapter.responses["tsiABC"] = _info("PARTIALLY_FILLED", "0.002")  # regressed snapshot
    clock.t += 5
    assert det.tick() == 0
    assert det.watched()[0].executed_qty == Decimal("0.004")
    adapter.responses["tsiABC"] = _info("FILLED", "0.01")
    clock.t += 5
    assert det.tick() == 1
    assert [u.status for u in updates] == ["PARTIALLY_FILLED", "FILLED"]
    # a late non-terminal report after FILLED is ignored
    assert det.on_stream_report(_info("PARTIALLY_FILLED", "0.004")) is False


def test_stream_report_updates_and_relaxes_polling():
    adapter, clock, updates, faults = PollAdapter(), Clock(), [], []
    det = _detector(adapter, clock, updates, faults)
    det.watch("ETHUSDT", order_id="1001")
    assert det.current_poll_interval() == 5
    assert det.on_stream_report(_info("PARTIALLY_FILLED", "0.004", client=None)) is True
    assert det.stream_healthy and det.current_poll_interval() == 30
    adapter.responses["1001"] = _info("PARTIALLY_FILLED", "0.004")
    det.tick()  # first poll always runs
    clock.t += 10
    assert det.poll_due() is False  # relaxed while stream healthy
    clock.t += 61
    assert det.stream_healthy is False and det.poll_due() is True


def test_duplicate_stream_reports_emit_once():
    adapter, clock, updates, faults = PollAdapter(), Clock(), [], []
    det = _detector(adapter, clock, updates, faults)
    det.watch("ETHUSDT", client_order_id="tsiABC")
    det.on_stream_report(_info("PARTIALLY_FILLED", "0.004"))
    det.on_stream_report(_info("PARTIALLY_FILLED", "0.004"))
    assert len(updates) == 1


def test_stale_fault_fires_once_and_recovers():
    adapter, clock, updates, faults, recovers = PollAdapter(), Clock(), [], [], []
    det = _detector(adapter, clock, updates, faults, recovers)
    det.watch("ETHUSDT", client_order_id="tsiABC")
    adapter.responses["tsiABC"] = ExchangeNetworkError("down")
    for _ in range(14):
        det.tick()
        clock.t += 5
    assert det.fault is not None and len(faults) == 1 and "stale" in faults[0]
    det.tick()
    assert len(faults) == 1  # once per transition
    adapter.responses["tsiABC"] = _info("NEW", "0")
    clock.t += 5
    det.tick()
    assert det.fault is None and recovers == [1]


def test_not_found_counts_as_reachable_but_not_terminal():
    adapter, clock, updates, faults = PollAdapter(), Clock(), [], []
    det = _detector(adapter, clock, updates, faults)
    det.watch("ETHUSDT", client_order_id="tsiABC")
    adapter.responses["tsiABC"] = ExchangeOrderNotFound("nope")
    for _ in range(20):
        det.tick()
        clock.t += 5
    assert det.fault is None and det.watched()[0].not_found_count > 0 and updates == []


def test_no_fault_when_nothing_watched():
    adapter, clock, updates, faults = PollAdapter(), Clock(), [], []
    det = _detector(adapter, clock, updates, faults)
    clock.t += 10_000
    assert det.check_stale() is None
    det.watch("ETHUSDT", client_order_id="a")
    assert det.check_stale() is None  # watch start resets the reference
    det.unwatch("a")
    assert det.watched() == []


# ------------------------------------------------------------ stream (fake socket)


class FakeWriter:
    def __init__(self, server):
        self.server = server
        self.closed = False

    def write(self, data):
        self.server.on_client_bytes(data)

    async def drain(self):
        return None

    def is_closing(self):
        return self.closed

    def close(self):
        self.closed = True


class FakeServer:
    """Answers the WebSocket handshake and then feeds scripted server frames."""

    def __init__(self, frames):
        self.frames = frames
        self.reader = None
        self.handshake_path = None
        self.client_frames: list[bytes] = []
        self._handshake_done = False

    async def open_connection(self, host, port, **kwargs):
        self.host = host
        self.reader = asyncio.StreamReader()
        return self.reader, FakeWriter(self)

    def on_client_bytes(self, data: bytes):
        if not self._handshake_done:
            text = data.decode()
            self.handshake_path = text.split(" ")[1]
            key = next(line.split(":", 1)[1].strip() for line in text.split("\r\n") if line.startswith("Sec-WebSocket-Key"))
            accept = base64.b64encode(
                hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
            ).decode()
            self._handshake_done = True
            self.reader.feed_data(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                + f"Sec-WebSocket-Accept: {accept}\r\n\r\n".encode()
            )
            for frame in self.frames:
                self.reader.feed_data(frame)
            return
        self.client_frames.append(data)


def _server_frame(opcode, payload: bytes) -> bytes:
    # server frames are unmasked
    n = len(payload)
    header = bytes([0x80 | opcode, n]) if n < 126 else bytes([0x80 | opcode, 126]) + n.to_bytes(2, "big")
    return header + payload


class KeyAdapter:
    def __init__(self):
        self.created = 0
        self.kept = 0
        self.closed: list[str] = []
        self.fills = []

    def create_listen_key(self):
        self.created += 1
        return f"LK{self.created}SECRET"

    def keepalive_listen_key(self, key):
        self.kept += 1

    def close_listen_key(self, key):
        self.closed.append(key)

    def emit_fill(self, fill):
        self.fills.append(fill)


def test_client_frames_are_masked():
    frame = encode_frame(OP_TEXT, b"hello", mask_key=b"\x01\x02\x03\x04")
    assert frame[1] & 0x80  # MASK bit set
    payload = bytes(b ^ b"\x01\x02\x03\x04"[i % 4] for i, b in enumerate(frame[6:]))
    assert payload == b"hello"


def test_user_stream_dispatches_reports_answers_ping_and_closes_key():
    frames = [
        _server_frame(OP_PING, b"hb"),
        _server_frame(OP_TEXT, json.dumps([REPORT]).encode()),
        _server_frame(OP_TEXT, json.dumps({"pong": 1}).encode()),
        _server_frame(0x8, b"\x03\xe8"),  # close
    ]
    server = FakeServer(frames)
    adapter = KeyAdapter()
    reports: list[OrderInfo] = []
    stream = ToobitUserDataStream(adapter, on_report=reports.append, open_connection=server.open_connection,
                                  use_tls=False, ping_s=5)

    async def scenario():
        stop = asyncio.Event()
        await stream.run_once(stop)
        await stream.close()

    asyncio.run(scenario())
    assert server.handshake_path == "/api/v1/ws/LK1SECRET"
    assert len(reports) == 1 and reports[0].executed_qty == Decimal("0.004")
    assert len(adapter.fills) == 1
    assert server.client_frames and server.client_frames[0][0] & 0x0F == 0xA  # pong reply
    assert adapter.closed == ["LK1SECRET"]
    assert stream.listen_key is None


def test_user_stream_sends_app_ping_when_idle_and_keeps_key_alive():
    server = FakeServer([])
    adapter = KeyAdapter()
    clock = Clock()
    stream = ToobitUserDataStream(adapter, on_report=lambda i: None, open_connection=server.open_connection,
                                  use_tls=False, ping_s=0.01, keepalive_s=100, clock=clock)

    async def scenario():
        stop = asyncio.Event()
        task = asyncio.create_task(stream.run_once(stop))
        await asyncio.sleep(0.05)
        clock.t += 200  # keepalive due
        await asyncio.sleep(0.05)
        stop.set()
        server.reader.feed_data(_server_frame(0x8, b""))
        await asyncio.wait_for(task, 1)

    asyncio.run(scenario())
    pings = []
    for raw in server.client_frames:
        if raw[0] & 0x0F == OP_TEXT:
            key = raw[2:6]
            pings.append(bytes(b ^ key[i % 4] for i, b in enumerate(raw[6:])).decode())
    assert pings and json.loads(pings[0]).keys() == {"ping"}
    assert adapter.kept >= 1


def test_keepalive_failure_drops_key_for_reconnect():
    class Failing(KeyAdapter):
        def keepalive_listen_key(self, key):
            raise RuntimeError("-1125 invalid listenKey")

    adapter = Failing()
    clock = Clock()
    stream = ToobitUserDataStream(adapter, on_report=lambda i: None, keepalive_s=10, clock=clock)

    async def scenario():
        await stream._ensure_listen_key()
        clock.t += 11
        return await stream._keepalive_if_due()

    assert asyncio.run(scenario()) is False
    assert stream.listen_key is None


def test_stream_feeds_detector_end_to_end():
    adapter, clock, updates, faults = PollAdapter(), Clock(), [], []
    det = _detector(adapter, clock, updates, faults)
    det.watch("ETHUSDT", client_order_id="tsiABC")
    stream = ToobitUserDataStream(KeyAdapter(), on_report=det.on_stream_report, clock=clock)
    assert stream.handle_text(json.dumps(REPORT)) == 1
    assert updates[0].executed_qty == Decimal("0.004")
    assert stream.handle_text("not json") == 0
