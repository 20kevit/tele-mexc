"""Minimal RFC 6455 WebSocket client on asyncio streams (stdlib only).

The repository deliberately has no websocket dependency; this follows the
hand-rolled approach of ``trading/monitor.py`` but, unlike that legacy feed,
masks every client frame (RFC 6455 §5.3 requires it) and verifies the
``Sec-WebSocket-Accept`` header.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import os
import ssl
from collections.abc import Callable
from typing import Any

_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONT, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA


class WebSocketError(Exception):
    """Handshake/framing failure; message never contains secrets (listenKey is redacted)."""


def encode_frame(opcode: int, payload: bytes, *, mask_key: bytes | None = None) -> bytes:
    """Encode one FIN client frame (always masked)."""

    key = mask_key if mask_key is not None else os.urandom(4)
    header = bytearray([0x80 | (opcode & 0x0F)])
    n = len(payload)
    if n < 126:
        header.append(0x80 | n)
    elif n < 1 << 16:
        header.append(0x80 | 126)
        header += n.to_bytes(2, "big")
    else:
        header.append(0x80 | 127)
        header += n.to_bytes(8, "big")
    header += key
    masked = bytes(b ^ key[i % 4] for i, b in enumerate(payload))
    return bytes(header) + masked


class RawWebSocket:
    """One TLS WebSocket connection; ``recv_text`` returns None on close."""

    def __init__(
        self,
        host: str,
        path: str,
        *,
        port: int = 443,
        timeout_s: float = 10.0,
        open_connection: Callable[..., Any] | None = None,
        use_tls: bool = True,
    ) -> None:
        self.host = host
        self.path = path
        self.port = port
        self.timeout_s = timeout_s
        self._open = open_connection or asyncio.open_connection
        self._use_tls = use_tls
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._fragments: list[bytes] = []

    @property
    def connected(self) -> bool:
        return self._writer is not None and not self._writer.is_closing()

    async def connect(self) -> None:
        kwargs: dict[str, Any] = {}
        if self._use_tls:
            kwargs["ssl"] = ssl.create_default_context()
        reader, writer = await asyncio.wait_for(self._open(self.host, self.port, **kwargs), timeout=self.timeout_s)
        self._reader, self._writer = reader, writer
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        request = (
            f"GET {self.path} HTTP/1.1\r\n"
            f"Host: {self.host}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "\r\n"
        )
        writer.write(request.encode("ascii"))
        await writer.drain()
        status = await asyncio.wait_for(reader.readline(), timeout=self.timeout_s)
        if not status.startswith(b"HTTP/1.1 101"):
            self.close()
            raise WebSocketError(f"websocket handshake failed: {status[:40]!r}")
        expected = base64.b64encode(hashlib.sha1((key + _GUID).encode("ascii")).digest()).decode("ascii")
        accept = None
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=self.timeout_s)
            if not line or line in (b"\r\n", b"\n"):
                break
            name, _, value = line.decode("latin-1").partition(":")
            if name.strip().lower() == "sec-websocket-accept":
                accept = value.strip()
        if accept != expected:
            self.close()
            raise WebSocketError("websocket handshake failed: bad Sec-WebSocket-Accept")

    async def send_text(self, text: str) -> None:
        await self._send(OP_TEXT, text.encode("utf-8"))

    async def _send(self, opcode: int, payload: bytes) -> None:
        if self._writer is None:
            raise WebSocketError("websocket is not connected")
        self._writer.write(encode_frame(opcode, payload))
        await self._writer.drain()

    async def recv_text(self, *, timeout_s: float | None = None) -> str | None:
        """Next complete text message; handles ping/pong/fragmentation; None on close."""

        reader = self._reader
        if reader is None:
            raise WebSocketError("websocket is not connected")
        wait = self.timeout_s if timeout_s is None else timeout_s
        while True:
            header = await asyncio.wait_for(reader.readexactly(2), timeout=wait)
            b0, b1 = header[0], header[1]
            fin = bool(b0 & 0x80)
            opcode = b0 & 0x0F
            masked = bool(b1 & 0x80)
            length = b1 & 0x7F
            if length == 126:
                length = int.from_bytes(await reader.readexactly(2), "big")
            elif length == 127:
                length = int.from_bytes(await reader.readexactly(8), "big")
            mask = await reader.readexactly(4) if masked else b""
            payload = await reader.readexactly(length) if length else b""
            if masked:
                payload = bytes(p ^ mask[i % 4] for i, p in enumerate(payload))
            if opcode == OP_CLOSE:
                with contextlib.suppress(Exception):
                    await self._send(OP_CLOSE, payload[:2])
                self.close()
                return None
            if opcode == OP_PING:
                await self._send(OP_PONG, payload)
                continue
            if opcode == OP_PONG:
                continue
            if opcode in (OP_TEXT, OP_BINARY, OP_CONT):
                self._fragments.append(payload)
                if not fin:
                    continue
                data = b"".join(self._fragments)
                self._fragments.clear()
                try:
                    return data.decode("utf-8")
                except UnicodeDecodeError:
                    continue

    def close(self) -> None:
        writer = self._writer
        self._reader = None
        self._writer = None
        if writer is not None and not writer.is_closing():
            with contextlib.suppress(Exception):
                writer.close()
