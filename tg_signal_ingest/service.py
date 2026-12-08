"""Continuous ingestion service: live listener + backfill + recovery + queue.

Operational model (per connection cycle inside ``run``):
  1. Connect directly to Telegram and verify the stored session.
  2. Resolve and validate the selected channel entity.
  3. Attach live event handlers FIRST, so a concurrently running backfill can
     never shadow the live stream's newest messages.
  4. If a previous run stored ``live_last_seen_message_id``, walk the id gap
     upwards with a recovery sweep (bridges outages, upsert-deduplicated).
  5. Start the history import (backfill) in the background if it is pending,
     plus the downstream processing-queue consumer.
  6. Wait for either a stop signal or a Telegram disconnect. Disconnects are
     handled with bounded exponential backoff + jitter.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import queue
import random
import signal
import threading
from typing import Any

from telethon import TelegramClient, events
from telethon import utils as tg_utils
from telethon.errors import ChannelPrivateError, FloodWaitError, RPCError
from telethon.tl.types import PeerChannel, UpdateDeleteChannelMessages

from .backfill import BackfillError, BackfillReport, run_backfill
from .config import AppConfig
from .connectivity import ConnectivityError
from .normalize import message_to_record
from .processing import ProcessingEngine
from .repository import Repository
from .telethon import AuthRequired, build_client, connect_and_verify
from .trading import TradingEngine, build_trading_engine
from .trading.domain_events import DomainEventConflict, build_domain_event
from .utils import marked_channel_id

log = logging.getLogger("ingest.service")


def _service_event_severity(event_key: str) -> str:
    """Map service lifecycle keys onto the approved five-level policy.

    Ordinary start/stop/recovery notices are INFO.  A fail-closed condition
    that stops or blocks new entries is CRITICAL; other failures are ERROR.
    """

    key = str(event_key).lower()
    critical_tokens = (
        "activation_boundary",
        "market_monitor_start_failed",
        "emergency",
        "unprotected",
    )
    if any(token in key for token in critical_tokens):
        return "CRITICAL"
    if any(token in key for token in ("error", "unavailable", "failed")):
        return "ERROR"
    return "INFO"


class ChannelNotAccessible(Exception):
    """The configured channel cannot be read with the stored session."""


class IngestService:
    def __init__(
        self,
        cfg: AppConfig,
        repo: Repository,
        client: TelegramClient | None = None,
        backfill_runner=None,
        trading_engine: TradingEngine | None = None,
        control_bot: Any | None = None,
        market_monitor: Any | None = None,
    ):
        self.cfg = cfg
        self.repo = repo
        self._client = client or build_client(cfg)
        self._backfill_runner = backfill_runner or run_backfill
        self.proc_engine = ProcessingEngine(repo, poll_interval=cfg.processing_poll_interval_s)
        self.trading = trading_engine or build_trading_engine(cfg, repo)
        self._stop = asyncio.Event()
        self._backfill_task: asyncio.Task | None = None
        self._queue_task: asyncio.Task | None = None
        self._recon_task: asyncio.Task | None = None
        self._control_task: asyncio.Task | None = None
        self._monitor_task: asyncio.Task | None = None
        self._monitor: Any | None = market_monitor
        self._subscribed_symbols: set[str] = set()
        self._tick_queue: queue.Queue[tuple[str, Any, float] | None] | None = None
        self._tick_stop = threading.Event()
        self._tick_thread: threading.Thread | None = None
        self._control_bot = control_bot
        if control_bot is not None:
            control_bot.attach_engine(self.trading)
        self._entity: Any = None
        self._selected_channel_id: int | None = None
        self._selected_marked_id: int | None = None
        # Fail closed until the startup boundary has been established from
        # Telegram's newest visible message plus the newest pre-handler stored
        # row for the selected channel.
        self._boundary_ready = False
        self._boundary_error: str | None = "activation boundary not established yet"

    # ------------------------------------------------------------- control

    def request_stop(self) -> None:
        if not self._stop.is_set():
            log.info("stop requested; shutting down cleanly")
        self._stop.set()

    def install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> None:
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                with contextlib.suppress(NotImplementedError, RuntimeError):  # pragma: no cover
                    loop.add_signal_handler(sig, self.request_stop)

    def _notify_service_event(
        self,
        *,
        event_key: str,
        text: str,
        category: str = "critical",
    ) -> None:
        """Persist one service-lifecycle domain event and return.

        No Telegram I/O, flush, or retry happens here: the independent worker
        renders and delivers the event.  Each occurrence gets a fresh event id,
        so distinct restarts/errors are never content-collapsed.  No secrets,
        session data, or signal text are included.
        """

        store = getattr(self.trading, "store", None)
        if store is None:
            return
        try:
            try:
                store.record_domain_event(
                    build_domain_event(
                        "system.service_event",
                        aggregate_id="tg-ingest",
                        correlation_id="tg-ingest",
                        severity=_service_event_severity(event_key),
                        payload={"event_key": event_key, "message": str(text)[:2000]},
                    )
                )
            except DomainEventConflict:
                log.warning("service event id collision; event not recorded")
        except Exception as exc:  # noqa: BLE001 - service events must not affect ingestion
            log.warning("service event persistence failed (%s)", exc.__class__.__name__)

    # ------------------------------------------------------------ loop run

    async def run(self) -> int:
        """Run until stop; reconnect cycles on failures. Returns exit code."""

        backoff = 1.0
        exit_code = 0
        self.install_signal_handlers(asyncio.get_running_loop())
        self.trading.store.audit(
            "serve_start",
            "lifecycle",
            "serve_started",
            "serve process starting",
            event_type="lifecycle.serve_started",
            severity="INFO",
        )
        self._notify_service_event(
            event_key="service:serve_started",
            text=(
                "tg-ingest serve started (MEXC Spot, automatic execution); "
                "new signals are evaluated automatically, no owner approval required"
            ),
            category="critical",
        )
        if self._control_bot is not None:
            self._control_task = asyncio.create_task(self._control_worker())
            log.info("control bot task started")
        while not self._stop.is_set():
            try:
                await self._run_once()
                backoff = 1.0  # a clean cycle resets the reconnect backoff
            except AuthRequired as exc:
                log.error("%s", exc)
                self.request_stop()
                exit_code = 3
            except ChannelNotAccessible as exc:
                log.error("%s", exc)
                self.request_stop()
                exit_code = 4
            except asyncio.CancelledError:
                break
            except Exception as exc:  # noqa: BLE001
                if isinstance(exc, (ConnectivityError, ConnectionError, OSError, FloodWaitError)):
                    log.error(
                        "%s during service run; retrying after backoff %.1fs over direct networking",
                        exc.__class__.__name__,
                        backoff,
                    )
                elif isinstance(exc, ChannelPrivateError):
                    log.error("channel is private/gone; verify selection with 'tg-ingest diagnostics telegram'")
                    exit_code = 4
                else:
                    log.error("unexpected service error (%s): %s", exc.__class__.__name__, str(exc)[:200])
                self._notify_service_event(
                    event_key=f"service:error:{exc.__class__.__name__}",
                    text=f"tg-ingest service error: {exc.__class__.__name__}: {str(exc)[:200]}",
                    category="critical",
                )
                if self._stop.is_set():
                    break
                with contextlib.suppress(Exception):
                    await self._client.disconnect()
                self._build_fresh_client()
                if isinstance(exc, FloodWaitError):
                    # FloodWait is an instruction, not a hint: never reconnect
                    # earlier than Telegram explicitly allows.
                    delay = exc.seconds + random.uniform(0, 1)
                    backoff = 1.0
                else:
                    delay = min(backoff, self.cfg.reconnect_backoff_max_s) + random.uniform(0, backoff / 4)
                    backoff = min(backoff * 2, self.cfg.reconnect_backoff_max_s)
                await self._sleep_with_stop(delay)
        await self._shutdown_tasks()
        self.trading.store.audit(
            "serve_stopped",
            "lifecycle",
            "serve_stopped",
            "serve process stopped",
            event_type="lifecycle.serve_stopped",
            severity="INFO",
        )
        self._notify_service_event(
            event_key="service:serve_stopped",
            text="tg-ingest serve stopped",
            category="critical",
        )
        return exit_code

    def _build_fresh_client(self) -> None:
        self._client = build_client(self.cfg)

    async def _run_once(self) -> None:
        self.cfg.ensure_dirs()
        # Re-entrency guard: every new connection cycle must first terminate
        # tasks started by a previous cycle (a duplicate backfill worker or
        # queue consumer would leak FloodWait-prone loops and double claim).
        await self._reap_background_tasks()
        await connect_and_verify(self.cfg, self._client)
        recovered = self.repo.requeue_expired_claims()
        if recovered:
            log.info("re-queued %s item(s) left in 'processing' state by a previous crashed run", recovered)
        log.info("telegram session verified; transport=direct TCP/TLS")
        self._refresh_trading_readiness()
        await self._verify_mexc_readiness()
        await self._resolve_channel_entity()
        self._refresh_trading_readiness()
        # Capture Telegram's newest visible id and the newest already-stored id
        # *before* live handlers are attached.  Messages that arrive afterwards
        # are genuinely new and must stay above the boundary; recovered
        # downtime traffic is separately marked non-tradeable by source.
        startup_max = await self._startup_boundary_snapshot()
        # Persist the forward-only, per-channel boundary before any live
        # handler can run.  If Telegram's latest id cannot be established, the
        # boundary is left unarmed and trading readiness fails closed.
        self._arm_trading_boundary(startup_max)
        self._register_handlers()
        await self._run_recovery_sweep_if_needed()
        self._start_background_work()
        await self._wait_until_stopped_or_disconnected()

    # --------------------------------------------------------------- setup

    async def _resolve_channel_entity(self) -> None:
        selected = self.repo.selected_channel()
        if selected is None:
            raise ChannelNotAccessible(
                "no channel selected; run 'tg-ingest channels list' and 'tg-ingest channel select'"
            )
        try:
            entity = await self._client.get_entity(PeerChannel(selected.channel_id))
        except (ChannelPrivateError, ValueError) as exc:
            raise ChannelNotAccessible(
                f"channel (id {selected.channel_id}) not accessible with this session over direct Telegram: "
                f"{exc.__class__.__name__}"
            ) from exc
        title = getattr(entity, "title", None) or selected.title
        self.repo.ensure_channel(
            selected.channel_id,
            int(getattr(entity, "access_hash", selected.access_hash) or selected.access_hash),
            getattr(entity, "username", None) or selected.username,
            str(title),
        )
        self._entity = entity
        self._selected_channel_id = selected.channel_id
        self._selected_marked_id = marked_channel_id(selected.channel_id)
        log.info("listening to channel: id=%s marked=%s title=%r", selected.channel_id, self._selected_marked_id, title)

    def _refresh_trading_readiness(self) -> None:
        """Expose the live process's verified state to the submission gate."""

        setter = getattr(self.trading, "set_runtime_readiness", None)
        if not callable(setter):
            return
        client = self._client

        def telegram_ready() -> bool:
            connected = getattr(client, "is_connected", None)
            try:
                return bool(connected()) if callable(connected) else False
            except Exception:  # noqa: BLE001 - readiness must fail closed
                return False

        def channel_ready() -> bool:
            return bool(self._selected_channel_id)

        def boundary_ready() -> bool:
            return bool(self._boundary_ready)

        setter(telegram=telegram_ready, channel=channel_ready, activation_boundary=boundary_ready)

    async def _verify_mexc_readiness(self) -> None:
        verifier = getattr(self.trading, "verify_mexc_readiness", None)
        if not callable(verifier):
            return
        try:
            verified = await asyncio.to_thread(verifier)
        except Exception as exc:  # noqa: BLE001 - report, let the gate fail closed
            log.error("exchange readiness verification failed (%s)", exc.__class__.__name__)
            return
        if not verified:
            # Owner policy: the startup account check is diagnostics only — it
            # is not a per-order gate; pause/emergency/BUY-block still apply.
            log.error("exchange account readiness could not be verified; recorded for diagnostics (not an order gate)")

    async def _startup_boundary_snapshot(self) -> int | None:
        """Return the newest message identity visible before handlers start.

        Requirement: a signal delivered during downtime must never trade after
        restart.  Stored rows cover what the process saw before stopping;
        Telegram's newest visible id covers messages the process never stored.
        If Telegram cannot confirm its newest id, return None so the caller
        fails closed instead of inventing a boundary.
        """

        assert self._selected_channel_id is not None
        stored_max = int(self.repo.max_message_id(self._selected_channel_id) or 0)
        getter = getattr(self._client, "get_messages", None)
        if not callable(getter):
            self._boundary_error = "Telegram client cannot enumerate the newest channel message"
            log.error("%s; trading remains blocked", self._boundary_error)
            return None
        try:
            messages = await getter(self._entity, limit=1)
        except Exception as exc:  # noqa: BLE001 - unverifiable boundary fails closed
            self._boundary_error = f"Telegram newest-message query failed ({exc.__class__.__name__})"
            log.error("%s; trading remains blocked", self._boundary_error)
            return None
        latest = 0
        if messages:
            try:
                first = messages[0]
            except (TypeError, KeyError, IndexError):
                first = messages
            try:
                latest = int(getattr(first, "id", 0) or 0)
            except (TypeError, ValueError):
                latest = 0
        return max(stored_max, latest)

    def _arm_trading_boundary(self, startup_max: int | None) -> int | None:
        """Persist the forward-only per-channel boundary and set readiness.

        A ``None`` snapshot means the latest Telegram identity could not be
        established reliably.  The process keeps ingesting for observation, but
        new-entry protection stays fail-closed: the boundary is enforced
        per-message in ``TradingEngine.process_item`` (an unset boundary
        refuses historical signals), not by the submission gate.
        """

        store = getattr(self.trading, "store", None)
        if store is None or self._selected_channel_id is None:
            self._boundary_ready = False
            self._boundary_error = "trading store or selected channel is unavailable"
            return None
        if startup_max is None:
            self._boundary_ready = False
            self._boundary_error = self._boundary_error or "newest Telegram message id unavailable"
            store.audit(
                "serve_boundary",
                "lifecycle",
                "activation_boundary_unavailable",
                self._boundary_error,
                event_type="recovery.activation_boundary_unavailable",
                severity="CRITICAL",
            )
            self._notify_service_event(
                event_key="service:activation_boundary_unavailable",
                text=(
                    "⚠️ مرز فعال‌سازی سیگنال برقرار نشد؛ اجرای سفارش جدید متوقف است. "
                    f"دلیل: {self._boundary_error}"
                ),
                category="critical",
            )
            return None
        try:
            boundary = store.ensure_activation_boundary(self._selected_channel_id, minimum=startup_max)
        except Exception as exc:  # noqa: BLE001 - unverifiable boundary fails closed
            self._boundary_ready = False
            self._boundary_error = f"activation boundary persistence failed ({exc.__class__.__name__})"
            log.error("%s; trading remains blocked", self._boundary_error)
            return None
        self._boundary_ready = True
        self._boundary_error = None
        log.info(
            "trading activation boundary armed for channel %s at message id %s (startup max %s)",
            self._selected_channel_id,
            boundary,
            startup_max,
        )
        # Re-install the callback with the now-true state; the first readiness
        # refresh ran before the boundary existed and must not leave a stale
        # fail-closed callback behind.
        self._refresh_trading_readiness()
        return int(boundary)

    def _register_handlers(self) -> None:
        marked = self._selected_marked_id
        assert marked is not None

        def _is_target(chat_id: Any) -> bool:
            try:
                return int(chat_id) == marked
            except (TypeError, ValueError):
                peer = getattr(chat_id, "channel_id", None)
                return peer is not None and marked_channel_id(int(peer)) == marked

        @self._client.on(events.NewMessage())
        async def _on_new(event: events.NewMessage.Event) -> None:
            chat_id = getattr(event, "chat_id", None)
            if not _is_target(chat_id):
                return  # unrelated chat: never touched, message dropped
            await self._store_event_message(event.message, "live")

        @self._client.on(events.MessageEdited())
        async def _on_edited(event: events.MessageEdited.Event) -> None:
            chat_id = getattr(event, "chat_id", None)
            if not _is_target(chat_id):
                return
            await self._store_event_message(event.message, "live", is_edit=True)

        @self._client.on(events.Raw(UpdateDeleteChannelMessages))
        async def _on_deleted(update: UpdateDeleteChannelMessages) -> None:
            marked = tg_utils.get_peer_id(PeerChannel(update.channel_id))
            if not _is_target(marked):
                return
            changed = self.repo.mark_deleted(self._selected_channel_id or 0, update.messages)
            log.info("deletion event: %s message(s) newly marked deleted", changed)

    async def _store_event_message(self, message: Any, source: str, *, is_edit: bool = False) -> None:
        assert self._selected_channel_id is not None
        try:
            rec = message_to_record(self._selected_channel_id, message, source)
            result = self.repo.upsert_message(rec, is_edit=is_edit)
            self.repo.record_live_event(self._selected_channel_id, int(message.id))
            if result.outcome.value == "inserted":
                log.info("live message %s stored (media=%s)", message.id, rec.media_type or "text-only")
            elif result.outcome.value == "updated":
                log.info(
                    "live edit of %s stored (version %s -> %s)",
                    message.id,
                    result.old_version,
                    result.new_version,
                )
            await self._download_media_if_requested(message)
        except Exception as exc:  # noqa: BLE001
            log.error("failed to store live message %s: %s", getattr(message, "id", "?"), exc.__class__.__name__)

    async def _download_media_if_requested(self, message: Any) -> None:
        """Optional, default-off media download (only when explicitly configured)."""

        if not self.cfg.download_media or getattr(message, "media", None) is None:
            return
        try:
            path = await self._client.download_media(message, file=str(self.cfg.media_dir))
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "media download failed for message %s: %s",
                getattr(message, "id", "?"),
                exc.__class__.__name__,
            )
            return
        if path:
            with contextlib.suppress(OSError):  # pragma: no cover
                os.chmod(path, 0o600)

    # ------------------------------------------------------------ recovery

    async def _run_recovery_sweep_if_needed(self) -> None:
        assert self._selected_channel_id is not None
        state = self.repo.sync_state(self._selected_channel_id)
        last = state.get("live_last_seen_message_id")
        if last is None:
            log.info("no previous live checkpoint; recovery sweep not needed this cycle")
            return
        caught = await self.sweep_gap(int(last))
        refreshed = await self.refresh_recent_window(int(last))
        self.repo.record_recovery(self._selected_channel_id)
        log.info("recovery sweep complete: %s gap message(s) fetched, %s recent refreshed", caught, refreshed)
        self._notify_service_event(
            event_key="service:recovery_sweep",
            text=f"recovery sweep complete: {caught} gap message(s) fetched, {refreshed} recent refreshed",
            category="recovery",
        )

    async def sweep_gap(self, last_id: int) -> int:
        """Fetch messages with id > ``last_id`` (posted while offline).

        Pages upward from the stored live watermark until no newer message
        remains; the watermark advances only across gap paging so repeated
        sweeps do not re-fetch the same window.
        """

        count = 0
        floor_id = last_id
        while not self._stop.is_set():
            page_ids: list[int] = []
            try:
                async for msg in self._client.iter_messages(
                    self._entity, reverse=True, min_id=floor_id, limit=self.cfg.recovery_sweep_size
                ):
                    self._store_message_direct(msg, "recovery")
                    page_ids.append(int(msg.id))
            except FloodWaitError as exc:
                wait = exc.seconds + 1
                log.warning("flood-wait %ss during gap sweep; sleeping then stopping this cycle", wait)
                await self._sleep_with_stop(wait)
                break
            if not page_ids:
                break
            count += len(page_ids)
            top_id = max(page_ids)
            if top_id > floor_id:
                self.repo.record_live_event(self._selected_channel_id or 0, top_id)
                floor_id = top_id
            if len(page_ids) < self.cfg.recovery_sweep_size:
                break
        return count

    async def refresh_recent_window(self, last_id: int) -> int:
        """Refresh the N most recent stored messages (catches offline edits)."""

        count = 0
        try:
            lower = max(1, last_id - self.cfg.recovery_sweep_size)
            batch = await self._client.get_messages(
                self._entity, limit=self.cfg.recovery_sweep_size, offset_id=last_id + 1, min_id=lower
            )
            for msg in batch:
                if msg is None:
                    continue
                self._store_message_direct(msg, "recovery")
                count += 1
        except FloodWaitError as exc:
            log.warning("flood-wait %ss during recent-window refresh", exc.seconds)
            await self._sleep_with_stop(exc.seconds + 1)
        return count

    def _store_message_direct(self, msg: Any, source: str) -> None:
        self.repo.upsert_message(message_to_record(self._selected_channel_id or 0, msg, source))

    # ---------------------------------------------------------- background

    def _start_background_work(self) -> None:
        assert self._selected_channel_id is not None
        state = self.repo.sync_state(self._selected_channel_id)
        status = state.get("backfill_status", "not_started")
        if status in ("not_started", "in_progress"):
            self._backfill_task = asyncio.create_task(self._backfill_worker())
            log.info("history import scheduled (status=%s)", status)
        else:
            log.info("history import already done; skipping backfill")
        self._register_trading_handlers()
        self._queue_task = asyncio.create_task(self.proc_engine.run(self._stop))
        self._recon_task = asyncio.create_task(self._reconciliation_worker())
        if self._trade_manager() is not None:
            self._monitor_task = asyncio.create_task(self._market_worker())

    def _register_trading_handlers(self) -> None:
        async def _handle(item, record):
            await asyncio.to_thread(self.trading.process_item, item, record)

        self.proc_engine.register_handler("message", _handle)

    async def _control_worker(self) -> None:
        """Keep the controller alive independently of Telegram reconnects."""

        assert self._control_bot is not None
        while not self._stop.is_set():
            try:
                await self._control_bot.run(self._stop)
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - control failures must not stop ingestion
                log.error("control bot crashed (%s); retrying in 5s", exc.__class__.__name__)
                await self._sleep_with_stop(5)

    def _trade_manager(self) -> Any | None:
        return getattr(self.trading, "trade_manager", None)

    def _build_monitor(self) -> Any | None:
        """Create the live market monitor from the engine's price reader."""

        fetch_price = getattr(self.trading, "fetch_market_price", None)
        if fetch_price is None:
            log.error("live trading engine has no market price reader; monitor not started")
            return None
        fetch_prices = getattr(self.trading, "fetch_market_prices", None)
        try:
            from .trading.monitor import MarketMonitor

            return MarketMonitor(
                cfg=self.cfg,
                fetch_price=fetch_price,
                fetch_prices=fetch_prices,
                on_price=self._enqueue_tick,
            )
        except Exception as exc:  # noqa: BLE001 - monitoring is best effort
            log.error("market monitor construction failed (%s)", exc.__class__.__name__)
            return None

    def _enqueue_tick(self, symbol: str, price: Any, received_at: float) -> None:
        """Hand a tick to the worker thread without blocking the price feed."""

        tick_queue = self._tick_queue
        if tick_queue is None:
            return
        try:
            tick_queue.put_nowait((symbol, price, received_at))
        except queue.Full:
            # Prices are ephemeral: prefer the freshest tick over a backlog.
            with contextlib.suppress(queue.Empty):
                tick_queue.get_nowait()
            with contextlib.suppress(queue.Full):
                tick_queue.put_nowait((symbol, price, received_at))

    def _start_tick_worker(self, trade_manager: Any) -> None:
        if self._tick_thread is not None and self._tick_thread.is_alive():
            return
        self._tick_queue = queue.Queue(maxsize=1000)
        self._tick_stop = threading.Event()

        def _run() -> None:
            while not self._tick_stop.is_set():
                tick_queue = self._tick_queue
                if tick_queue is None:
                    return
                try:
                    item = tick_queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                if item is None:
                    return
                symbol, price, received_at = item
                try:
                    trade_manager.on_tick(symbol, price, received_at)
                except Exception as exc:  # noqa: BLE001 - never kill the worker
                    log.error(
                        "trade tick failed for %s (%s); continuing",
                        symbol,
                        exc.__class__.__name__,
                    )

        self._tick_thread = threading.Thread(target=_run, name="trade-tick-worker", daemon=True)
        self._tick_thread.start()

    def _stop_tick_worker(self) -> None:
        self._tick_stop.set()
        if self._tick_queue is not None:
            with contextlib.suppress(queue.Full):
                self._tick_queue.put_nowait(None)
        thread = self._tick_thread
        self._tick_thread = None
        if thread is not None:
            thread.join(timeout=2.0)
        self._tick_queue = None

    async def _sync_monitor_symbols(self) -> None:
        """Subscribe the monitor to every symbol with a non-terminal trade."""

        monitor = self._monitor
        trade_manager = self._trade_manager()
        if monitor is None or trade_manager is None:
            return
        store = getattr(trade_manager, "store", None)
        if store is None:
            return
        try:
            trades = store.list_trades()
        except Exception as exc:  # noqa: BLE001 - keep the monitor alive
            log.error("trade symbol lookup failed (%s)", exc.__class__.__name__)
            return
        # Only two states need price ticks: a conditional entry waiting for its
        # trigger, and an unprotected position that must alert when it crosses
        # its stop-loss.  Native OCO exits are held by MEXC, so polling their
        # symbols added weight without adding safety (F-04).
        watched_states = {"pending_entry", "unprotected_critical"}
        active = {
            str(trade.get("symbol") or "").upper()
            for trade in trades
            if trade.get("trade_state") in watched_states and trade.get("symbol")
        }
        for symbol in sorted(self._subscribed_symbols - active):
            try:
                await monitor.unsubscribe(symbol)
            except Exception as exc:  # noqa: BLE001
                log.error("unsubscribe failed for %s (%s)", symbol, exc.__class__.__name__)
                continue
            self._subscribed_symbols.discard(symbol)
        for symbol in sorted(active - self._subscribed_symbols):
            try:
                await monitor.subscribe(symbol)
            except Exception as exc:  # noqa: BLE001
                log.error("subscribe failed for %s (%s)", symbol, exc.__class__.__name__)
                continue
            self._subscribed_symbols.add(symbol)

    async def _market_worker(self) -> None:
        """Run the price monitor and keep its subscriptions in sync."""

        trade_manager = self._trade_manager()
        if trade_manager is None:
            return
        monitor = self._monitor or self._build_monitor()
        if monitor is None:
            return
        self._monitor = monitor
        try:
            await monitor.start()
        except Exception as exc:  # noqa: BLE001 - trading still runs without ticks
            log.error("market monitor failed to start (%s)", exc.__class__.__name__)
            self._notify_service_event(
                event_key=f"service:market_monitor_start_failed:{exc.__class__.__name__}",
                text=f"market monitor failed to start: {exc.__class__.__name__}",
                category="critical",
            )
            return
        log.info("market monitor started for conditional-entry/TP/SL lifecycle")
        self._start_tick_worker(trade_manager)
        try:
            while not self._stop.is_set():
                await self._sync_monitor_symbols()
                await self._sleep_with_stop(2.0)
        finally:
            self._stop_tick_worker()
            with contextlib.suppress(Exception):
                await monitor.stop()
            self._monitor = None
            self._subscribed_symbols.clear()

    async def _reconciliation_worker(self) -> None:
        interval = max(5.0, self.cfg.trading.recon_interval_s)
        trade_manager = self._trade_manager()
        if trade_manager is not None:
            try:
                # Rehydrate trades before any tick can act on them. Lifecycle
                # recovery can also place pending protection or retry cancels;
                # uncertain submissions are not blindly resubmitted.
                await asyncio.to_thread(trade_manager.recover_on_startup)
            except Exception as exc:  # noqa: BLE001
                log.error("trade recovery failed (%s); continuing", exc.__class__.__name__)
                self._notify_service_event(
                    event_key=f"service:trade_recovery_failed:{exc.__class__.__name__}",
                    text=f"trade recovery failed: {exc.__class__.__name__}; read-only reconciliation continues",
                    category="critical",
                )
        while not self._stop.is_set():
            try:
                reconcile_stats = await asyncio.to_thread(self.trading.reconcile_pending)
                if getattr(reconcile_stats, "parked", 0):
                    log.debug(
                        "reconciliation deferred %s intent(s) by eligibility/backoff gate",
                        reconcile_stats.parked,
                    )
                resume = getattr(self.trading, "resume_planned_intents", None)
                if callable(resume):
                    await asyncio.to_thread(resume)
                if trade_manager is not None:
                    await asyncio.to_thread(trade_manager.reconcile_all_open)
                # Notification delivery belongs to the independent dispatcher.
                # The trading/reconciliation worker never performs Telegram I/O.
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - reconciliation must never kill ingestion
                log.error("reconciliation sweep failed (%s); continuing", exc.__class__.__name__)
                self._notify_service_event(
                    event_key=f"service:reconciliation_failed:{exc.__class__.__name__}",
                    text=f"reconciliation sweep failed: {exc.__class__.__name__}; no order was submitted",
                    category="critical",
                )
            await self._sleep_with_stop(interval)

    async def _backfill_worker(self) -> None:
        attempt = 0
        while not self._stop.is_set():
            try:
                report: BackfillReport = await self._backfill_runner(
                    self._client, self.repo, self.cfg, channel_bare_id=self._selected_channel_id
                )
                if report.completed:
                    log.info(
                        "history import done: discovered=%s inserted=%s updated=%s unchanged=%s failed=%s",
                        report.discovered,
                        report.inserted,
                        report.updated,
                        report.unchanged,
                        report.failed,
                    )
                    return
                if report.abort_reason:
                    log.error("history import aborted: %s", report.abort_reason)
                    return
                log.warning("history import pass ended without completion; retrying (checkpoint preserved)")
                await self._sleep_with_stop(30)
                continue
            except FloodWaitError as exc:
                attempt += 1
                # Honor the server-provided wait exactly; normal backoff caps do
                # not apply to FloodWait.
                delay = exc.seconds + random.uniform(0, 1)
                log.error("backfill attempt %s hit FloodWait; retrying in %.0fs", attempt, delay)
                await self._sleep_with_stop(delay)
                continue
            except (BackfillError, RPCError) as exc:
                attempt += 1
                delay = min(self.cfg.reconnect_backoff_max_s, 2 ** min(attempt, 9)) + random.uniform(0, 2)
                log.error("backfill attempt %s failed (%s); retrying in %.0fs", attempt, exc.__class__.__name__, delay)
                self._notify_service_event(
                    event_key=f"service:backfill_failed:{exc.__class__.__name__}",
                    text=f"history import attempt failed: {exc.__class__.__name__}; retrying with backoff",
                    category="recovery",
                )
                await self._sleep_with_stop(delay)
                continue
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001  (survivability never lets backfill kill the live loop)
                attempt += 1
                log.error("backfill crashed (%s) on attempt %s; retrying later", exc.__class__.__name__, attempt)
                self._notify_service_event(
                    event_key=f"service:backfill_crashed:{exc.__class__.__name__}",
                    text=f"history import crashed: {exc.__class__.__name__}; retrying later",
                    category="recovery",
                )
                await self._sleep_with_stop(min(300, 10 * attempt))

    # ------------------------------------------------------------ main loop

    async def _wait_until_stopped_or_disconnected(self) -> None:
        stop_task = asyncio.create_task(self._stop.wait())
        try:
            disconnect_task = asyncio.ensure_future(self._client.run_until_disconnected())
        except Exception:  # pragma: no cover
            stop_task.cancel()
            raise
        disconnect_done = asyncio.create_task(self._wait_for_task(disconnect_task))
        try:
            done, _ = await asyncio.wait({stop_task, disconnect_done}, return_when=asyncio.FIRST_COMPLETED)
            if stop_task in done and self._stop.is_set():
                with contextlib.suppress(Exception):
                    await self._client.disconnect()
            elif disconnect_done in done:
                log.info("telegram connection dropped (will reconnect with backoff)")
        finally:
            for task in (stop_task, disconnect_done):
                if not task.done():
                    task.cancel()

    async def _wait_for_task(self, task: asyncio.Task) -> None:
        try:
            await task
        except (asyncio.CancelledError, Exception) as exc:  # noqa: BLE001
            if not self._stop.is_set():
                log.debug("telegram runner ended with %s", type(exc).__name__)

    async def _sleep_with_stop(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)

    # ------------------------------------------------------------- cleanup

    async def _reap_background_tasks(self) -> None:
        """Cancel and await tasks of a previous connection cycle (if any)."""

        for attr in ("_backfill_task", "_queue_task", "_recon_task", "_monitor_task"):
            task = getattr(self, attr, None)
            if task is None or task.done():
                setattr(self, attr, None)
                continue
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
            setattr(self, attr, None)
        self._stop_tick_worker()

    async def _shutdown_tasks(self) -> None:
        await self._reap_background_tasks()
        task, self._control_task = self._control_task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        with contextlib.suppress(Exception):
            await self._client.disconnect()
        log.info("ingest service stopped")
