"""Live-trading guard (filled in by the safety-gates step)."""

from __future__ import annotations

from typing import Any

from ..config import AppConfig, ConfigError


def enforce_live_guard(cfg: AppConfig, adapter: Any, *, checker: Any | None = None) -> None:
    raise ConfigError("live Toobit trading is not enabled in this build; use EXCHANGE_MODE=dry_run")
