"""Structured logging.

JSON logs in every non-development environment, human readable console output locally.
Card numbers, CVVs and full API keys are never logged; :func:`redact` is applied to any
free-form string that could contain a PAN.
"""

from __future__ import annotations

import logging
import re
import sys
from typing import Any

import structlog

from payments.config import Settings
from payments.context import context_dict

# 13-19 digit sequences with optional separators: candidate PANs.
_PAN_PATTERN = re.compile(r"(?<!\d)(?:\d[ -]?){12,18}\d(?!\d)")
_API_KEY_PATTERN = re.compile(r"\b(?:ak|sk)_(?:test|live)_[A-Za-z0-9]{8,}\b")


def redact(value: str) -> str:
    """Best-effort removal of secrets from a log line."""
    value = _API_KEY_PATTERN.sub("[REDACTED_KEY]", value)
    return _PAN_PATTERN.sub("[REDACTED_PAN]", value)


def _add_context(
    _logger: object, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    for key, value in context_dict().items():
        event_dict.setdefault(key, value)
    if "event" in event_dict and isinstance(event_dict["event"], str):
        event_dict["event"] = redact(event_dict["event"])
    return event_dict


def _drop_color_message(
    _logger: object, method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    """uvicorn injects a ``color_message`` that structlog cannot format."""
    event_dict.pop("color_message", None)
    return event_dict


def configure_logging(settings: Settings) -> None:
    level = getattr(logging, settings.log_level.upper(), logging.INFO)

    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        _drop_color_message,
        _add_context,
    ]

    if settings.log_format == "json":
        renderer: structlog.types.Processor = structlog.processors.JSONRenderer(
            sort_keys=True, ensure_ascii=False
        )
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=sys.stderr.isatty())

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)

    # Quieten noisy libraries while keeping their warnings visible.
    for noisy in ("uvicorn.access", "uvicorn.error", "sqlalchemy.engine", "httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(max(level, logging.INFO))

    logging.captureWarnings(True)


def get_logger(name: str | None = None, **initial: Any) -> structlog.BoundLogger:
    logger = structlog.get_logger(name)
    return logger.bind(**initial) if initial else logger
