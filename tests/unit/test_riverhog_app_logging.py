from __future__ import annotations

import logging

from riverhog_api.http_app import _configure_logging


def test_configured_log_level_covers_transfer_telemetry() -> None:
    transfer_logger = logging.getLogger("riverhog.transfer")
    original_level = transfer_logger.level
    try:
        _configure_logging("INFO")
        assert transfer_logger.level == logging.INFO
    finally:
        transfer_logger.setLevel(original_level)


def test_logging_off_skips_handler_setup_and_access_record_filtering(monkeypatch) -> None:
    names = (
        "riverhog.transfer",
        "riverhog_api",
        "riverhog_core",
        "uvicorn",
        "uvicorn.access",
        "httpx",
        "httpcore",
    )
    original_levels = {name: logging.getLogger(name).level for name in names}

    def forbidden(*_args, **_kwargs):
        raise AssertionError("disabled logging still configured output handlers")

    monkeypatch.setattr(logging, "basicConfig", forbidden)
    try:
        _configure_logging("DEBUG", enabled=False)
        for name in names:
            assert not logging.getLogger(name).isEnabledFor(logging.CRITICAL)
    finally:
        for name, level in original_levels.items():
            logging.getLogger(name).setLevel(level)
