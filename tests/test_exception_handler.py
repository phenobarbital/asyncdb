# Copyright (C) 2018-present Jesus Lara
#
"""Tests for the asyncio loop exception handler installed by AsyncDB drivers."""
import asyncio
import logging
from unittest.mock import MagicMock

import pytest

from asyncdb.exceptions import default_exception_handler


@pytest.fixture
def loop() -> MagicMock:
    """A stand-in loop that records calls to ``default_exception_handler``."""
    return MagicMock(spec=asyncio.AbstractEventLoop)


def test_message_only_context_does_not_raise(loop: MagicMock) -> None:
    """A warning such as "Unclosed client session" is reported once, never raised."""
    context = {"client_session": object(), "message": "Unclosed client session"}

    default_exception_handler(loop, context)

    loop.default_exception_handler.assert_called_once_with(context)


def test_exception_context_does_not_raise(loop: MagicMock, caplog: pytest.LogCaptureFixture) -> None:
    """A context carrying an exception is reported and summarized, never raised."""
    context = {"message": "Task exception was never retrieved", "exception": ValueError("boom")}

    with caplog.at_level(logging.ERROR):
        default_exception_handler(loop, context)

    loop.default_exception_handler.assert_called_once_with(context)
    assert "ValueError" in caplog.text


def test_cancelled_error_is_not_reported(loop: MagicMock) -> None:
    """Task cancellation is not an error: nothing is reported."""
    context = {"message": "cancelled", "exception": asyncio.CancelledError()}

    default_exception_handler(loop, context)

    loop.default_exception_handler.assert_not_called()


def test_empty_context_does_not_raise(loop: MagicMock, caplog: pytest.LogCaptureFixture) -> None:
    """A context without message or exception is logged, never raised."""
    with caplog.at_level(logging.ERROR):
        default_exception_handler(loop, {})

    assert "no exception or message" in caplog.text


async def test_unclosed_session_warning_does_not_reach_unhandled_error(caplog: pytest.LogCaptureFixture) -> None:
    """On a real loop the handler no longer triggers "Unhandled error in exception handler"."""
    running = asyncio.get_running_loop()
    previous = running.get_exception_handler()
    running.set_exception_handler(default_exception_handler)
    try:
        with caplog.at_level(logging.DEBUG):
            running.call_exception_handler({"message": "Unclosed client session", "client_session": object()})
    finally:
        running.set_exception_handler(previous)

    assert "Unclosed client session" in caplog.text
    assert "Unhandled error in exception handler" not in caplog.text
    assert "Handler Error" not in caplog.text
