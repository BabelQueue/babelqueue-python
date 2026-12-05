"""ADR-0044: a message the runtime itself finishes without handling or keeping it (the DLQ is off) is a
terminal drop and writes exactly one warning with ``reason``, ``meta_id``, ``trace_id``, ``queue`` and
``attempts``; ``dead_letter: off`` never writes a record, the ``dead_letter`` strategy included."""

from __future__ import annotations

import json
import logging
import unittest
from typing import Any, List, Optional

from babelqueue import BabelQueue, EnvelopeCodec, UnknownUrnStrategy
from babelqueue.transport import ReceivedMessage

URN = "urn:babel:orders:created"


def _body(urn: str = URN, attempts: int = 0) -> str:
    envelope = EnvelopeCodec.make(urn, {"order_id": 1}, queue="orders")
    envelope["attempts"] = attempts
    return EnvelopeCodec.encode(envelope)


_GATED = _body()


def _fails(data: Any, meta: Any) -> None:
    raise RuntimeError("boom")


class _Records:
    """The WARNING+ records of every ``babelqueue`` logger raised while the block runs."""

    def __enter__(self) -> "_Records":
        self.records: List[logging.LogRecord] = []
        outer = self

        class Collector(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                outer.records.append(record)

        self._logger = logging.getLogger("babelqueue")
        self._handler = Collector(level=logging.WARNING)
        self._level = self._logger.level
        self._logger.addHandler(self._handler)
        self._logger.setLevel(logging.WARNING)
        return self

    def __exit__(self, *exc: Any) -> None:
        self._logger.removeHandler(self._handler)
        self._logger.setLevel(self._level)

    def drops(self) -> List[logging.LogRecord]:
        return [r for r in self.records if r.getMessage().startswith("Terminal drop")]


class TerminalDropTest(unittest.TestCase):
    def app(self, **kwargs: Any) -> BabelQueue:
        return BabelQueue("memory://", queue="orders", max_attempts=3, **kwargs)

    def dispatch(self, app: BabelQueue, body: str, route: str = "") -> None:
        app.dispatch(ReceivedMessage(body=body, queue="orders", route_urn=route))

    def assert_one_drop(
        self, records: _Records, reason: str, body: Optional[str], attempts: Optional[str]
    ) -> logging.LogRecord:
        (record,) = records.drops()
        self.assertEqual(1, len(records.records), "exactly one warning per terminal drop")
        self.assertEqual(logging.WARNING, record.levelno)
        self.assertEqual(reason, record.reason)  # type: ignore[attr-defined]
        self.assertIn("reason=" + reason, record.getMessage())
        self.assertEqual("orders", record.queue)  # type: ignore[attr-defined]
        self.assertEqual(attempts if attempts is not None else "", record.attempts)  # type: ignore[attr-defined]
        if body is None:
            self.assertEqual(("", ""), (record.meta_id, record.trace_id))  # type: ignore[attr-defined]
        else:
            envelope = json.loads(body)
            self.assertEqual(envelope["meta"]["id"], record.meta_id)  # type: ignore[attr-defined]
            self.assertEqual(envelope["trace_id"], record.trace_id)  # type: ignore[attr-defined]
            self.assertIn("meta_id=" + envelope["meta"]["id"], record.getMessage())
            self.assertIn("trace_id=" + envelope["trace_id"], record.getMessage())
        self.assertIn("queue=orders", record.getMessage())
        return record

    def test_an_exhausted_handler_failure_is_a_logged_drop(self) -> None:
        app = self.app()
        app.register(URN, _fails)
        body = _body(attempts=2)
        with _Records() as records:
            self.dispatch(app, body)
        self.assert_one_drop(records, "exhausted", body, "3")
        self.assertEqual(0, app.transport.size("orders"))
        self.assertEqual(0, app.transport.size("orders.dlq"))

    def test_a_retry_that_is_not_exhausted_is_not_a_drop(self) -> None:
        app = self.app()
        app.register(URN, _fails)
        with _Records() as records:
            self.dispatch(app, _body(attempts=0))
        self.assertEqual([], records.drops())
        self.assertEqual(1, app.transport.size("orders"))  # re-published with attempts + 1

    def test_an_unknown_urn_under_fail_ends_at_the_cap_with_unknown_urn(self) -> None:
        app = self.app()
        body = _body("urn:babel:other", attempts=2)
        with _Records() as records:
            self.dispatch(app, body)
        self.assert_one_drop(records, "unknown_urn", body, "3")
        self.assertEqual(0, app.transport.size("orders"))

    def test_an_unknown_urn_under_fail_is_bounded(self) -> None:
        app = self.app()
        deliveries = 0
        body: Optional[str] = _body("urn:babel:other")
        with _Records() as records:
            while body is not None and deliveries < 10:
                deliveries += 1
                self.dispatch(app, body)
                queue = app.transport._queues.get("orders")  # noqa: SLF001
                body = queue.popleft() if queue else None
        self.assertEqual(3, deliveries)
        self.assertEqual(1, len(records.drops()))

    def test_the_dead_letter_strategy_with_the_dlq_off_never_writes(self) -> None:
        app = self.app(on_unknown_urn=UnknownUrnStrategy.DEAD_LETTER)
        body = _body("urn:babel:other")
        with _Records() as records:
            self.dispatch(app, body)
        self.assert_one_drop(records, "dead_letter_disabled", body, "1")
        self.assertEqual(0, app.transport.size("orders"))
        self.assertEqual(0, app.transport.size("orders.dlq"))

    def test_the_dead_letter_strategy_with_the_dlq_on_still_writes(self) -> None:
        app = self.app(on_unknown_urn=UnknownUrnStrategy.DEAD_LETTER, dead_letter=True)
        with _Records() as records:
            self.dispatch(app, _body("urn:babel:other"))
        self.assertEqual([], records.records)
        self.assertEqual(1, app.transport.size("orders.dlq"))

    def test_an_explicit_delete_and_a_release_are_not_terminal_drops(self) -> None:
        app = self.app(on_unknown_urn=UnknownUrnStrategy.DELETE)
        with _Records() as records:
            self.dispatch(app, _body("urn:babel:other"))
        self.assertEqual([], records.drops())
        self.assertEqual(0, app.transport.size("orders"))
        app = self.app(on_unknown_urn=UnknownUrnStrategy.RELEASE)
        with _Records() as records:
            self.dispatch(app, _body("urn:babel:other"))
        self.assertEqual([], records.drops())
        self.assertEqual(1, app.transport.size("orders"))  # released verbatim: the explicit loop

    def test_a_poison_body_that_runs_out_its_attempts_is_exhausted_and_has_no_identity(self) -> None:
        app = self.app()
        body: Optional[str] = "not json"
        deliveries = 0
        with _Records() as records:
            while body is not None and deliveries < 10:
                deliveries += 1
                self.dispatch(app, body)
                queue = app.transport._queues.get("orders")  # noqa: SLF001
                body = queue.popleft() if queue else None
        self.assertEqual(3, deliveries)  # bounded by max_attempts: the bare ``{"attempts": N}`` is fed back
        self.assert_one_drop(records, "exhausted", None, "3")

    def test_the_dead_letter_strategy_on_a_poison_body_with_the_dlq_off_drops(self) -> None:
        app = self.app(on_unknown_urn=UnknownUrnStrategy.DEAD_LETTER)
        with _Records() as records:
            self.dispatch(app, "not json")
        self.assert_one_drop(records, "dead_letter_disabled", None, "1")  # counted attempts: 0 + 1
        self.assertEqual(0, app.transport.size("orders.dlq"))

    def test_a_poison_body_that_carries_attempts_logs_the_counted_value_on_every_path(self) -> None:
        # The same message must report the same attempts whichever way it ends (ADR-0044 decision 2).
        poison = '{"attempts":2}'
        exhausted = self.app()
        with _Records() as records:
            self.dispatch(exhausted, poison)
        self.assert_one_drop(records, "exhausted", None, "3")
        strategy = self.app(on_unknown_urn=UnknownUrnStrategy.DEAD_LETTER)
        with _Records() as records:
            self.dispatch(strategy, poison)
        self.assert_one_drop(records, "dead_letter_disabled", None, "3")

    def test_a_transport_classified_poison_record_logs_the_counted_attempts(self) -> None:
        # The Kafka shape: the transport classifies poison itself, the record carries its attempts
        # (``bq-attempts``), and the ``dead_letter`` strategy with the DLQ off drops it.
        app = self.app(on_unknown_urn=UnknownUrnStrategy.DEAD_LETTER)
        app.transport.classifies_poison = True
        with _Records() as records:
            self.dispatch(app, '{"attempts":2}')
        self.assert_one_drop(records, "dead_letter_disabled", None, "3")


if __name__ == "__main__":
    unittest.main()
