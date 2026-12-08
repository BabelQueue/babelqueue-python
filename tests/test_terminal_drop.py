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


class BrokerOwnedExhaustionTest(unittest.TestCase):
    """ADR-0044 decision 5 (owner decision 2026-12-05): on a transport whose broker owns the terminal
    decision (SQS ``RedrivePolicy``, Azure Service Bus ``MaxDeliveryCount``) an exhausted handler failure
    and an unknown URN under ``fail`` with the DLQ off are neither deleted/completed nor a terminal drop:
    SQS is left alone, Azure Service Bus abandons the lock (no explicit ``DeadLetter``)."""

    URL = "http://fake/orders"

    def sqs(self, **kwargs: Any) -> Any:
        from babelqueue.sqs_transport import SqsTransport
        from test_sqs_transport import FakeSQS

        fake = FakeSQS()
        fake.seed(self.URL, _body("urn:babel:other" if kwargs.pop("unknown", False) else URN), 3)  # count 3 = the cap
        transport = SqsTransport("sqs://", client=fake, queue_url_prefix="http://fake")
        app = BabelQueue(transport=transport, queue="orders", max_attempts=3, **kwargs)
        return app, fake

    def asb(self, unknown: bool = False, **kwargs: Any) -> Any:
        from babelqueue.asb_transport import AsbTransport
        from test_asb_transport import FakeClient, FakeReceived, FakeReceiver

        received = FakeReceived(_body("urn:babel:other" if unknown else URN), delivery_count=3)
        receiver = FakeReceiver([received])
        app = BabelQueue(
            transport=AsbTransport(client=FakeClient(receiver=receiver)), queue="orders", max_attempts=3, **kwargs
        )
        return app, receiver, received

    def consume(self, app: BabelQueue) -> _Records:
        app.register(URN, _fails)
        with _Records() as records:
            app.consume("orders", max_messages=1, timeout=0, handle_signals=False)
        return records

    def assert_native_not_a_drop(self, records: _Records) -> None:
        self.assertEqual([], records.drops())
        self.assertTrue(any("native mechanism" in r.getMessage() for r in records.records))

    def test_sqs_exhausted_handler_failure_is_not_deleted(self) -> None:
        app, fake = self.sqs()
        records = self.consume(app)
        self.assertEqual([], fake.deleted)  # the RedrivePolicy takes over after visibility expiry
        self.assertEqual([], fake.sent)
        self.assert_native_not_a_drop(records)

    def test_sqs_unknown_urn_under_fail_at_the_cap_is_not_deleted(self) -> None:
        app, fake = self.sqs(unknown=True)
        records = self.consume(app)
        self.assertEqual([], fake.deleted)
        self.assertEqual([], fake.sent)
        self.assert_native_not_a_drop(records)

    def test_asb_exhausted_handler_failure_is_abandoned_not_completed_or_dead_lettered(self) -> None:
        app, receiver, received = self.asb()
        records = self.consume(app)
        self.assertEqual([received], receiver.abandoned)  # MaxDeliveryCount takes over
        self.assertEqual([], receiver.completed)
        self.assertEqual([], receiver.dead_lettered)  # no explicit DeadLetter
        self.assert_native_not_a_drop(records)

    def test_asb_unknown_urn_under_fail_at_the_cap_is_abandoned(self) -> None:
        app, receiver, received = self.asb(unknown=True)
        records = self.consume(app)
        self.assertEqual([received], receiver.abandoned)
        self.assertEqual([], receiver.completed)
        self.assertEqual([], receiver.dead_lettered)
        self.assert_native_not_a_drop(records)

    def test_the_capability_decides_not_the_transport_name(self) -> None:
        # A plain NativeSettler (the SQS shape) is left untouched; an Abandoner (the ASB shape) abandons;
        # a transport with neither still ends the message itself with the terminal-drop warning.
        from babelqueue.transport import InMemoryTransport

        class Native(InMemoryTransport):
            natives: List[str] = []
            acks = 0

            def settle_native(self, message: ReceivedMessage, reason: str, description: str) -> None:
                self.natives.append(reason)

            def ack(self, message: ReceivedMessage) -> None:
                self.acks += 1

        class Abandoning(Native):
            abandoned = 0

            def abandon(self, message: ReceivedMessage) -> None:
                self.abandoned += 1

        for transport_class in (Native, Abandoning):
            with self.subTest(transport=transport_class.__name__):
                transport = transport_class()
                transport.natives = []
                app = BabelQueue(transport=transport, queue="orders", max_attempts=3)
                app.register(URN, _fails)
                with _Records() as records:
                    app.dispatch(ReceivedMessage(body=_body(attempts=2), queue="orders"))
                self.assertEqual(0, transport.acks)
                self.assertEqual([], records.drops())
        plain = InMemoryTransport()
        app = BabelQueue(transport=plain, queue="orders", max_attempts=3)
        app.register(URN, _fails)
        with _Records() as records:
            app.dispatch(ReceivedMessage(body=_body(attempts=2), queue="orders"))
        self.assertEqual(1, len(records.drops()))

    def test_the_dead_letter_strategy_with_the_dlq_off_stays_a_terminal_drop_on_sqs(self) -> None:
        # ADR-0044 decision 4 is untouched: the ``dead_letter`` strategy with the DLQ off is a logged drop
        # (DeleteMessage plus one warning), never a write and never the native hand-over.
        app, fake = self.sqs(unknown=True, on_unknown_urn=UnknownUrnStrategy.DEAD_LETTER)
        records = self.consume(app)
        self.assertEqual(1, len(fake.deleted))
        self.assertEqual([], fake.sent)
        (record,) = records.drops()
        self.assertEqual("dead_letter_disabled", record.reason)  # type: ignore[attr-defined]


if __name__ == "__main__":
    unittest.main()
