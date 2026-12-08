"""Apache Kafka transport tests.

The header projection and the ``attempts`` reconciliation (authoritative ``bq-attempts``
header, body fallback) — and the full publish / pop / ack flow — run with no broker and no
``confluent-kafka`` (the kafka import is lazy and the transport talks to injected
producer/consumer fakes). Only ``_build_producer``/``_build_consumer`` need the real package.
"""

from __future__ import annotations

import base64
import json
import unittest
from unittest import mock
from urllib.parse import quote

from babelqueue import BabelQueue, EnvelopeCodec, dead_letter
from babelqueue.kafka_transport import (
    DEFAULT_RETRY_TIERS_MS,
    NON_UTF8_ROUTE,
    POISON_ROUTE,
    KafkaDeliveryError,
    KafkaTransport,
    PoisonRoute,
)
from babelqueue.routing import UnknownUrnStrategy
from babelqueue.transport import NON_NUMERIC_ATTEMPTS_ROUTE
from babelqueue.transport import ReceivedMessage, make_transport

URN = "urn:babel:orders:created"


def body(attempts: int = 0) -> str:
    env = EnvelopeCodec.decode(
        EnvelopeCodec.encode(EnvelopeCodec.make(URN, {"order_id": 1042}, queue="orders"))
    )
    env["attempts"] = attempts
    return EnvelopeCodec.encode(env)


def header_map(headers):
    return {k: (v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v) for k, v in headers}


def _with_forbidden_key(raw: str) -> str:
    """``raw`` plus a forbidden top-level key (message-envelope.md §10), as a legacy producer sends."""
    return raw[:-1] + ',"timestamp":1}'


def poison_dlq(case: unittest.TestCase, value: bytes, original_queue: str = "orders", attempts: int = 0) -> dict:
    """Decode a poison DLQ record's body and assert its ``dead_letter`` block (§6.5, ADR-0009)."""
    parsed = json.loads(value.decode("utf-8"))
    block = parsed["dead_letter"]
    case.assertEqual(block["reason"], "poison")
    case.assertEqual(block["original_queue"], original_queue)
    case.assertEqual(block["attempts"], attempts)
    case.assertEqual(block["exception"], "BabelQueueError")
    case.assertTrue(block["error"].startswith("Undecodable BabelQueue body: "))
    return parsed


def _assert_no_codec_warnings(case: unittest.TestCase, fn) -> None:
    """Run ``fn`` and assert the codec logged nothing (``assertNoLogs`` needs Python 3.10+)."""
    import logging

    with case.assertLogs("babelqueue.codec", level="WARNING") as cm:
        fn()
        logging.getLogger("babelqueue.codec").warning("sentinel")
    case.assertEqual(cm.output, ["WARNING:babelqueue.codec:sentinel"])


class FakeMessage:
    def __init__(self, value, headers=None, err=None, key=None) -> None:
        self._value = value
        self._headers = headers or []
        self._err = err
        self._key = key

    def key(self):
        return self._key

    def value(self):
        return self._value

    def headers(self):
        return self._headers

    def error(self):
        return self._err


class FakeProducer:
    """Delivers every message successfully; delivery reports are served from ``flush``/``poll``
    (like librdkafka)."""

    def __init__(self) -> None:
        self.produced = []
        self._reports = []

    def produce(self, topic, value=None, headers=None, timestamp=None, on_delivery=None, **kw) -> None:
        self.produced.append(
            {
                "topic": topic,
                "value": value,
                "headers": headers,
                "timestamp": timestamp,
                "key": kw.get("key"),
            }
        )
        if on_delivery is not None:
            self._reports.append(on_delivery)

    def poll(self, _t):
        return 0

    def flush(self, *a):
        reports, self._reports = self._reports, []
        for report in reports:
            report(None, None)
        return 0


class FakeConsumer:
    def __init__(self, messages=()) -> None:
        self._messages = list(messages)
        self.committed = []

    def poll(self, timeout=None):
        return self._messages.pop(0) if self._messages else None

    def commit(self, message=None, asynchronous=True) -> None:
        self.committed.append(message)

    def close(self) -> None:
        pass


class OffsetMessage(FakeMessage):
    """A record that knows its place in a single-partition log."""

    def __init__(self, value, headers, offset, topic="orders", partition=0, key=None) -> None:
        super().__init__(value, headers=headers, key=key)
        self._offset, self._topic, self._partition = offset, topic, partition

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset


class OffsetConsumer:
    """A one-partition log with Kafka's cumulative position semantics: ``poll`` advances the
    in-memory position, ``commit(message)`` stores ``offset + 1`` for everything before it, and
    ``seek`` moves the in-memory position back."""

    def __init__(self, records) -> None:
        self.log = list(records)
        self.position = 0
        self.committed_offset = 0
        self.commits = []
        self.seeks = []

    def poll(self, timeout=None):
        if self.position >= len(self.log):
            return None
        record = self.log[self.position]
        self.position += 1
        return record

    def commit(self, message=None, asynchronous=True) -> None:
        self.committed_offset = message.offset() + 1
        self.commits.append(message.offset())

    def seek(self, partition) -> None:
        self.seeks.append((partition.topic, partition.partition, partition.offset))
        self.position = partition.offset

    def close(self) -> None:
        pass


def transport(producer=None, consumer=None) -> KafkaTransport:
    producer = producer if producer is not None else FakeProducer()
    consumer = consumer if consumer is not None else FakeConsumer()
    return KafkaTransport(
        producer=producer, consumer_factory=lambda _q: consumer, retry_tiers_ms=DEFAULT_RETRY_TIERS_MS
    )


class KafkaProjectionTest(unittest.TestCase):
    def test_projection_maps_contract_headers(self):
        raw = body()
        env = EnvelopeCodec.decode(raw)
        headers = header_map(KafkaTransport._projection(raw))

        self.assertEqual(headers["bq-job"], URN)
        self.assertEqual(headers["bq-trace-id"], env["trace_id"])
        self.assertEqual(headers["bq-message-id"], env["meta"]["id"])
        self.assertEqual(headers["bq-schema-version"], str(env["meta"]["schema_version"]))
        self.assertEqual(headers["bq-source-lang"], env["meta"]["lang"])
        self.assertEqual(headers["bq-attempts"], "0")

    def test_projection_values_are_bytes(self):
        for _key, value in KafkaTransport._projection(body(3)):
            self.assertIsInstance(value, bytes)

    def test_projection_of_garbage_is_empty(self):
        self.assertEqual(KafkaTransport._projection("not-json"), [])

    def test_reconcile_header_is_authoritative(self):
        out = KafkaTransport._reconcile(body(0), [("bq-attempts", b"2")])
        self.assertEqual(EnvelopeCodec.decode(out)["attempts"], 2)

    def test_reconcile_absent_header_falls_back_to_body(self):
        raw = body(3)
        self.assertEqual(KafkaTransport._reconcile(raw, []), raw)

    def test_reconcile_garbage_header_falls_back(self):
        raw = body(3)
        self.assertEqual(KafkaTransport._reconcile(raw, [("bq-attempts", b"x")]), raw)


class KafkaPublishTest(unittest.TestCase):
    def test_publish_writes_value_headers_and_timestamp(self):
        raw = body()
        env = EnvelopeCodec.decode(raw)
        producer = FakeProducer()
        transport(producer=producer).publish("orders", raw)

        self.assertEqual(len(producer.produced), 1)
        rec = producer.produced[0]
        self.assertEqual(rec["topic"], "orders")
        self.assertEqual(rec["value"], raw.encode("utf-8"))
        self.assertEqual(rec["timestamp"], env["meta"]["created_at"])
        self.assertEqual(header_map(rec["headers"])["bq-job"], URN)

    def test_publish_does_not_log_a_forbidden_key_drop(self):
        # The value is sent unchanged, so the header/timestamp projection must not claim a drop.
        raw = _with_forbidden_key(body())
        producer = FakeProducer()
        _assert_no_codec_warnings(self, lambda: transport(producer=producer).publish("orders", raw))
        self.assertEqual(producer.produced[0]["value"], raw.encode("utf-8"))
        self.assertEqual(header_map(producer.produced[0]["headers"])["bq-job"], URN)

    def test_publish_rejects_a_body_that_is_not_valid_utf8(self):
        # A user publish stays strict: a lone surrogate (e.g. from os.fsdecode) must raise
        # instead of being written as a non-UTF-8 record with no projected headers.
        bad = '{"name": "' + b"caf\xe9".decode("utf-8", "surrogateescape") + '"}'
        producer = FakeProducer()
        with self.assertRaises(UnicodeEncodeError):
            transport(producer=producer).publish("orders", bad)
        self.assertEqual(producer.produced, [])

    def test_publish_through_the_app_rejects_surrogate_data(self):
        producer = FakeProducer()
        app = BabelQueue(transport=transport(producer=producer))
        with self.assertRaises(UnicodeEncodeError):
            app.publish(URN, {"name": b"caf\xe9".decode("utf-8", "surrogateescape")}, queue="orders")
        self.assertEqual(producer.produced, [])

    def test_publish_settle_writes_a_non_utf8_body_back_raw_without_headers(self):
        # Only the settle path may write a consumed non-UTF-8 record back byte-for-byte.
        raw = b'{"job": "x", "name": "caf\xe9"}'
        producer = FakeProducer()
        transport(producer=producer).publish_settle("orders.dlq", raw.decode("utf-8", "surrogateescape"))
        self.assertEqual(len(producer.produced), 1)
        self.assertEqual(producer.produced[0]["value"], raw)
        self.assertEqual(producer.produced[0]["headers"], [])


class KafkaConsumeTest(unittest.TestCase):
    def test_pop_reconciles_attempts_and_returns_handle(self):
        message = FakeMessage(body(0).encode("utf-8"), headers=[("bq-attempts", b"2")])
        consumer = FakeConsumer([message])
        tr = transport(consumer=consumer)

        msg = tr.pop("orders")

        self.assertIsNotNone(msg)
        self.assertIs(msg.handle, message)
        self.assertEqual(EnvelopeCodec.decode(msg.body)["attempts"], 2)

    def test_pop_empty_returns_none(self):
        self.assertIsNone(transport(consumer=FakeConsumer([])).pop("orders"))

    def test_pop_error_returns_none(self):
        message = FakeMessage(body().encode("utf-8"), err="partition eof")
        self.assertIsNone(transport(consumer=FakeConsumer([message])).pop("orders"))

    def test_ack_commits_the_reserved_message(self):
        message = FakeMessage(body().encode("utf-8"))
        consumer = FakeConsumer([message])
        tr = transport(consumer=consumer)

        tr.ack(tr.pop("orders"))

        self.assertEqual(consumer.committed, [message])

    def test_ack_noop_without_handle(self):
        transport().ack(ReceivedMessage(body="", queue="orders", handle=None))  # no error


class KafkaSchemaVersionGateTest(unittest.TestCase):
    """The ``bq-schema-version`` pre-decode gate (broker-bindings.md §6.7 step 2)."""

    PREFIX = "babelqueue:unsupported-schema-version:"

    def _pop(self, raw, headers):
        message = FakeMessage(raw.encode("utf-8"), headers=headers)
        return transport(consumer=FakeConsumer([message])).pop("orders"), message

    def test_missing_or_blank_header_decodes_normally(self):
        # blank = empty or only ASCII whitespace (space, \t, \n, \v, \f, \r), identical in every SDK
        blanks = (b"", b"  ", b"\x0b", b"\x0c", b" \t\n\x0b\x0c\r")
        cases = [None, [], [("other", b"x")], [("bq-schema-version", None)]]
        cases += [[("bq-schema-version", v), ("bq-attempts", b"2")] for v in blanks]
        for headers in cases:
            with self.subTest(headers=headers):
                got, _ = self._pop(body(), headers)
                self.assertEqual(got.route_urn, "")
                self.assertEqual(EnvelopeCodec.decode(got.body)["job"], URN)

    def test_supported_version_is_delivered(self):
        got, message = self._pop(body(), [("bq-schema-version", b"1"), ("bq-attempts", b"2")])
        self.assertEqual(got.route_urn, "")
        self.assertIs(got.handle, message)
        self.assertEqual(EnvelopeCodec.decode(got.body)["attempts"], 2)  # reconciled

    def test_unsupported_version_returns_the_route_without_decoding(self):
        garbage = "{not json"
        values = ("2", "x", "01", " 1", "1.0", "-1", "\u00a0", "\u001c", "\u0085", "\ufeff", "\u3000")
        for value in values:
            with self.subTest(value=value):
                with mock.patch.object(
                    EnvelopeCodec, "decode", side_effect=AssertionError("decode must not run")
                ) as decode:
                    got, message = self._pop(garbage, [("bq-schema-version", value.encode("utf-8"))])
                decode.assert_not_called()
                self.assertEqual(got.route_urn, self.PREFIX + quote(value, safe=""))
                self.assertEqual(got.body, garbage)
                self.assertIs(got.handle, message)

    def test_route_percent_escapes_the_rejected_version(self):
        got, _ = self._pop("{not json", [("bq-schema-version", b"2&x=?bq-job=%")])
        self.assertEqual(got.route_urn, self.PREFIX + "2%26x%3D%3Fbq-job%3D%25")

    def test_gate_does_not_decode_a_valid_body_either(self):
        raw = body()
        with mock.patch.object(
            EnvelopeCodec, "decode", side_effect=AssertionError("decode must not run")
        ):
            got, _ = self._pop(raw, [("bq-schema-version", b"2"), ("bq-attempts", b"5")])
        self.assertEqual(got.body, raw)  # not reconciled, byte-identical
        self.assertEqual(got.route_urn, self.PREFIX + "2")

    def test_first_header_wins_and_key_may_be_bytes(self):
        got, _ = self._pop("{not json", [(b"bq-schema-version", b"2"), ("bq-schema-version", b"1")])
        self.assertEqual(got.route_urn, self.PREFIX + "2")
        got, _ = self._pop(body(), [("bq-schema-version", b"1"), ("bq-schema-version", b"2")])
        self.assertEqual(got.route_urn, "")

    def test_gate_logs_a_warning_naming_the_version_and_queue(self):
        with self.assertLogs("babelqueue.kafka", level="WARNING") as logs:
            self._pop("{not json", [("bq-schema-version", b"2")])
        self.assertIn("'2'", logs.output[0])
        self.assertIn("'orders'", logs.output[0])

    def test_supported_version_does_not_log(self):
        from babelqueue import kafka_transport

        with mock.patch.object(kafka_transport._logger, "warning") as warn:
            self._pop(body(), [("bq-schema-version", b"1")])
            self._pop(body(), None)
        warn.assert_not_called()

    def test_gated_record_is_committed_through_its_handle(self):
        message = FakeMessage(body().encode("utf-8"), headers=[("bq-schema-version", b"2")])
        consumer = FakeConsumer([message])
        tr = transport(consumer=consumer)
        tr.ack(tr.pop("orders"))
        self.assertEqual(consumer.committed, [message])

    def test_app_dead_letters_unsupported_version_without_reaching_a_handler(self):
        # max_attempts > 1: a gated record is dead-lettered directly, never retried
        for value in (b"2", b"x", b"2&x=%"):
            with self.subTest(value=value):
                producer = FakeProducer()
                incoming = body().encode("utf-8")
                consumer = FakeConsumer(
                    [FakeMessage(incoming, headers=[("bq-schema-version", value)])]
                )
                app = BabelQueue(
                    transport=transport(producer, consumer), max_attempts=5, dead_letter=True
                )
                seen: list = []

                @app.handler(URN)
                def _on(data, meta):
                    seen.append(data)

                app.consume(queue="orders", max_messages=1)

                self.assertEqual(seen, [])
                self.assertEqual(len(consumer.committed), 1)
                self.assertEqual(len(producer.produced), 1)
                self.assertEqual(producer.produced[0]["topic"], "orders.dlq")
                # rejected without decoding: the DLQ record is the incoming body, byte-identical
                self.assertEqual(producer.produced[0]["value"], incoming)
                self.assertNotIn(b"dead_letter", producer.produced[0]["value"])

    def _failing_dlq_producer(self, failures):
        class DlqFailingProducer(FakeProducer):
            remaining = failures

            def produce(self, topic, value=None, headers=None, timestamp=None, **kw) -> None:
                if topic.endswith(".dlq") and self.remaining > 0:
                    self.remaining -= 1
                    raise RuntimeError("dlq produce refused")
                super().produce(topic, value=value, headers=headers, timestamp=timestamp, **kw)

        return DlqFailingProducer()

    def test_failing_dead_letter_write_never_retries_or_reaches_a_handler(self):
        producer = self._failing_dlq_producer(failures=10**6)  # the DLQ stays down
        consumer = OffsetConsumer([])
        consumer.log = [None] * 7 + [
            OffsetMessage(body().encode("utf-8"), [("bq-schema-version", b"2")], offset=7)
        ]
        consumer.position = consumer.committed_offset = 7
        app = BabelQueue(transport=transport(producer, consumer), max_attempts=5, dead_letter=True)
        app._rewind_pause = 0.0  # noqa: SLF001
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(data)

        with self.assertLogs("babelqueue.app", level="ERROR"):
            app.consume(queue="orders", max_messages=3)

        self.assertEqual(seen, [])
        self.assertEqual(producer.produced, [])  # no retry copy on "orders", nothing on the DLQ
        self.assertEqual(consumer.commits, [])  # never acknowledged
        self.assertEqual(consumer.seeks, [("orders", 0, 7)] * 3)  # rewound each time

    def test_failed_gated_record_is_not_lost_when_a_later_record_is_committed(self):
        # Cumulative offsets: committing record 8 would silently skip an unacked record 7.
        producer = self._failing_dlq_producer(failures=2)
        incoming = body().encode("utf-8")
        gated = OffsetMessage(incoming, [("bq-schema-version", b"2")], offset=7)
        later = OffsetMessage(body().encode("utf-8"), [("bq-schema-version", b"1")], offset=8)
        consumer = OffsetConsumer([])
        consumer.log = [None] * 7 + [gated, later]
        consumer.position = consumer.committed_offset = 7
        app = BabelQueue(transport=transport(producer, consumer), max_attempts=5, dead_letter=True)
        app._rewind_pause = 0.0  # noqa: SLF001
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(data)

        with self.assertLogs("babelqueue.app", level="ERROR"):
            app.consume(queue="orders", max_messages=4)  # gated x3 (2 failed writes) + later

        # The gated record reached the DLQ before the later record was committed past it.
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])
        self.assertEqual(producer.produced[0]["value"], incoming)  # raw, byte-identical
        self.assertNotIn(b"dead_letter", producer.produced[0]["value"])
        self.assertEqual(consumer.commits, [7, 8])
        self.assertEqual(consumer.committed_offset, 9)
        self.assertEqual(len(seen), 1)  # only the supported record reached the handler

    def test_failed_seek_logs_the_record_position_and_reraises(self):
        class BrokenSeek(OffsetConsumer):
            def seek(self, partition) -> None:
                raise RuntimeError("seek refused")

        consumer = BrokenSeek([])
        record = OffsetMessage(b"{}", [], offset=42, topic="orders", partition=3)
        with self.assertLogs("babelqueue.kafka", level="ERROR") as logs:
            with self.assertRaises(RuntimeError):
                transport(consumer=consumer).rewind(
                    ReceivedMessage(body="", queue="orders", handle=record)
                )
        self.assertIn("orders[3]@42", logs.output[0])

    def test_rewind_without_a_handle_is_a_no_op(self):
        consumer = OffsetConsumer([])
        transport(consumer=consumer).rewind(ReceivedMessage(body="", queue="orders", handle=None))
        self.assertEqual(consumer.seeks, [])

    def test_long_rejected_version_is_truncated_in_log_and_route(self):
        got, _ = self._pop("{not json", [("bq-schema-version", b"9" * 100)])
        self.assertEqual(got.route_urn, self.PREFIX + "9" * 64 + "...")


class KafkaRestartRedeliveryTest(unittest.TestCase):
    """A record whose settlement raised (a failed retry / DLQ / release ``publish``) must be
    redelivered by a restarted consume loop — never skipped by committing the record after it."""

    @staticmethod
    def _down_producer(failures=1):
        """A producer whose next ``failures`` writes (to any topic) are refused."""

        class DownProducer(FakeProducer):
            remaining = failures

            def produce(self, topic, value=None, headers=None, timestamp=None, **kw) -> None:
                if self.remaining > 0:
                    self.remaining -= 1
                    raise RuntimeError("broker refused the write")
                super().produce(topic, value=value, headers=headers, timestamp=timestamp, **kw)

        return DownProducer()

    @staticmethod
    def _log(*records):
        consumer = OffsetConsumer(records)
        return consumer

    def _app(self, producer, consumer, max_attempts=3, **kw):
        app = BabelQueue(transport=transport(producer, consumer), max_attempts=max_attempts, **kw)
        app._rewind_pause = 0.0  # noqa: SLF001
        return app

    def test_failed_retry_publish_is_redelivered_not_skipped_by_the_next_commit(self):
        first = OffsetMessage(body().encode("utf-8"), [], offset=0)
        second = OffsetMessage(body().encode("utf-8"), [], offset=1)
        consumer = self._log(first, second)
        producer = self._down_producer(failures=1)
        app = self._app(producer, consumer, dead_letter=True)
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(meta.get("id"))
            if len(seen) == 1:
                raise RuntimeError("handler failure")

        # The retry copy cannot be published: the failure is logged, the record is left
        # uncommitted and rewound, and the loop survives (Go ``leaveRepublishUnsettled`` parity).
        with self.assertLogs("babelqueue", level="ERROR") as logs:
            app.consume(queue="orders", max_messages=1)
        self.assertIn("NOT acknowledged", logs.output[0])
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.committed_offset, 0)

        # The same loop keeps consuming: record 0 comes back before record 1.
        app.consume(queue="orders", max_messages=2)
        self.assertEqual(consumer.commits, [0, 1])
        self.assertEqual(len(seen), 3)  # record 0 handled twice, record 1 once
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

    def test_undecodable_record_does_not_wedge_the_partition(self):
        bad = OffsetMessage(b"\xff\xfe bad", [], offset=0)
        good = OffsetMessage(body().encode("utf-8"), [], offset=1)
        consumer = self._log(bad, good)
        kafka = transport(FakeProducer(), consumer)

        # A value that is not UTF-8 no longer raises out of ``pop``: it is handed over under the
        # reserved route so the runtime can dead-letter the raw bytes (see the delivery tests).
        first = kafka.pop("orders")
        self.assertIsNotNone(first)
        self.assertEqual(first.route_urn, NON_UTF8_ROUTE)
        kafka.ack(first)
        message = kafka.pop("orders")

        self.assertIsNotNone(message)
        self.assertEqual(message.handle.offset(), 1)
        self.assertEqual(consumer.seeks, [])

    def test_failed_dead_letter_write_is_redelivered_after_restart(self):
        first = OffsetMessage(b"not json at all", [], offset=0)
        second = OffsetMessage(body().encode("utf-8"), [], offset=1)
        consumer = self._log(first, second)
        producer = self._down_producer(failures=1)
        app = self._app(producer, consumer, max_attempts=1, dead_letter=True)
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(data)

        # The poison dead-letter write is refused: nothing is committed, the record comes back.
        with self.assertLogs("babelqueue.app", level="ERROR"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(consumer.commits, [])

        app.consume(queue="orders", max_messages=2)  # the DLQ is back
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])
        dead = poison_dlq(self, producer.produced[0]["value"])
        self.assertEqual(dead["raw"], "not json at all")
        self.assertEqual(consumer.commits, [0, 1])
        self.assertEqual(len(seen), 1)

    def test_failed_unknown_urn_dead_letter_is_redelivered_after_restart(self):
        first = OffsetMessage(body().encode("utf-8"), [], offset=0)
        consumer = self._log(first)
        # The strategy's dead-letter write fails, then the generic fallback's write fails too.
        producer = self._down_producer(failures=2)
        app = self._app(  # no handler: unknown URN, dead-lettered by strategy
            producer, consumer, max_attempts=1, dead_letter=True, on_unknown_urn="dead_letter"
        )

        with self.assertRaises(RuntimeError):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(consumer.commits, [])

        app.consume(queue="orders", max_messages=1)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])
        self.assertEqual(consumer.commits, [0])

    def test_acked_record_is_not_rewound_by_the_next_pop(self):
        consumer = self._log(
            OffsetMessage(body().encode("utf-8"), [], offset=0),
            OffsetMessage(body().encode("utf-8"), [], offset=1),
        )
        kafka = transport(consumer=consumer)
        got = kafka.pop("orders")
        kafka.ack(got)
        self.assertEqual(kafka.pop("orders").handle.offset(), 1)
        self.assertEqual(consumer.seeks, [])

    def test_rewound_record_is_not_rewound_a_second_time(self):
        consumer = self._log(OffsetMessage(body().encode("utf-8"), [], offset=0))
        kafka = transport(consumer=consumer)
        kafka.rewind(kafka.pop("orders"))
        kafka.pop("orders")
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

    def test_abandoned_record_is_rewound_on_the_next_pop(self):
        consumer = self._log(
            OffsetMessage(body().encode("utf-8"), [], offset=0),
            OffsetMessage(body().encode("utf-8"), [], offset=1),
        )
        kafka = transport(consumer=consumer)
        kafka.pop("orders")  # neither acked nor rewound: the settlement raised
        again = kafka.pop("orders")
        self.assertEqual(again.handle.offset(), 0)
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

    def test_failing_seek_does_not_wedge_the_next_pop(self):
        class BrokenSeek(OffsetConsumer):
            def seek(self, partition) -> None:
                raise RuntimeError("partition no longer assigned")

        consumer = BrokenSeek([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        kafka = transport(consumer=consumer)
        kafka.pop("orders")
        with self.assertLogs("babelqueue.kafka", level="ERROR") as logs:
            self.assertIsNone(kafka.pop("orders"))
        self.assertIn("orders[0]@0", logs.output[0])


class FakeKafkaError(Exception):
    """Stands in for ``confluent_kafka.KafkaError`` in a failed delivery report."""


class ReportingProducer(FakeProducer):
    """A producer that reports delivery like librdkafka: ``on_delivery`` is served by ``flush``.

    ``outcomes`` is consumed one entry per ``produce``: ``"ok"`` (delivered), ``"error"`` (the
    delivery report carries an error) or ``"timeout"`` (``flush`` returns with a message still
    queued and no report). ``stray`` is a count of unrelated messages that stay queued on the
    producer, so ``flush`` returns it even when every report arrived."""

    def __init__(self, outcomes=(), stray=0) -> None:
        super().__init__()
        self.stray = stray
        self.outcomes = list(outcomes)
        self.confirmed = []  # produce calls that carried a delivery callback
        self._queued = []

    def produce(self, topic, value=None, headers=None, timestamp=None, on_delivery=None, **kw) -> None:
        super().produce(topic, value=value, headers=headers, timestamp=timestamp, **kw)
        outcome = self.outcomes.pop(0) if self.outcomes else "ok"
        if on_delivery is not None:
            self.confirmed.append(topic)
            self._queued.append((on_delivery, outcome))

    def flush(self, *a):
        remaining = self.stray
        for callback, outcome in self._queued:
            if outcome == "ok":
                callback(None, None)
            elif outcome == "error":
                callback(FakeKafkaError("msg timed out"), None)
            else:
                remaining += 1
        self._queued = []
        return remaining


class KafkaDeliveryConfirmationTest(unittest.TestCase):
    """Retry / dead-letter writes must be confirmed by the broker before the offset is committed,
    and a value that is not UTF-8 is dead-lettered raw instead of being skipped."""

    BAD = b"\xff\xfe not utf-8 \x80"

    def _app(self, producer, consumer, max_attempts=3, **kw):
        app = BabelQueue(transport=transport(producer, consumer), max_attempts=max_attempts, **kw)
        app._rewind_pause = 0.0  # noqa: SLF001
        return app

    @staticmethod
    def _failing_handler(app):
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(meta.get("id"))
            raise RuntimeError("handler failure")

        return seen

    def test_plain_publish_is_fire_and_forget_even_while_a_record_is_in_flight(self):
        # A handler's own publish (or any caller's) must keep the pre-existing semantics: no
        # delivery wait and no KafkaDeliveryError, whether or not a record is being processed.
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer(["error", "ok"])
        app = self._app(producer, consumer)
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            app.publish("urn:babel:other", {"x": 1}, queue="other")  # delivery "fails", ignored
            seen.append(meta.get("id"))

        app.consume(queue="orders", max_messages=1)

        self.assertEqual(len(seen), 1)  # the handler was not failed by the publish
        self.assertEqual(producer.confirmed, [])
        self.assertEqual(consumer.commits, [0])

    def test_plain_publish_after_a_failed_settle_is_still_fire_and_forget(self):
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer(["error", "error"])
        app = self._app(producer, consumer)
        self._failing_handler(app)
        with self.assertLogs("babelqueue", level="ERROR"):
            app.consume(queue="orders", max_messages=1)  # leaves the record in flight

        app.publish("urn:babel:other", {"x": 1}, queue="other")  # must not raise

        self.assertEqual(producer.confirmed, ["orders.retry.1"])

    def test_unrelated_queued_messages_do_not_fail_a_confirmed_settle_write(self):
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer(["ok"], stray=3)  # flush() reports 3 other messages queued
        app = self._app(producer, consumer)
        self._failing_handler(app)

        app.consume(queue="orders", max_messages=1)

        self.assertEqual(consumer.commits, [0])  # this write's own report arrived: delivered
        self.assertEqual(len(producer.produced), 1)  # and it was not republished twice

    def test_confirmed_retry_republish_is_committed(self):
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer(["ok"])
        app = self._app(producer, consumer)
        self._failing_handler(app)

        app.consume(queue="orders", max_messages=1)

        self.assertEqual(producer.confirmed, ["orders.retry.1"])
        self.assertEqual(consumer.commits, [0])

    def test_retry_delivery_error_does_not_commit_and_is_redelivered(self):
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer(["error"])
        app = self._app(producer, consumer)
        seen = self._failing_handler(app)

        with self.assertLogs("babelqueue", level="ERROR"):
            app.consume(queue="orders", max_messages=1)  # logged, rewound, the loop survives
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.committed_offset, 0)
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

        app.consume(queue="orders", max_messages=1)  # the broker is back
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])
        self.assertEqual(consumer.commits, [0])
        self.assertEqual(len(seen), 2)

    def test_retry_delivery_timeout_does_not_commit(self):
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer(["timeout"])
        app = self._app(producer, consumer)
        self._failing_handler(app)

        with self.assertLogs("babelqueue", level="ERROR"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

    def test_envelope_dead_letter_delivery_error_does_not_commit(self):
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer(["error"])
        app = self._app(producer, consumer, max_attempts=1, dead_letter=True)
        self._failing_handler(app)

        with self.assertRaises(KafkaDeliveryError):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])
        self.assertEqual(consumer.commits, [])

    def test_gated_dead_letter_delivery_error_does_not_commit(self):
        record = OffsetMessage(body().encode("utf-8"), [("bq-schema-version", b"2")], offset=0)
        consumer = OffsetConsumer([record])
        producer = ReportingProducer(["error"])
        app = self._app(producer, consumer, dead_letter=True)

        with self.assertLogs("babelqueue.app", level="ERROR"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(producer.confirmed, ["orders.dlq"])
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

    def test_non_utf8_record_is_dead_lettered_wrapped_and_committed(self):
        consumer = OffsetConsumer(
            [
                OffsetMessage(self.BAD, [], offset=0),
                OffsetMessage(body().encode("utf-8"), [], offset=1),
            ]
        )
        producer = ReportingProducer()
        app = self._app(producer, consumer, dead_letter=True)
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(data)

        with self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="orders", max_messages=2)

        self.assertEqual(producer.produced[0]["topic"], "orders.dlq")
        dead = poison_dlq(self, producer.produced[0]["value"])
        # ADR-0035: lossless, never U+FFFD
        self.assertEqual(base64.b64decode(dead["raw"]), self.BAD)
        self.assertEqual(dead["raw_encoding"], "base64")
        self.assertEqual(producer.confirmed[0], "orders.dlq")
        self.assertEqual(consumer.commits, [0, 1])
        self.assertEqual(len(seen), 1)  # the poison record never reached a handler

    def test_non_utf8_record_with_valid_json_is_dead_lettered_wrapped_keeping_its_keys(self):
        # Valid JSON, but written Latin-1: the trace_id carries a byte that is not UTF-8. The wrapped
        # body (and the headers projected from it) must still be encodable, or the DLQ write would
        # fail on every redelivery and lock the partition.
        envelope = EnvelopeCodec.decode(body())
        envelope["trace_id"] = "tr\u00e9-1"
        latin1 = json.dumps(envelope, ensure_ascii=False).encode("latin-1")
        self.assertIn(b"\xe9", latin1)
        consumer = OffsetConsumer(
            [
                OffsetMessage(latin1, [], offset=0),
                OffsetMessage(body().encode("utf-8"), [], offset=1),
            ]
        )
        producer = ReportingProducer()
        app = self._app(producer, consumer, dead_letter=True)

        @app.handler(URN)
        def _on(data, meta):
            return None

        with self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="orders", max_messages=2)

        self.assertEqual(producer.produced[0]["topic"], "orders.dlq")
        dead = poison_dlq(self, producer.produced[0]["value"])
        # ADR-0035: invalid UTF-8 is never spliced; the exact bytes are kept under raw
        self.assertEqual(base64.b64decode(dead["raw"]), latin1)
        self.assertEqual(dead["raw_encoding"], "base64")
        self.assertNotIn("job", dead)
        self.assertEqual(consumer.commits, [0, 1])

    def test_non_utf8_dead_letter_delivery_error_does_not_commit(self):
        consumer = OffsetConsumer([OffsetMessage(self.BAD, [], offset=0)])
        producer = ReportingProducer(["error", "ok"])
        app = self._app(producer, consumer, dead_letter=True)

        with self.assertLogs("babelqueue.app", level="ERROR"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

        app.consume(queue="orders", max_messages=1)  # redelivered, the DLQ accepts it now
        self.assertEqual(consumer.commits, [0])
        values = [m["value"] for m in producer.produced]
        self.assertEqual(len(values), 2)
        first, second = (poison_dlq(self, v) for v in values)
        for parsed in (first, second):
            parsed["dead_letter"].pop("failed_at")  # a timestamp, set at each write
        self.assertEqual(first, second)  # the redelivered record is wrapped identically

    def test_non_utf8_record_without_a_dlq_takes_the_bounded_fail_path(self):
        # Go ``routePoison``: with the DLQ off the poison record is NOT written to a DLQ; it is
        # retried through the tiers (a bare ``{"attempts": 1}`` body) and the original is committed.
        consumer = OffsetConsumer([OffsetMessage(self.BAD, [], offset=0)])
        producer = ReportingProducer()
        app = self._app(producer, consumer, dead_letter=False)

        with self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.retry.1"])
        self.assertEqual(json.loads(producer.produced[0]["value"]), {"attempts": 1})
        self.assertEqual(consumer.commits, [0])

    def test_non_numeric_attempts_is_dead_lettered_wrapped_without_running_the_handler(self):
        bad = '{"job":"%s","attempts":"three","data":{"order_id":1}}' % URN
        consumer = OffsetConsumer(
            [
                OffsetMessage(bad.encode("utf-8"), [], offset=0),
                OffsetMessage(body().encode("utf-8").replace(URN.encode(), b"urn:babel:ok"), [], offset=1),
            ]
        )
        producer = ReportingProducer()
        app = self._app(producer, consumer, dead_letter=True)
        failing = self._failing_handler(app)
        ok: list = []

        @app.handler("urn:babel:ok")
        def _ok(data, meta):
            ok.append(data)

        with self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="orders", max_messages=1)
            app.consume(queue="orders", max_messages=1)  # a second consume, not a restart loop

        self.assertEqual(failing, [])  # the handler never saw the malformed record
        self.assertEqual(producer.produced[0]["topic"], "orders.dlq")
        dead = poison_dlq(self, producer.produced[0]["value"])
        self.assertEqual(dead["job"], URN)  # the object keeps its keys, attempts included
        self.assertEqual(dead["attempts"], "three")
        self.assertEqual(producer.confirmed[0], "orders.dlq")
        self.assertEqual(consumer.commits, [0, 1])  # dead-lettered, committed, then moved on
        self.assertEqual(consumer.seeks, [])
        self.assertEqual(len(ok), 1)

    # Every top-level ``attempts`` the Go reference's typed decode rejects (an int64 member): any
    # string (numeric or not), a bool, an array / object, a fraction or exponent, a non-JSON constant.
    UNREADABLE_ATTEMPTS = (
        '""', "[]", "{}", "true", "false", '"three"', '"3.5"', '"3"', '" 2 "', "3.0", "1.5", "NaN",
        "Infinity", "1e999", "1e2",
    )
    # Values the typed decode accepts: they must keep the normal route (``null`` decodes as 0).
    READABLE_ATTEMPTS = ("null", "3", "0", "-0")

    def test_every_unreadable_attempts_is_dead_lettered_wrapped_without_running_the_handler(self):
        for raw in self.UNREADABLE_ATTEMPTS:
            with self.subTest(attempts=raw):
                bad = ('{"job":"%s","attempts":%s,"data":{"order_id":1}}' % (URN, raw)).encode("utf-8")
                good = body().encode("utf-8").replace(URN.encode(), b"urn:babel:ok")
                consumer = OffsetConsumer(
                    [OffsetMessage(bad, [], offset=0), OffsetMessage(good, [], offset=1)]
                )
                producer = ReportingProducer()
                app = self._app(producer, consumer, dead_letter=True)
                failing = self._failing_handler(app)
                ok: list = []

                @app.handler("urn:babel:ok")
                def _ok(data, meta):
                    ok.append(data)

                with self.assertLogs("babelqueue.kafka", level="WARNING"):
                    app.consume(queue="orders", max_messages=1)
                    app.consume(queue="orders", max_messages=1)

                self.assertEqual(failing, [])  # the handler never saw the record
                self.assertEqual(producer.produced[0]["topic"], "orders.dlq")
                dead = poison_dlq(self, producer.produced[0]["value"])
                # an object keeps its keys; NaN / Infinity are not JSON, so those travel under ``raw``
                self.assertTrue(dead.get("job") == URN or dead.get("raw") == bad.decode("utf-8"))
                self.assertEqual(consumer.commits, [0, 1])
                self.assertEqual(consumer.seeks, [])
                self.assertEqual(len(ok), 1)

    def test_a_readable_or_absent_attempts_keeps_the_normal_route(self):
        absent = '{"job":"%s","data":{"order_id":1}}' % URN
        bodies = [absent] + ['{"job":"%s","attempts":%s}' % (URN, raw) for raw in self.READABLE_ATTEMPTS]
        for text in bodies:
            with self.subTest(body=text):
                consumer = OffsetConsumer([OffsetMessage(text.encode("utf-8"), [], offset=0)])
                message = transport(ReportingProducer(), consumer).pop("orders")
                self.assertIsNotNone(message)
                self.assertNotEqual(message.route_urn, NON_NUMERIC_ATTEMPTS_ROUTE)
                self.assertNotIsInstance(message.route_urn, PoisonRoute)

    def test_a_null_attempts_is_not_poison_and_is_normalised_to_zero_for_the_runtime(self):
        # Go decodes ``"attempts": null`` as 0; the runtime's retry path reads ``int(...)``, so the
        # transport rewrites the null to the counter it stands for rather than hand it a None.
        text = '{"job":"%s","attempts":null,"data":{"order_id":1}}' % URN
        consumer = OffsetConsumer([OffsetMessage(text.encode("utf-8"), [], offset=0)])
        message = transport(ReportingProducer(), consumer).pop("orders")
        self.assertNotIsInstance(message.route_urn, PoisonRoute)
        self.assertEqual(json.loads(message.body)["attempts"], 0)

        consumer = OffsetConsumer(
            [OffsetMessage(text.encode("utf-8"), [("bq-attempts", b"2")], offset=0)]
        )
        message = transport(ReportingProducer(), consumer).pop("orders")
        self.assertEqual(json.loads(message.body)["attempts"], 2)

    def test_non_numeric_attempts_without_a_dlq_takes_the_bounded_fail_path(self):
        bad = '{"job":"%s","attempts":"three"}' % URN
        consumer = OffsetConsumer([OffsetMessage(bad.encode("utf-8"), [], offset=0)])
        producer = ReportingProducer()
        app = self._app(producer, consumer)
        failing = self._failing_handler(app)
        with self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(failing, [])
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.retry.1"])
        self.assertEqual(consumer.commits, [0])

    def test_non_utf8_attempts_header_does_not_raise(self):
        record = FakeMessage(body(2).encode("utf-8"), headers=[("bq-attempts", b"\xff\xfe")])
        message = transport(consumer=FakeConsumer([record])).pop("orders")
        self.assertEqual(EnvelopeCodec.decode(message.body)["attempts"], 2)  # the body's own count


class KafkaKeyPreservationTest(unittest.TestCase):
    """The consumed record's key is carried, byte-for-byte, onto every record the runtime itself
    writes for it (retry republish, envelope DLQ, gate DLQ, raw non-UTF-8 DLQ). Null stays null,
    empty stays empty, and no key is ever made up (§6)."""

    KEYS = (b"order-1042", b"", None)

    def _run(self, record_value, key, headers=(), **app_kw):
        consumer = OffsetConsumer([OffsetMessage(record_value, list(headers), offset=0, key=key)])
        producer = ReportingProducer()
        app = BabelQueue(transport=transport(producer, consumer), **app_kw)
        app._rewind_pause = 0.0  # noqa: SLF001

        @app.handler(URN)
        def _on(data, meta):
            raise RuntimeError("handler failure")

        app.consume(queue="orders", max_messages=1)
        self.assertEqual(consumer.commits, [0])
        self.assertEqual(len(producer.produced), 1)
        return producer.produced[0]

    def test_pop_surfaces_the_record_key(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                got = transport(consumer=FakeConsumer([FakeMessage(body().encode(), key=key)])).pop("orders")
                self.assertEqual(got.key, key)

    def test_pop_tolerates_a_record_without_a_key_accessor(self):
        class NoKey:
            def value(self):
                return body().encode()

            def headers(self):
                return []

            def error(self):
                return None

        self.assertIsNone(transport(consumer=FakeConsumer([NoKey()])).pop("orders").key)

    def test_retry_republish_keeps_the_key(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                record = self._run(body().encode(), key, max_attempts=3)
                self.assertEqual(record["topic"], "orders.retry.1")
                self.assertEqual(record["key"], key)

    def test_envelope_dead_letter_keeps_the_key(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                record = self._run(body().encode(), key, max_attempts=1, dead_letter=True)
                self.assertEqual(record["topic"], "orders.dlq")
                self.assertEqual(record["key"], key)

    def test_gated_dead_letter_keeps_the_key(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                record = self._run(
                    body().encode(), key, headers=[("bq-schema-version", b"2")], dead_letter=True
                )
                self.assertEqual(record["topic"], "orders.dlq")
                self.assertEqual(record["key"], key)

    def test_poison_dead_letter_keeps_the_key(self):
        bad = b"\xff\xfe not utf-8 \x80"
        for key in self.KEYS:
            with self.subTest(key=key):
                with self.assertLogs("babelqueue.kafka", level="WARNING"):
                    record = self._run(bad, key, dead_letter=True)
                self.assertEqual(record["topic"], "orders.dlq")
                poison_dlq(self, record["value"])
                self.assertEqual(record["key"], key)

    def test_a_null_key_is_not_passed_to_produce(self):
        class StrictProducer(FakeProducer):
            def produce(self, topic, value=None, headers=None, timestamp=None, on_delivery=None, **kw):
                assert "key" not in kw, "a null key must not be synthesised"
                super().produce(topic, value=value, headers=headers, timestamp=timestamp, on_delivery=on_delivery)

        transport(producer=StrictProducer()).publish_settle("orders", body(), key=None)

    def test_plain_publish_does_not_set_a_key(self):
        producer = FakeProducer()
        transport(producer=producer).publish("orders", body())
        self.assertIsNone(producer.produced[0]["key"])

    def test_redrive_restore_keeps_the_key(self):
        from babelqueue import redrive

        consumer = FakeConsumer([FakeMessage(b"not json at all", key=b"k-7")])
        producer = FakeProducer()
        result = redrive.redrive(transport(producer, consumer), "orders.dlq", timeout=0)
        self.assertEqual(result.skipped, 1)
        self.assertEqual(producer.produced[0]["topic"], "orders.dlq")
        self.assertEqual(producer.produced[0]["key"], b"k-7")


class KafkaRedriveKeyTest(unittest.TestCase):
    """DLQ redrive carries the DLQ record key onto the redriven record (contract §6.5 "Record key
    on republish"): null stays null, empty stays empty, never synthesised."""

    KEYS = (b"order-1042", b"", None)

    def _redrive(self, key, **kw):
        from babelqueue import redrive

        dead = dead_letter.annotate(EnvelopeCodec.decode(body()), "failed", "orders", 3, error="boom")
        consumer = FakeConsumer([FakeMessage(EnvelopeCodec.encode(dead).encode(), key=key)])
        producer = FakeProducer()
        result = redrive.redrive(transport(producer, consumer), "orders.dlq", timeout=0, **kw)
        return result, producer

    def test_redrive_write_keeps_the_key(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                result, producer = self._redrive(key)
                self.assertEqual(result.redriven, 1)
                self.assertEqual(len(producer.produced), 1)
                self.assertEqual(producer.produced[0]["topic"], "orders")
                self.assertEqual(producer.produced[0]["key"], key)

    def test_dry_run_restore_keeps_the_key(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                result, producer = self._redrive(key, dry_run=True)
                self.assertEqual(result.skipped, 1)
                self.assertEqual(producer.produced[0]["topic"], "orders.dlq")
                self.assertEqual(producer.produced[0]["key"], key)

    def test_a_null_key_is_not_synthesised_on_the_redrive_write(self):
        class StrictProducer(FakeProducer):
            def produce(self, topic, value=None, headers=None, timestamp=None, on_delivery=None, **kw):
                assert "key" not in kw, "a null key must not be synthesised"
                super().produce(topic, value=value, headers=headers, timestamp=timestamp, on_delivery=on_delivery)

        from babelqueue import redrive

        dead = dead_letter.annotate(EnvelopeCodec.decode(body()), "failed", "orders", 3, error="boom")
        consumer = FakeConsumer([FakeMessage(EnvelopeCodec.encode(dead).encode(), key=None)])
        result = redrive.redrive(transport(StrictProducer(), consumer), "orders.dlq", timeout=0)
        self.assertEqual(result.redriven, 1)


class _BoundedConsumer(OffsetConsumer):
    """An :class:`OffsetConsumer` that fails the test instead of looping forever: a drain that keeps
    re-polling the same record trips the bound."""

    def __init__(self, records, bound=40) -> None:
        super().__init__(records)
        self.polls = 0
        self.bound = bound

    def poll(self, timeout=None):
        self.polls += 1
        if self.polls > self.bound:
            raise AssertionError("redrive did not terminate: the drain keeps re-polling")
        return super().poll(timeout)


class KafkaRedriveDrainTest(unittest.TestCase):
    """``redrive`` drains the DLQ before it processes it, so a Kafka consumer holds several
    un-acked records at once. Each must be redriven exactly once, and the cumulative commits must
    never pass an unsettled record."""

    @staticmethod
    def _dead_record(offset, partition=0, key=None):
        dead = dead_letter.annotate(EnvelopeCodec.decode(body()), "failed", "orders", 3, error="boom")
        return OffsetMessage(
            EnvelopeCodec.encode(dead).encode("utf-8"), [], offset=offset, topic="orders.dlq",
            partition=partition, key=key,
        )

    def _setup(self, count, producer=None):
        consumer = _BoundedConsumer([self._dead_record(i) for i in range(count)])
        producer = producer if producer is not None else FakeProducer()
        return transport(producer, consumer), producer, consumer

    def test_max_zero_redrives_every_record_exactly_once_and_terminates(self):
        from babelqueue import redrive

        kafka, producer, consumer = self._setup(3)
        result = redrive.redrive(kafka, "orders.dlq", timeout=0)
        self.assertEqual(result.redriven, 3)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders"] * 3)
        self.assertEqual(consumer.commits, [0, 1, 2])
        self.assertEqual(consumer.committed_offset, 3)
        self.assertEqual(consumer.seeks, [])

    def test_max_two_redrives_two_then_the_rest_on_the_next_run(self):
        from babelqueue import redrive

        kafka, producer, consumer = self._setup(3)
        first = redrive.redrive(kafka, "orders.dlq", max=2, timeout=0)
        self.assertEqual(first.redriven, 2)
        self.assertEqual(consumer.commits, [0, 1])
        second = redrive.redrive(kafka, "orders.dlq", max=2, timeout=0)
        self.assertEqual(second.redriven, 1)
        self.assertEqual(consumer.commits, [0, 1, 2])
        self.assertEqual(len(producer.produced), 3)
        self.assertEqual(consumer.seeks, [])

    def test_dry_run_restores_are_not_read_again(self):
        from babelqueue import redrive

        kafka, producer, consumer = self._setup(3)
        result = redrive.redrive(kafka, "orders.dlq", dry_run=True, timeout=0)
        self.assertEqual(result.skipped, 3)
        self.assertEqual(result.redriven, 0)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"] * 3)
        self.assertEqual(consumer.commits, [0, 1, 2])

    def test_a_failed_redrive_write_restores_the_record_and_loses_nothing(self):
        from babelqueue import redrive

        class FailsOnce(FakeProducer):
            failed = False

            def produce(self, topic, value=None, headers=None, timestamp=None, on_delivery=None, **kw):
                if topic == "orders" and not self.failed:
                    self.failed = True
                    raise RuntimeError("broker refused the write")
                super().produce(topic, value=value, headers=headers, timestamp=timestamp,
                                on_delivery=on_delivery, **kw)

        kafka, producer, consumer = self._setup(3, FailsOnce())
        with self.assertRaises(RuntimeError):
            redrive.redrive(kafka, "orders.dlq", timeout=0)
        # Record 0 was put back on the DLQ and settled; records 1 and 2 were never settled, so the
        # commit must stop at record 0.
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])
        self.assertEqual(consumer.commits, [0])
        self.assertEqual(consumer.committed_offset, 1)

        # The next run rewinds the two unsettled records and redrives them.
        result = redrive.redrive(kafka, "orders.dlq", timeout=0)
        self.assertEqual(result.redriven, 2)
        self.assertEqual(consumer.seeks, [("orders.dlq", 0, 1)])
        self.assertEqual(consumer.commits, [0, 1, 2])

    def test_a_failed_restore_keeps_the_record_unsettled(self):
        from babelqueue import redrive

        class RefusesDlq(FakeProducer):
            def produce(self, topic, value=None, headers=None, timestamp=None, on_delivery=None, **kw):
                if topic == "orders.dlq":
                    raise RuntimeError("broker refused the restore")
                super().produce(topic, value=value, headers=headers, timestamp=timestamp,
                                on_delivery=on_delivery, **kw)

        kafka, _producer, consumer = self._setup(2, RefusesDlq())
        with self.assertRaises(RuntimeError):
            redrive.redrive(kafka, "orders.dlq", dry_run=True, timeout=0)
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.committed_offset, 0)

    def test_the_drain_does_not_rewind_the_records_it_holds(self):
        kafka, _producer, consumer = self._setup(3)
        batch = kafka.pop_batch("orders.dlq", 0, 0)
        self.assertEqual([m.handle.offset() for m in batch], [0, 1, 2])
        self.assertEqual(consumer.seeks, [])

    def test_unsettled_batch_records_are_rewound_to_the_lowest_by_the_next_pop(self):
        kafka, _producer, consumer = self._setup(3)
        kafka.pop_batch("orders.dlq", 0, 0)
        again = kafka.pop("orders.dlq", 0)  # the batch was abandoned: nothing acked, nothing rewound
        self.assertEqual(again.handle.offset(), 0)
        self.assertEqual(consumer.seeks, [("orders.dlq", 0, 0)])

    def test_batch_acks_never_commit_past_an_unsettled_record(self):
        kafka, _producer, consumer = self._setup(3)
        first, second, third = kafka.pop_batch("orders.dlq", 0, 0)
        kafka.ack(second)
        kafka.ack(third)
        self.assertEqual(consumer.commits, [])  # record 0 is still unsettled
        kafka.ack(first)
        self.assertEqual(consumer.commits, [2])  # one cumulative commit once the prefix is settled
        self.assertEqual(consumer.committed_offset, 3)

    def test_in_order_batch_acks_commit_each_record(self):
        kafka, _producer, consumer = self._setup(3)
        first, second, third = kafka.pop_batch("orders.dlq", 0, 0)
        kafka.ack(first)
        kafka.ack(second)
        self.assertEqual(consumer.commits, [0, 1])
        kafka.ack(third)
        self.assertEqual(consumer.commits, [0, 1, 2])

    def test_an_unsettled_record_on_one_partition_does_not_block_another(self):
        consumer = _BoundedConsumer(
            [self._dead_record(0, partition=0), self._dead_record(0, partition=1)]
        )
        kafka = transport(FakeProducer(), consumer)
        on_p0, on_p1 = kafka.pop_batch("orders.dlq", 0, 0)
        kafka.ack(on_p1)
        self.assertEqual(len(consumer.commits), 1)
        self.assertEqual(consumer.seeks, [])
        kafka.ack(on_p0)
        self.assertEqual(len(consumer.commits), 2)

    @staticmethod
    def _bad_attempts_record(offset):
        return OffsetMessage(
            b'{"job":"urn:x","attempts":"three"}', [], offset=offset, topic="orders.dlq"
        )

    def test_a_non_numeric_attempts_is_flagged_and_restored_by_a_dry_run(self):
        from babelqueue import redrive

        records = [self._dead_record(0), self._bad_attempts_record(1), self._dead_record(2)]
        consumer = _BoundedConsumer(records)
        producer = FakeProducer()
        kafka = transport(producer, consumer)

        result = redrive.redrive(kafka, "orders.dlq", dry_run=True, timeout=0)
        # Every record, the malformed one included, is restored onto the DLQ and settled.
        self.assertEqual(result.skipped, 3)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"] * 3)
        self.assertEqual(consumer.commits, [0, 1, 2])
        self.assertIn(b"three", producer.produced[1]["value"])

    def test_a_non_numeric_attempts_is_delivered_under_the_poison_route(self):
        consumer = _BoundedConsumer([self._bad_attempts_record(0)])
        message = transport(FakeProducer(), consumer).pop("orders.dlq", 0)
        # The Kafka transport no longer produces the shared non-numeric route: the record is poison.
        self.assertEqual(message.route_urn, POISON_ROUTE)
        self.assertIsInstance(message.route_urn, PoisonRoute)
        self.assertEqual(message.body, '{"job":"urn:x","attempts":"three"}')  # verbatim

    def test_redrive_restores_a_non_numeric_attempts_record_instead_of_replaying_it(self):
        from babelqueue import redrive

        records = [self._bad_attempts_record(0), self._dead_record(1), self._dead_record(2)]
        consumer = _BoundedConsumer(records)
        producer = FakeProducer()
        kafka = transport(producer, consumer)

        first = redrive.redrive(kafka, "orders.dlq", timeout=0)
        # The two valid records go to the work topic; the malformed one goes back to the DLQ.
        self.assertEqual(first.redriven, 2)
        self.assertEqual(first.skipped, 1)
        topics = [m["topic"] for m in producer.produced]
        self.assertEqual(topics.count("orders.dlq"), 1)
        self.assertEqual(len(topics), 3)
        restored = [m for m in producer.produced if m["topic"] == "orders.dlq"][0]
        self.assertIn(b"three", restored["value"])
        self.assertEqual(consumer.commits, [0, 1, 2])
        self.assertEqual(consumer.seeks, [])

    def test_redrive_restores_a_poison_routed_record_whose_job_still_reads_as_an_urn(self):
        from babelqueue import redrive

        # ``meta.id`` is a number: the typed decode rejects it, so the transport flags the record as
        # poison. It still carries a ``job``, so a lenient re-decode would replay it; it must be
        # restored to the DLQ byte for byte instead, like the Go reference.
        poison = OffsetMessage(
            b'{"job":"urn:x","meta":{"id":5},"data":{"order_id":1}}', [], offset=0, topic="orders.dlq"
        )
        consumer = _BoundedConsumer([poison, self._dead_record(1), self._dead_record(2)])
        producer = FakeProducer()
        kafka = transport(producer, consumer)

        result = redrive.redrive(kafka, "orders.dlq", timeout=0)

        self.assertEqual(result.redriven, 2)
        self.assertEqual(result.skipped, 1)
        topics = [m["topic"] for m in producer.produced]
        self.assertEqual(topics.count("orders.dlq"), 1)  # restored, neither replayed nor re-wrapped
        restored = [m for m in producer.produced if m["topic"] == "orders.dlq"][0]
        self.assertEqual(restored["value"], poison.value())
        self.assertEqual(consumer.commits, [0, 1, 2])
        self.assertEqual(consumer.seeks, [])

    def test_redrive_restores_every_unreadable_attempts_record(self):
        from babelqueue import redrive

        for raw in KafkaDeliveryConfirmationTest.UNREADABLE_ATTEMPTS:
            with self.subTest(attempts=raw):
                bad = OffsetMessage(
                    ('{"job":"urn:x","attempts":%s}' % raw).encode("utf-8"),
                    [],
                    offset=0,
                    topic="orders.dlq",
                )
                consumer = _BoundedConsumer([bad, self._dead_record(1), self._dead_record(2)])
                producer = FakeProducer()
                kafka = transport(producer, consumer)

                result = redrive.redrive(kafka, "orders.dlq", timeout=0)

                self.assertEqual(result.redriven, 2)
                self.assertEqual(result.skipped, 1)
                topics = [m["topic"] for m in producer.produced]
                self.assertEqual(topics.count("orders.dlq"), 1)  # restored, not replayed
                restored = [m for m in producer.produced if m["topic"] == "orders.dlq"][0]
                self.assertEqual(restored["value"], bad.value())
                # the headers are the plain projection of the untouched body: nothing was repaired
                self.assertEqual(
                    list(restored["headers"] or []), list(KafkaTransport._projection(bad.value().decode("utf-8")))
                )
                self.assertEqual(consumer.commits, [0, 1, 2])
                self.assertEqual(consumer.seeks, [])

    def _failing_on(self, offsets):
        """A transport whose ``_reconcile`` raises for the records at ``offsets`` (the safety net
        for any other record ``pop`` cannot build)."""
        real = KafkaTransport._reconcile
        seen = {}

        def reconcile(body_, headers):
            seen["n"] = seen.get("n", -1) + 1
            if seen["n"] in offsets:
                raise ValueError("cannot decode")
            return real(body_, headers)

        return mock.patch.object(KafkaTransport, "_reconcile", staticmethod(reconcile))

    def test_a_record_that_cannot_be_decoded_mid_batch_is_poison_and_does_not_wedge_the_drain(self):
        from babelqueue import redrive

        consumer = _BoundedConsumer([self._dead_record(i) for i in range(3)])
        kafka = transport(FakeProducer(), consumer)
        with self._failing_on({1}), self.assertLogs("babelqueue.kafka", level="WARNING"):
            result = redrive.redrive(kafka, "orders.dlq", timeout=0)
        # The undecodable record is delivered under the poison route (restored raw, counted skipped),
        # not raised out of the batch: every record is settled and nothing is rewound.
        self.assertEqual(result.redriven, 2)
        self.assertEqual(result.skipped, 1)
        self.assertEqual(consumer.seeks, [])
        self.assertEqual(consumer.commits, [0, 1, 2])

    def test_an_undecodable_first_record_is_poison_not_an_escape(self):
        from babelqueue import redrive

        consumer = _BoundedConsumer([self._dead_record(i) for i in range(3)])
        kafka = transport(FakeProducer(), consumer)
        with self._failing_on({0}), self.assertLogs("babelqueue.kafka", level="WARNING"):
            result = redrive.redrive(kafka, "orders.dlq", timeout=0)
        self.assertEqual(result.redriven, 2)
        self.assertEqual(result.skipped, 1)
        self.assertEqual(consumer.seeks, [])
        self.assertEqual(consumer.commits, [0, 1, 2])

    def test_batch_stops_at_max(self):
        kafka, _producer, _consumer = self._setup(3)
        self.assertEqual(len(kafka.pop_batch("orders.dlq", 2, 0)), 2)

    def test_rewind_of_a_batch_record_drops_the_later_ones_it_will_redeliver(self):
        kafka, _producer, consumer = self._setup(3)
        first, second, _third = kafka.pop_batch("orders.dlq", 0, 0)
        kafka.rewind(second)
        self.assertEqual(consumer.seeks, [("orders.dlq", 0, 1)])
        kafka.ack(first)  # record 0 is the only one still in flight
        self.assertEqual(consumer.commits, [0])
        self.assertEqual(kafka.pop("orders.dlq", 0).handle.offset(), 1)
        self.assertEqual(consumer.seeks, [("orders.dlq", 0, 1)])  # no second rewind


class KafkaPoisonWrapTest(unittest.TestCase):
    """§6.5 / ADR-0009: an undecodable body is dead-lettered to ``<topic>.dlq`` wrapped like the Go
    reference (``dead_letter.reason == "poison"``), with the record key preserved."""

    KEYS = (b"order-1042", b"", None)

    def _poison(self, value, key=None, headers=(), dead_letter=True, **app_kw):
        consumer = OffsetConsumer([OffsetMessage(value, list(headers), offset=0, key=key)])
        producer = ReportingProducer()
        app = BabelQueue(
            transport=transport(producer, consumer), dead_letter=dead_letter, **app_kw
        )
        app._rewind_pause = 0.0  # noqa: SLF001
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(data)

        with self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(seen, [])  # a poison record never reaches a handler
        self.assertEqual(consumer.commits, [0])
        return producer.produced

    def _versioned(self):
        """Decoder-valid bodies whose ``meta.schema_version`` the runtime gate rejects."""
        base = json.loads(body())
        versionless = {k: v for k, v in base["meta"].items() if k != "schema_version"}
        return {
            "schema-version-2": json.dumps(dict(base, meta=dict(base["meta"], schema_version=2))),
            "schema-version-null": json.dumps(dict(base, meta=dict(base["meta"], schema_version=None))),
            "schema-version-missing": json.dumps(dict(base, meta=versionless)),
            "meta-missing": json.dumps({k: v for k, v in base.items() if k != "meta"}),
        }

    def _consume_versioned(self, text, headers=(), **app_kw):
        consumer = OffsetConsumer([OffsetMessage(text.encode("utf-8"), list(headers), offset=0, key=b"k")])
        producer = ReportingProducer()
        app = BabelQueue(transport=transport(producer, consumer), **app_kw)
        app._rewind_pause = 0.0  # noqa: SLF001
        seen: list = []

        @app.handler(URN)
        def _on(data, meta):
            seen.append(data)

        app.consume(queue="orders", max_messages=1)
        self.assertEqual(seen, [])  # error-handling.md section 7: never handled
        self.assertEqual(consumer.commits, [0])
        return producer.produced

    def test_a_body_with_an_unsupported_schema_version_is_poison_even_with_a_passing_header(self):
        # The transport only gates the ``bq-schema-version`` header; the runtime applies the body's
        # own ``meta.schema_version`` (missing, null or not 1) before any handler, §6.5 poison path.
        for name, text in self._versioned().items():
            for headers in ((), [("bq-schema-version", b"1")]):
                with self.subTest(body=name, headers=bool(headers)):
                    produced = self._consume_versioned(text, headers, dead_letter=True)
                    self.assertEqual([m["topic"] for m in produced], ["orders.dlq"])
                    self.assertEqual(produced[0]["key"], b"k")
                    dead = poison_dlq(self, produced[0]["value"])
                    self.assertEqual(dead["job"], URN)  # the object body is spliced, not re-encoded
                    self.assertIn("schema_version", dead["dead_letter"]["error"])

    def test_an_unsupported_schema_version_follows_the_kafka_poison_settle_rules(self):
        text = self._versioned()["schema-version-2"]
        # DELETE drops it: nothing is written, the offset is committed.
        produced = self._consume_versioned(text, on_unknown_urn=UnknownUrnStrategy.DELETE)
        self.assertEqual(produced, [])
        # DLQ off: the bounded FAIL path, a bare ``{"attempts": 1}`` goes to the first retry tier.
        produced = self._consume_versioned(text, dead_letter=False)
        self.assertEqual([m["topic"] for m in produced], ["orders.retry.1"])
        self.assertEqual(json.loads(produced[0]["value"]), {"attempts": 1})

    def test_invalid_json_is_wrapped_under_raw_with_the_key_preserved(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                produced = self._poison(b"not json at all", key=key)
                self.assertEqual([m["topic"] for m in produced], ["orders.dlq"])
                self.assertEqual(produced[0]["key"], key)
                dead = poison_dlq(self, produced[0]["value"])
                self.assertEqual(dead["raw"], "not json at all")
                self.assertEqual(set(dead), {"raw", "dead_letter"})

    def test_the_wrapped_body_is_compact_json(self):
        produced = self._poison(b"nope")
        text = produced[0]["value"].decode("utf-8")
        self.assertEqual(text, json.dumps(json.loads(text), ensure_ascii=False, separators=(",", ":")))

    def test_a_json_object_is_spliced_byte_for_byte(self):
        value = ('{"job":"%s","attempts":"three","data":{"order_id":1,"n":1e400}}' % URN).encode("utf-8")
        produced = self._poison(value, key=b"k")
        record = produced[0]["value"].decode("utf-8")
        self.assertTrue(record.startswith(value[:-1].decode("utf-8") + ',"dead_letter":{'))
        dead = poison_dlq(self, produced[0]["value"].replace(b"1e400", b"0"))
        self.assertEqual(dead["job"], URN)
        self.assertNotIn("raw", dead)
        self.assertEqual(produced[0]["key"], b"k")

    def test_an_object_that_already_has_a_dead_letter_member_is_wrapped(self):
        text = (
            '{"job":"%s","attempts":"three","data":{"order_id":1},'
            '"dead_letter":{"reason":"failed","original_queue":"elsewhere"}}' % URN
        )
        produced = self._poison(text.encode("utf-8"), key=b"k")
        dead = poison_dlq(self, produced[0]["value"])
        self.assertEqual(dead["raw"], text)
        self.assertNotIn("raw_encoding", dead)
        self.assertEqual(set(dead), {"raw", "dead_letter"})
        self.assertEqual(produced[0]["key"], b"k")

    def test_non_object_roots_and_trailing_tokens_are_wrapped_under_raw(self):
        for text in ("[1,2]", '"x"', "42", '{"job":"%s"} trailing' % URN, "", "   "):
            with self.subTest(body=text):
                produced = self._poison(text.encode("utf-8"))
                dead = poison_dlq(self, produced[0]["value"])
                self.assertEqual(dead["raw"], text)

    def test_wrong_member_types_are_poison(self):
        for text in (
            '{"job":7}',
            '{"job":"%s","data":[1]}' % URN,
            '{"job":"%s","meta":"x"}' % URN,
            '{"job":"%s","meta":{"created_at":"soon"},"attempts":"x"}' % URN,
        ):
            with self.subTest(body=text):
                dead = poison_dlq(self, self._poison(text.encode("utf-8"))[0]["value"])
                self.assertIn("job", dead)

    def test_lone_surrogate_escapes_are_dead_lettered_never_left_to_wedge_the_partition(self):
        # A ``\\ud800`` escape is valid JSON (Go accepts it and substitutes U+FFFD). Whatever the decode
        # does with it, the record must end as a DLQ write, and that body must be writable as UTF-8.
        for text in (
            '{"\\ud800":1}',
            '{"job":"\\ud800"}',
            '{"data":{"\\udc00":"\\ud800"},"job":7}',
            '{"\\ud800":[1,2],"attempts":"x"}',
        ):
            with self.subTest(body=text):
                consumer = OffsetConsumer([OffsetMessage(text.encode("utf-8"), [], offset=0)])
                producer = ReportingProducer()
                app = BabelQueue(
                    transport=transport(producer, consumer),
                    dead_letter=True,
                    on_unknown_urn="dead_letter",
                )
                app._rewind_pause = 0.0  # noqa: SLF001
                app.consume(queue="orders", max_messages=1)
                self.assertEqual(len(producer.produced), 1)
                json.loads(producer.produced[0]["value"].decode("utf-8"))
                self.assertEqual(consumer.committed_offset, 1)

    def test_poison_is_dead_lettered_under_every_strategy_but_delete_when_the_dlq_is_on(self):
        # Poison never decoded into an envelope. With a DLQ configured it is written wrapped (reason
        # ``poison``) and committed; DELETE is the one strategy that drops it (Go ``routePoison``).
        for strategy in ("fail", "dead_letter", "release"):
            for value in (b"not json at all", b"\xff\xfe bad \x80"):
                with self.subTest(strategy=strategy, value=value):
                    produced = self._poison(value, key=b"k", on_unknown_urn=strategy)
                    self.assertEqual([m["topic"] for m in produced], ["orders.dlq"])
                    self.assertEqual(produced[0]["key"], b"k")
                    poison_dlq(self, produced[0]["value"])

    def test_delete_drops_poison_with_or_without_a_dlq(self):
        for dlq_on in (True, False):
            for value in (b"not json at all", b"\xff\xfe bad \x80"):
                with self.subTest(dlq_on=dlq_on, value=value):
                    produced = self._poison(value, dead_letter=dlq_on, on_unknown_urn="delete")
                    self.assertEqual(produced, [])  # committed (the helper asserts it), nothing written

    def test_dead_letter_strategy_writes_nothing_with_dead_letter_off(self):
        # ADR-0044 decision 4: ``dead_letter: off`` means nothing is written, the strategy included
        # (it used to write the record); the record is committed and dropped with a logged warning.
        with self.assertLogs("babelqueue.app", level="WARNING") as logs:
            produced = self._poison(b"nope", dead_letter=False, on_unknown_urn="dead_letter")
        self.assertEqual(produced, [])
        self.assertIn("reason=dead_letter_disabled", logs.output[0])

    def test_poison_without_a_dlq_is_retried_through_the_tiers_not_dead_lettered(self):
        # Go ``routePoison``: DLQ off + FAIL / RELEASE -> the bounded FAIL path, never a DLQ write.
        for strategy in ("fail", "release"):
            with self.subTest(strategy=strategy):
                produced = self._poison(b"nope", dead_letter=False, on_unknown_urn=strategy, max_attempts=3)
                self.assertEqual([m["topic"] for m in produced], ["orders.retry.1"])
                self.assertEqual(json.loads(produced[0]["value"]), {"attempts": 1})
                self.assertEqual(header_map(produced[0]["headers"])["bq-attempts"], "1")

    def test_the_retry_count_comes_from_the_record_and_ends_in_a_drop(self):
        # The poison record carries ``bq-attempts``: the count advances on every redelivery and is
        # bounded by ``max_attempts``; the exhausted record is dropped (committed, nothing written).
        retried = self._poison(
            b'{"attempts":1}', headers=[("bq-attempts", b"1")], dead_letter=False, max_attempts=3
        )
        self.assertEqual(len(retried), 1)
        self.assertTrue(retried[0]["topic"].startswith("orders.retry."))
        self.assertEqual(json.loads(retried[0]["value"]), {"attempts": 2})
        self.assertEqual(header_map(retried[0]["headers"])["bq-attempts"], "2")
        dropped = self._poison(
            b'{"attempts":2}', headers=[("bq-attempts", b"2")], dead_letter=False, max_attempts=3
        )
        self.assertEqual(dropped, [])

    def test_poison_redelivered_through_a_tier_is_still_poison_and_bounded(self):
        # The retry body ({"attempts": N}) names no URN, so it comes back as poison: feed each retry
        # record back in and prove the chain ends after max_attempts without any ``.dlq`` write.
        value, headers, topics = b"nope", [], []
        for _ in range(6):
            produced = self._poison(value, headers=headers, dead_letter=False, max_attempts=3)
            if not produced:
                break
            topics.append(produced[0]["topic"])
            value = produced[0]["value"]
            headers = [("bq-attempts", header_map(produced[0]["headers"])["bq-attempts"].encode())]
        self.assertEqual(topics, ["orders.retry.1", "orders.retry.2"])  # then dropped; never ``.dlq``

    def test_a_failed_poison_dlq_write_is_rewound_and_the_loop_survives(self):
        # The DLQ write fails (e.g. the topic does not exist): the record stays uncommitted, is
        # rewound and the worker keeps going (not retried, not dropped).
        consumer = OffsetConsumer([OffsetMessage(b"nope", [], offset=0)])
        producer = ReportingProducer(["error", "error"])
        app = BabelQueue(transport=transport(producer, consumer), dead_letter=True, max_attempts=3)
        app._rewind_pause = 0.0  # noqa: SLF001
        with self.assertLogs("babelqueue", level="WARNING"):
            app.consume(queue="orders", max_messages=1)  # must not raise
        self.assertEqual(consumer.commits, [])
        self.assertEqual(len(consumer.seeks), 1)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])

    def test_a_tier_less_transport_releasing_an_unknown_urn_rewinds_instead_of_acking(self):
        # ``on_unknown_urn=RELEASE`` re-parks the delivery; with no retry tiers ``redeliver`` raises.
        # The record must be left unsettled (rewound), never acked/committed, and the worker must
        # survive (review MINOR 1).
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = ReportingProducer()
        t = KafkaTransport(producer=producer, consumer_factory=lambda _q: consumer)  # no tiers
        app = BabelQueue(transport=t, dead_letter=False, on_unknown_urn="release", max_attempts=1)
        app._rewind_pause = 0.0  # noqa: SLF001
        with self.assertLogs("babelqueue", level="WARNING"):
            app.consume(queue="orders", max_messages=1)  # must not raise
        self.assertEqual(consumer.commits, [])
        self.assertEqual(len(consumer.seeks), 1)
        self.assertEqual(producer.produced, [])

    def test_a_pathologically_nested_body_is_poison_never_a_wedged_partition(self):
        # Deeper than the interpreter's recursion limit: ``json`` raises RecursionError, which must be
        # poison (Go parses up to 10000 levels; this is a documented, interpreter-bound difference).
        for depth in (990, 1100, 20000):
            with self.subTest(depth=depth):
                body = ('{"job":7,"data":{"x":%s%s}}' % ("[" * depth, "]" * depth)).encode("utf-8")
                produced = self._poison(body)
                self.assertEqual(len(produced), 1)
                dead = json.loads(produced[0]["value"].decode("utf-8"))
                self.assertEqual(dead["dead_letter"]["reason"], "poison")

    def test_a_body_the_core_json_parser_rejects_after_the_scan_is_poison_not_an_empty_envelope(self):
        # The core decoder turns a ValueError from json.loads into an EMPTY envelope. Where the shape scan
        # passes a body that plain json.loads refuses (Python 3.11+: an unknown member holding an integer of
        # more than 4300 digits), the record must be poison, never an empty envelope for the handler.
        from unittest import mock

        real = json.loads
        body = b'{"job":"%s","data":{"k":1}}' % URN.encode("utf-8")

        def refusing(text, *args, **kwargs):
            if "object_pairs_hook" in kwargs:  # the shape scan's own call
                return real(text, *args, **kwargs)
            raise ValueError("Exceeds the limit (4300 digits) for integer string conversion")

        consumer = OffsetConsumer([OffsetMessage(body, [], offset=0)])
        producer = ReportingProducer()
        handled = []
        app = BabelQueue(transport=transport(producer, consumer), dead_letter=True)
        app._rewind_pause = 0.0  # noqa: SLF001
        app.register(URN, handled.append)
        with mock.patch("babelqueue.kafka_transport.json.loads", side_effect=refusing), self.assertLogs(
            "babelqueue.kafka", level="WARNING"
        ):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual(handled, [])
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])
        dead = real(producer.produced[0]["value"].decode("utf-8"))
        self.assertEqual(dead["dead_letter"]["reason"], "poison")
        self.assertEqual(consumer.committed_offset, 1)

    def test_a_decode_that_raises_after_the_scan_is_poison_not_an_escape(self):
        from unittest import mock

        consumer = OffsetConsumer([OffsetMessage(b'{"job":"%s"}' % URN.encode("utf-8"), [], offset=0)])
        producer = ReportingProducer()
        app = BabelQueue(transport=transport(producer, consumer), dead_letter=True)
        app._rewind_pause = 0.0  # noqa: SLF001
        with mock.patch(
            "babelqueue.kafka_transport.EnvelopeCodec.decode_lenient", side_effect=RecursionError("deep")
        ), self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="orders", max_messages=1)
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])

    def test_member_names_are_matched_case_sensitively_like_the_core_decoder(self):
        from babelqueue._envelope_shape import envelope_violation

        # The contract schema spells the keys exactly; a differently-cased or folded name is an unknown
        # member (checked for syntax only), never ``attempts`` / ``trace_id``.
        self.assertIsNone(envelope_violation('{"ATTEMPTS":"x"}'))
        self.assertIsNone(envelope_violation('{"attempt\\u017f":"x"}'))
        self.assertIsNone(envelope_violation('{"JOB":5}'))
        self.assertIsNone(envelope_violation('{"Meta":{"schema_version":"x"}}'))
        self.assertIsNone(envelope_violation('{"meta":{"\\u017fchema_version":"x"}}'))
        self.assertIsNone(envelope_violation('{"trace_\\u0131d":5}'))
        # The exact spelling is still type-checked.
        self.assertIsNotNone(envelope_violation('{"attempts":"x"}'))
        self.assertIsNotNone(envelope_violation('{"meta":{"schema_version":"x"}}'))
        self.assertIsNotNone(envelope_violation('{"trace_id":5}'))

    def test_the_attempts_header_feeds_the_dead_letter_block(self):
        produced = self._poison(b"nope", headers=[("bq-attempts", b"4")])
        poison_dlq(self, produced[0]["value"], attempts=4)

    def test_non_utf8_bytes_are_stored_losslessly_as_base64_under_raw(self):
        produced = self._poison(b"\xff\xfe bad \x80", key=b"k")
        dead = poison_dlq(self, produced[0]["value"])
        self.assertEqual(dead["raw"], base64.b64encode(b"\xff\xfe bad \x80").decode("ascii"))
        self.assertEqual(dead["raw_encoding"], "base64")
        self.assertEqual(produced[0]["key"], b"k")

    def test_valid_utf8_raw_omits_raw_encoding(self):
        dead = poison_dlq(self, self._poison("caf\u00e9 \u20ac".encode("utf-8"))[0]["value"])
        self.assertEqual(dead["raw"], "caf\u00e9 \u20ac")
        self.assertNotIn("raw_encoding", dead)

    def test_poison_without_a_dlq_is_committed_and_writes_no_dlq_record(self):
        produced = self._poison(b"nope", dead_letter=False)
        self.assertNotIn("orders.dlq", [m["topic"] for m in produced])

    def test_a_valid_object_without_a_urn_is_poison_on_kafka(self):
        # ADR-0032 section 6 / conformance ``kafka_poison``: a readable body that names no valid
        # job/urn shares the poison fate (DLQ reason ``poison``, the handler is never called).
        consumer = OffsetConsumer([OffsetMessage(b'{"data":{"x":1}}', [], offset=0)])
        producer = ReportingProducer()
        app = BabelQueue(
            transport=transport(producer, consumer), dead_letter=True, on_unknown_urn="dead_letter"
        )
        app._rewind_pause = 0.0  # noqa: SLF001
        app.consume(queue="orders", max_messages=1)
        dead = json.loads(producer.produced[0]["value"].decode("utf-8"))
        self.assertEqual(dead["dead_letter"]["reason"], "poison")
        self.assertEqual(producer.produced[0]["topic"], "orders.dlq")

    def test_the_version_gate_still_dead_letters_the_record_raw(self):
        raw = b"not even json"
        produced = self._poison(raw, headers=[("bq-schema-version", b"2")], key=b"k")
        self.assertEqual(produced[0]["value"], raw)  # §6.7 step 2: no decode, no wrap
        self.assertEqual(produced[0]["key"], b"k")

    def _redrive_restore(self, dlq, value, key=b"k", headers=()):
        from babelqueue import redrive

        record = OffsetMessage(value, list(headers), offset=0, topic=dlq, key=key)
        consumer = OffsetConsumer([record])
        producer = ReportingProducer()
        result = redrive.redrive(transport(producer, consumer), dlq, timeout=0)
        self.assertEqual(result.redriven, 0)
        return producer.produced

    def test_redrive_restores_a_poison_record_byte_for_byte_whatever_the_dlq_is_named(self):
        # The wrap is applied when the runtime writes the DLQ record, not by name: a DLQ that does not
        # end in ".dlq" (``dead_letter_queue`` / ``dead_letter_suffix``) must still be restored raw.
        cases = (
            b"not-json",
            b"a\xffb",
            b'{"job":7,"x":1}',
            b'{"job":"%s","attempts":"x"}' % URN.encode("utf-8"),
        )
        for dlq in ("orders-dead", "orders.dlq", "orders_failed"):
            for value in cases:
                with self.subTest(dlq=dlq, value=value):
                    produced = self._redrive_restore(dlq, value)
                    self.assertEqual([m["topic"] for m in produced], [dlq])
                    self.assertEqual(produced[0]["value"], value)
                    self.assertEqual(produced[0]["key"], b"k")

    def test_a_poison_record_on_a_topic_ending_in_dlq_is_wrapped_by_the_runtime(self):
        # The opposite direction of the name heuristic: a work topic that happens to end in ".dlq".
        consumer = OffsetConsumer([OffsetMessage(b"nope", [], offset=0, topic="work.dlq", key=b"k")])
        producer = ReportingProducer()
        app = BabelQueue(transport=transport(producer, consumer), dead_letter=True)
        app._rewind_pause = 0.0  # noqa: SLF001
        with self.assertLogs("babelqueue.kafka", level="WARNING"):
            app.consume(queue="work.dlq", max_messages=1)
        self.assertEqual([m["topic"] for m in producer.produced], ["work.dlq.dlq"])
        poison_dlq(self, producer.produced[0]["value"], original_queue="work.dlq")

    def test_a_custom_dead_letter_queue_receives_the_wrapped_body(self):
        produced = self._poison(b"nope", dead_letter_queue="orders-dead")
        self.assertEqual([m["topic"] for m in produced], ["orders-dead"])
        poison_dlq(self, produced[0]["value"])

    def test_the_original_topic_header_names_the_original_queue(self):
        produced = self._poison(b"nope", headers=[("bq-original-topic", b"billing")])
        poison_dlq(self, produced[0]["value"], original_queue="billing")

    def test_a_number_json_cannot_carry_stays_verbatim_or_falls_back_to_raw(self):
        # ``1e400`` parses to infinity, which has no JSON form: the literal is never re-encoded.
        text = '{"job":"%s","data":{"n":1e400}}' % URN
        produced = self._poison(text.encode("utf-8") + b" trailing")
        self.assertNotIn(b"Infinity", produced[0]["value"])
        dead = poison_dlq(self, produced[0]["value"])
        self.assertEqual(dead["raw"], text + " trailing")
        text = '{"job":7,"data":{"n":1e400}}'
        value = self._poison(text.encode("utf-8"))[0]["value"]
        self.assertTrue(value.decode("utf-8").startswith(text[:-1] + ',"dead_letter":{'))  # spliced, 1e400 verbatim


class KafkaSchemeTest(unittest.TestCase):
    def test_make_transport_routes_kafka_scheme_lazily(self):
        # Construction is lazy (no client built), so it succeeds with no confluent-kafka.
        tr = make_transport("kafka://localhost:9092")
        self.assertIsInstance(tr, KafkaTransport)



TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


class KafkaTraceparentTest(unittest.TestCase):
    def test_publish_with_headers_adds_record_headers_beside_the_projection(self):
        raw = body()
        plain, framed = FakeProducer(), FakeProducer()
        transport(producer=plain).publish("orders", raw)
        transport(producer=framed).publish_with_headers(
            "orders",
            raw,
            {
                "traceparent": TRACEPARENT,
                "tracestate": "a=1",
                "bq-replay-bypass": "1",
                "bq-job": "urn:evil",  # a contract key: the projection wins
            },
        )

        rec = framed.produced[0]
        headers = header_map(rec["headers"])
        self.assertEqual(headers["traceparent"], TRACEPARENT)
        self.assertEqual(headers["tracestate"], "a=1")
        self.assertEqual(headers["bq-replay-bypass"], "1")
        self.assertEqual(headers["bq-job"], URN)
        self.assertEqual([k for k, _ in rec["headers"]].count("bq-job"), 1)
        for _key, value in rec["headers"]:
            self.assertIsInstance(value, bytes)
        # value, key and timestamp are exactly what a plain publish writes
        self.assertEqual(rec["value"], plain.produced[0]["value"])
        self.assertEqual(rec["value"], raw.encode("utf-8"))
        self.assertEqual(rec["timestamp"], plain.produced[0]["timestamp"])
        self.assertEqual(rec["headers"][: len(plain.produced[0]["headers"])], plain.produced[0]["headers"])

    def test_publish_with_empty_headers_equals_publish(self):
        raw = body()
        plain, framed = FakeProducer(), FakeProducer()
        transport(producer=plain).publish("orders", raw)
        transport(producer=framed).publish_with_headers("orders", raw, {})
        self.assertEqual(framed.produced, plain.produced)

    def test_pop_surfaces_out_of_band_headers_without_the_bq_projection(self):
        headers = KafkaTransport._projection(body()) + [
            ("traceparent", TRACEPARENT.encode("utf-8")),
            ("bq-replay-bypass", b"1"),
        ]
        message = FakeMessage(body().encode("utf-8"), headers=headers)

        msg = transport(consumer=FakeConsumer([message])).pop("orders")

        self.assertEqual(msg.headers, {"traceparent": TRACEPARENT, "bq-replay-bypass": "1"})

    def test_pop_without_headers_has_none(self):
        msg = transport(consumer=FakeConsumer([FakeMessage(body().encode("utf-8"))])).pop("orders")
        self.assertEqual(msg.headers, {})

    def test_round_trip_reaches_the_handler_through_the_context(self):
        from babelqueue import headers_from_context

        producer = FakeProducer()
        tr = transport(producer=producer)
        app = BabelQueue(transport=tr, queue="orders")
        app.publish_with_headers(URN, {"order_id": 1}, {"traceparent": TRACEPARENT})
        rec = producer.produced[0]
        tr2 = transport(consumer=FakeConsumer([FakeMessage(rec["value"], headers=rec["headers"])]))
        seen = {}
        app2 = BabelQueue(transport=tr2, queue="orders")
        app2.register(URN, lambda data, meta: seen.update(headers=dict(headers_from_context())))
        app2.consume("orders", max_messages=1, timeout=0)
        self.assertEqual(seen["headers"], {"traceparent": TRACEPARENT})



class KafkaRedriveBypassTest(unittest.TestCase):
    """``redrive(bypass=True)`` stamps ``bq-replay-bypass`` and still behaves like the ordinary redrive
    write: the broker must confirm it before the DLQ record is committed, and the DLQ record key is
    carried unchanged. A header-capable Kafka transport must not turn the confirmed settle write into
    a fire-and-forget one (a lost write would drop the message from both topics)."""

    KEYS = (b"order-1042", b"", None)

    def _dead(self, key):
        dead = dead_letter.annotate(EnvelopeCodec.decode(body()), "failed", "orders", 3, error="boom")
        return OffsetMessage(EnvelopeCodec.encode(dead).encode(), [], offset=0, topic="orders.dlq", key=key)

    def _redrive(self, producer, key=b"k"):
        from babelqueue import redrive

        consumer = OffsetConsumer([self._dead(key)])
        try:
            result = redrive.redrive(transport(producer, consumer), "orders.dlq", timeout=0, bypass=True)
        except KafkaDeliveryError as exc:
            return exc, consumer
        return result, consumer

    def test_bypass_write_is_confirmed_stamped_and_keeps_the_key(self):
        for key in self.KEYS:
            with self.subTest(key=key):
                producer = ReportingProducer()
                result, consumer = self._redrive(producer, key)
                self.assertEqual(result.redriven, 1)
                self.assertTrue(result.items[0].bypassed)
                (record,) = producer.produced
                self.assertEqual(producer.confirmed, ["orders"])  # waited for the delivery report
                self.assertEqual(record["topic"], "orders")
                self.assertEqual(record["key"], key)
                self.assertEqual(header_map(record["headers"])["bq-replay-bypass"], "1")
                self.assertEqual(consumer.commits, [0])

    def test_a_null_key_is_not_synthesised_on_the_bypass_write(self):
        producer = ReportingProducer()
        self._redrive(producer, None)
        self.assertIsNone(producer.produced[0]["key"])

    def test_a_failed_bypass_write_restores_the_dlq_record_before_the_commit(self):
        for outcome in ("error", "timeout"):
            with self.subTest(outcome=outcome):
                producer = ReportingProducer([outcome])  # the redriven write fails, the restore is fine
                err, consumer = self._redrive(producer, b"order-1042")
                self.assertIsInstance(err, KafkaDeliveryError)
                self.assertEqual([r["topic"] for r in producer.produced], ["orders", "orders.dlq"])
                restore = producer.produced[1]
                self.assertEqual(restore["key"], b"order-1042")
                self.assertEqual(EnvelopeCodec.decode(restore["value"].decode())["dead_letter"]["reason"], "failed")
                self.assertEqual(consumer.commits, [0])  # committed only after the restore was confirmed

    def test_when_the_restore_also_fails_the_dlq_record_is_not_committed(self):
        producer = ReportingProducer(["error", "error"])
        err, consumer = self._redrive(producer)
        self.assertIsInstance(err, KafkaDeliveryError)
        self.assertEqual(consumer.commits, [])  # still in the DLQ: nothing was lost

    def test_publish_with_headers_stays_a_plain_publish(self):
        # the user-facing header publish is not a settle write: fire-and-forget like ``publish``
        producer = ReportingProducer()
        transport(producer).publish_with_headers("orders", body(), {"traceparent": "00-x"})
        self.assertEqual(producer.confirmed, [])


if __name__ == "__main__":
    unittest.main()


class PoisonTriggerSetTest(unittest.TestCase):
    """The conformance ``kafka_poison`` table (ADR-0034 section 10, ADR-0032 section 6): the core
    decoder tells ``ok`` / ``no_identity`` / ``poison`` apart, and on Kafka the last two share one
    fate -- the raw record goes to ``<topic>.dlq`` as poison without a handler call."""

    @staticmethod
    def _cases():
        import os

        path = os.path.join(os.path.dirname(__file__), "conformance", "manifest.json")
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)["kafka_poison"]["cases"]

    @staticmethod
    def _verdict(text):
        if KafkaTransport._decode_failure(text) is not None:
            return "poison"
        return "ok" if EnvelopeCodec.urn(EnvelopeCodec.decode_lenient(text)) else "no_identity"

    def test_the_decoder_verdict_matches_the_manifest(self):
        cases = self._cases()
        self.assertEqual(len(cases), 92)
        for case in cases:
            with self.subTest(name=case["name"]):
                self.assertEqual(self._verdict(case["body"]), case["expect"])

    def test_the_transport_fate_matches_the_manifest(self):
        for case in self._cases():
            with self.subTest(name=case["name"]):
                consumer = OffsetConsumer([OffsetMessage(case["body"].encode("utf-8"), [], offset=0)])
                message = transport(ReportingProducer(), consumer).pop("orders")
                self.assertIsNotNone(message)
                if case["expect"] == "ok":
                    self.assertNotIsInstance(message.route_urn, PoisonRoute)
                    self.assertNotEqual(message.route_urn, NON_NUMERIC_ATTEMPTS_ROUTE)
                else:  # no_identity and poison share the fate
                    self.assertIsInstance(message.route_urn, PoisonRoute)
                    self.assertEqual(message.route_urn, POISON_ROUTE)
                    self.assertEqual(message.body, case["body"])  # handed over raw

    def test_no_identity_and_poison_are_dead_lettered_with_reason_poison_and_no_handler_call(self):
        for case in self._cases():
            if case["expect"] == "ok":
                continue
            with self.subTest(name=case["name"]):
                consumer = OffsetConsumer([OffsetMessage(case["body"].encode("utf-8"), [], offset=0)])
                producer = ReportingProducer()
                app = BabelQueue(transport=transport(producer, consumer), dead_letter=True)
                app._rewind_pause = 0.0  # noqa: SLF001
                called = []
                app.register("urn:x", lambda env: called.append(env))
                app.consume(queue="orders", max_messages=1)
                self.assertEqual(called, [])
                self.assertEqual(consumer.commits, [0])
                self.assertEqual(len(producer.produced), 1)
                self.assertEqual(producer.produced[0]["topic"], "orders.dlq")

    def test_a_typed_valid_but_non_conformant_envelope_is_routed_not_poisoned(self):
        # Go's consume path never calls ``Accepts``: a missing ``data`` and an unknown
        # ``schema_version`` still decode, so they reach the URN router. (A body without a valid
        # job/urn identity is poison on Kafka, see ``PoisonTriggerSetTest``.)
        for text in (
            '{"job":"urn:x"}',
            '{"job":"urn:x","meta":{"schema_version":2}}',
            '{"job":"urn:x","meta":{"schema_version":0}}',
        ):
            with self.subTest(body=text):
                consumer = OffsetConsumer([OffsetMessage(text.encode("utf-8"), [], offset=0)])
                message = transport(ReportingProducer(), consumer).pop("orders")
                self.assertNotIsInstance(message.route_urn, PoisonRoute)
