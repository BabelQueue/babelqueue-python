"""Kafka retry tiers (§6.4 / §6.5, ADR-0034): tier selection, tier exhaustion, tier-less
transports, config isolation and the ``RetryReinjector`` re-inject consumer. No broker needed:
the clients are injected fakes."""

from __future__ import annotations

import re
import json
import logging
import sys
import types
import unittest
from unittest import mock

from babelqueue import BabelQueue, BabelQueueError, EnvelopeCodec
from babelqueue.transport import ReceivedMessage
from babelqueue.kafka_retry import RetryReinjector, reinject_headers, target_time
from babelqueue.kafka_transport import DEFAULT_RETRY_TIERS_MS, KafkaDeliveryError, KafkaTransport, retry_topic

from test_kafka_transport import (
    FakeConsumer,
    FakeProducer,
    OffsetConsumer,
    OffsetMessage,
    URN,
    ReportingProducer,
    body,
    header_map,
)

TIERS = [5000, 30000, 300000, 1800000]


def _tier_transport(producer, consumer=None, tiers=TIERS):
    consumer = consumer if consumer is not None else FakeConsumer()
    return KafkaTransport(producer=producer, consumer_factory=lambda _q: consumer, retry_tiers_ms=tiers)


class TierExhaustionTest(unittest.TestCase):
    def _redeliver(self, attempts):
        consumer = OffsetConsumer([OffsetMessage(body(attempts).encode("utf-8"), [], offset=0)])
        producer = FakeProducer()
        kafka = _tier_transport(producer, consumer)
        message = kafka.pop("orders", timeout=0)
        kafka.redeliver(message, message.body, 0)
        return producer.produced

    def test_tier_follows_attempts_before_and_stays_on_the_last_tier(self):
        for attempts_before, expected_topic, expected_delay in [
            (0, "orders.retry.1", 5000),
            (1, "orders.retry.2", 30000),
            (2, "orders.retry.3", 300000),
            (3, "orders.retry.4", 1800000),
            (4, "orders.retry.4", 1800000),
            (9, "orders.retry.4", 1800000),
        ]:
            with self.subTest(attempts_before=attempts_before):
                (record,) = self._redeliver(attempts_before)
                self.assertEqual(record["topic"], expected_topic)
                headers = header_map(record["headers"])
                self.assertEqual(headers["bq-delay"], str(expected_delay))
                self.assertEqual(headers["bq-original-topic"], "orders")
                self.assertEqual(headers["bq-attempts"], str(attempts_before + 1))
                self.assertEqual(EnvelopeCodec.decode(record["value"].decode("utf-8"))["attempts"], attempts_before + 1)


class TierlessTest(unittest.TestCase):
    def test_redeliver_without_tiers_raises_and_produces_nothing(self):
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8"), [], offset=0)])
        producer = FakeProducer()
        kafka = KafkaTransport(producer=producer, consumer_factory=lambda _q: consumer)
        message = kafka.pop("orders", timeout=0)
        with self.assertRaises(BabelQueueError):
            kafka.redeliver(message, message.body, 0)
        self.assertEqual(producer.produced, [])
        self.assertEqual(consumer.commits, [])

    def _warnings(self, kafka, **app_kwargs):
        app = BabelQueue(transport=kafka, queue="orders", **app_kwargs)
        with self.assertLogs("babelqueue.app", level="DEBUG") as logs:
            app.consume(max_messages=0, handle_signals=False)
            logging.getLogger("babelqueue.app").debug("sentinel")  # assertLogs needs one record
        return [r for r in logs.records if r.levelno == logging.WARNING]

    def test_consuming_without_tiers_and_with_retries_warns_at_start_up(self):
        kafka = KafkaTransport(producer=FakeProducer(), consumer_factory=lambda _q: FakeConsumer())
        warnings = self._warnings(kafka, max_attempts=3)
        self.assertEqual(len(warnings), 1)
        text = warnings[0].getMessage()
        self.assertIn("no retry tiers", text)
        self.assertIn("max_attempts=3", text)
        self.assertIn("uncommitted", text)
        self.assertIn("redelivered", text)
        self.assertIn("reason=exhausted", text)
        self.assertIn("retry_tiers_ms", text)
        self.assertNotIn("stop this worker", text)

    def _failing_app(self, records, **app_kwargs):
        consumer = OffsetConsumer(records)
        producer = ReportingProducer()
        kafka = KafkaTransport(producer=producer, consumer_factory=lambda _q: consumer)  # no tiers
        app = BabelQueue(transport=kafka, queue="orders", **app_kwargs)
        app._rewind_pause = 0.0  # noqa: SLF001
        calls: list = []

        @app.handler(URN)
        def _boom(data, meta):
            calls.append(data)
            raise RuntimeError("handler failed")

        return app, consumer, producer, calls

    def test_a_failing_handler_without_tiers_is_redelivered_in_place_and_does_not_stop_the_worker(self):
        # broker-bindings 6.5 "No tiers and no DLQ" (ADR-0044 decision 3): the first delivery neither
        # raises nor commits; the record is rewound (re-read in place) and nothing is republished.
        app, consumer, producer, calls = self._failing_app(
            [OffsetMessage(body().encode("utf-8"), [], offset=0)], max_attempts=3
        )
        app.consume(max_messages=1, handle_signals=False)  # must not raise
        self.assertEqual(len(calls), 1)
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])
        self.assertEqual(producer.produced, [])

    def test_the_in_place_retry_is_bounded_then_committed_with_one_exhausted_warning(self):
        records = [OffsetMessage(body().encode("utf-8"), [], offset=0), OffsetMessage(body().encode("utf-8"), [], offset=1)]
        app, consumer, producer, calls = self._failing_app(records, max_attempts=3)
        with self.assertLogs("babelqueue.app", level="WARNING") as logs:
            app.consume(max_messages=6, handle_signals=False)
        self.assertEqual(len(calls), 6)  # 3 deliveries of each record, then the partition advanced
        self.assertEqual(consumer.commits, [0, 1])
        self.assertEqual(consumer.seeks, [("orders", 0, 0), ("orders", 0, 0), ("orders", 0, 1), ("orders", 0, 1)])
        self.assertEqual(producer.produced, [])  # nothing republished, nothing dead-lettered
        drops = [m for m in logs.output if "Terminal drop" in m]
        self.assertEqual(len(drops), 2)  # one warning per dropped record
        self.assertTrue(all("reason=exhausted" in m and "queue=orders" in m and "attempts=3" in m for m in drops))
        self.assertEqual(len([m for m in logs.output if "NOT acknowledged" in m]), 0)  # no raise, no stall

    def test_the_in_place_count_is_at_least_the_attempts_the_record_carries_plus_one(self):
        record = OffsetMessage(body().encode("utf-8"), [("bq-attempts", b"2")], offset=0)
        app, consumer, producer, calls = self._failing_app([record], max_attempts=3)
        with self.assertLogs("babelqueue.app", level="WARNING") as logs:
            app.consume(max_messages=1, handle_signals=False)
        self.assertEqual(len(calls), 1)  # bq-attempts 2 + this delivery = 3 = the cap: dropped at once
        self.assertEqual(consumer.commits, [0])
        self.assertEqual(consumer.seeks, [])
        self.assertTrue(any("reason=exhausted" in m for m in logs.output))

    def test_an_unknown_urn_under_fail_without_tiers_is_bounded_too(self):
        record = OffsetMessage(body().encode("utf-8").replace(URN.encode(), b"urn:other"), [], offset=0)
        app, consumer, producer, calls = self._failing_app([record], max_attempts=3)
        with self.assertLogs("babelqueue.app", level="WARNING") as logs:
            app.consume(max_messages=3, handle_signals=False)
        self.assertEqual(consumer.commits, [0])
        self.assertEqual(producer.produced, [])
        (drop,) = [m for m in logs.output if "Terminal drop" in m]
        self.assertIn("reason=unknown_urn", drop)

    def test_with_a_dlq_the_first_tierless_failure_writes_nothing_and_does_not_stall(self):
        # ADR-0044 decision 3 (owner decision 2026-12-05): a DLQ does not change the retry, only how it
        # ends. The first failure neither writes the DLQ nor raises into the stall loop.
        app, consumer, producer, calls = self._failing_app(
            [OffsetMessage(body().encode("utf-8"), [], offset=0)], max_attempts=3, dead_letter=True
        )
        app.consume(max_messages=1, handle_signals=False)  # must not raise
        self.assertEqual(len(calls), 1)
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])  # re-read in place
        self.assertEqual(producer.produced, [])  # not dead-lettered yet

    def test_with_a_dlq_the_bound_ends_in_the_dlq_and_a_commit(self):
        records = [OffsetMessage(body().encode("utf-8"), [], offset=0), OffsetMessage(body().encode("utf-8"), [], offset=1)]
        app, consumer, producer, calls = self._failing_app(records, max_attempts=3, dead_letter=True)
        with self.assertLogs("babelqueue.app", level="DEBUG") as logs:
            app.consume(max_messages=6, handle_signals=False)
        self.assertEqual(len(calls), 6)  # 3 deliveries of each record
        self.assertEqual(consumer.commits, [0, 1])  # the partition advanced after each DLQ write
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq", "orders.dlq"])
        block = json.loads(producer.produced[0]["value"].decode("utf-8"))["dead_letter"]
        self.assertEqual(block["reason"], "failed")
        self.assertEqual(block["attempts"], 3)
        self.assertEqual([m for m in logs.output if "Terminal drop" in m], [])  # a DLQ write is not a drop

    def test_with_a_dlq_the_in_place_count_starts_from_the_attempts_the_record_carries(self):
        record = OffsetMessage(body().encode("utf-8"), [("bq-attempts", b"2")], offset=0)
        app, consumer, producer, calls = self._failing_app([record], max_attempts=3, dead_letter=True)
        app.consume(max_messages=1, handle_signals=False)
        self.assertEqual(len(calls), 1)  # bq-attempts 2 + this delivery = 3 = the cap
        self.assertEqual([m["topic"] for m in producer.produced], ["orders.dlq"])
        self.assertEqual(consumer.commits, [0])

    def test_with_a_dlq_an_unknown_urn_under_fail_is_bounded_then_dead_lettered(self):
        record = OffsetMessage(body().encode("utf-8").replace(URN.encode(), b"urn:other"), [], offset=0)
        app, consumer, producer, calls = self._failing_app([record], max_attempts=3, dead_letter=True)
        app.consume(max_messages=3, handle_signals=False)
        self.assertEqual(consumer.commits, [0])
        (written,) = producer.produced
        self.assertEqual(written["topic"], "orders.dlq")
        self.assertEqual(json.loads(written["value"].decode("utf-8"))["dead_letter"]["reason"], "unknown_urn")

    def test_a_failed_dlq_write_at_the_cap_does_not_commit_and_keeps_the_count(self):
        record = OffsetMessage(body().encode("utf-8"), [("bq-attempts", b"2")], offset=0)
        consumer = OffsetConsumer([record])
        producer = ReportingProducer(outcomes=["error"])
        kafka = KafkaTransport(producer=producer, consumer_factory=lambda _q: consumer)
        app = BabelQueue(transport=kafka, queue="orders", max_attempts=3, dead_letter=True)
        app._rewind_pause = 0.0  # noqa: SLF001

        @app.handler(URN)
        def _boom(data, meta):
            raise RuntimeError("handler failed")

        try:
            with self.assertLogs("babelqueue.app", level="ERROR"):
                app.consume(max_messages=1, handle_signals=False)
        except KafkaDeliveryError:
            pass  # the failed write may surface; either way the record is not committed
        self.assertEqual(consumer.commits, [])
        self.assertEqual(len(kafka._in_place_deliveries), 1)  # noqa: SLF001 - still counted

    def test_the_in_place_counter_is_bounded(self):
        from babelqueue import kafka_transport

        kafka = KafkaTransport(producer=FakeProducer(), consumer_factory=lambda _q: FakeConsumer())
        for offset in range(kafka_transport.IN_PLACE_COUNTER_LIMIT + 10):
            kafka.count_in_place_delivery(ReceivedMessage(body="", queue="orders", handle=OffsetMessage(b"", [], offset=offset)))
        self.assertEqual(len(kafka._in_place_deliveries), kafka_transport.IN_PLACE_COUNTER_LIMIT)  # noqa: SLF001
        newest = ReceivedMessage(body="", queue="orders", handle=OffsetMessage(b"", [], offset=kafka_transport.IN_PLACE_COUNTER_LIMIT + 9))
        self.assertEqual(kafka.count_in_place_delivery(newest), 2)  # the recent offsets are remembered

    def _tierless_poison(self, bodies, **app_kwargs):
        records = [OffsetMessage(raw, [], offset=i) for i, raw in enumerate(bodies)]
        consumer = OffsetConsumer(records)
        producer = ReportingProducer()
        kafka = KafkaTransport(producer=producer, consumer_factory=lambda _q: consumer)  # no tiers
        app = BabelQueue(transport=kafka, queue="orders", **app_kwargs)
        app._rewind_pause = 0.0  # noqa: SLF001
        app.register(URN, lambda data, meta: None)
        return app, consumer, producer

    def test_a_poison_record_without_tiers_and_without_a_dlq_is_committed_and_dropped(self):
        # ADR-0036 decision 5 / broker-bindings section 6.5 (degrade-to-delete): the bounded retry
        # of a poison record needs a tier and used to raise, leaving the record uncommitted with
        # ``bq-attempts`` never advancing, so the partition blocked. Now it is committed and
        # dropped (logged), and the partition moves on to the next record.
        poison = [b"not json", b"[]", b'{"foo":1}', b"\xff\xfe not utf-8", b'{"job":"u","attempts":"x"}']
        for strategy in ("fail", "release"):
            with self.subTest(strategy=strategy):
                valid = body().encode("utf-8")
                app, consumer, producer = self._tierless_poison(
                    [*poison, valid], max_attempts=3, on_unknown_urn=strategy,
                )
                with self.assertLogs("babelqueue.app", level="WARNING") as logs:
                    self.assertEqual(app.consume(max_messages=len(poison) + 1, handle_signals=False), 6)
                self.assertEqual(consumer.seeks, [])  # nothing rewound
                self.assertEqual(consumer.commits, [0, 1, 2, 3, 4, 5])  # the partition advanced
                self.assertEqual(producer.produced, [])  # not retried, not dead-lettered
                dropped = [m for m in logs.output if "reason=dead_letter_disabled" in m]
                self.assertEqual(len(dropped), len(poison))
                self.assertEqual(len([m for m in logs.output if "Terminal drop" in m]), len(poison))  # one per drop
                self.assertTrue(all("degrade-to-delete" in m and "queue=orders" in m for m in dropped))
                self.assertTrue(all(re.search(r"attempts=\d", m) for m in dropped))  # the counted value, never empty

    def test_a_poison_record_without_tiers_is_still_dead_lettered_when_the_dlq_is_on(self):
        app, consumer, producer = self._tierless_poison([b"not json"], max_attempts=3, dead_letter=True)
        app.consume(max_messages=1, handle_signals=False)
        (record,) = producer.produced
        self.assertEqual(record["topic"], "orders.dlq")
        self.assertEqual(consumer.commits, [0])

    def test_a_poison_record_without_tiers_is_dropped_by_the_delete_strategy_too(self):
        app, consumer, producer = self._tierless_poison([b"not json"], max_attempts=3, on_unknown_urn="delete")
        app.consume(max_messages=1, handle_signals=False)
        self.assertEqual(producer.produced, [])
        self.assertEqual(consumer.commits, [0])

    def test_handler_failure_without_tiers_keeps_the_section_6_5_rule(self):
        # Only poison degrades to delete: a valid envelope whose handler fails still cannot be
        # retried without a tier (covered above); an unknown URN under ``release`` likewise.
        consumer = OffsetConsumer([OffsetMessage(body().encode("utf-8").replace(URN.encode(), b"urn:other"), [], offset=0)])
        kafka = KafkaTransport(producer=ReportingProducer(), consumer_factory=lambda _q: consumer)
        app = BabelQueue(transport=kafka, queue="orders", max_attempts=3, on_unknown_urn="release")
        app._rewind_pause = 0.0  # noqa: SLF001
        with self.assertLogs("babelqueue.app", level="ERROR"):
            app.consume(max_messages=1, handle_signals=False)
        self.assertEqual(consumer.commits, [])
        self.assertEqual(consumer.seeks, [("orders", 0, 0)])

    def test_no_warning_when_tiers_are_configured(self):
        kafka = _tier_transport(FakeProducer())
        self.assertEqual(self._warnings(kafka, max_attempts=3), [])

    def test_no_warning_when_retries_are_disabled(self):
        kafka = KafkaTransport(producer=FakeProducer(), consumer_factory=lambda _q: FakeConsumer())
        self.assertEqual(self._warnings(kafka, max_attempts=1), [])

    def test_publish_delayed_without_tiers_raises_and_produces_nothing(self):
        producer = FakeProducer()
        kafka = KafkaTransport(producer=producer, consumer_factory=lambda _q: FakeConsumer())
        with self.assertRaises(BabelQueueError):
            kafka.publish_delayed("orders", body(), 1000)
        self.assertEqual(producer.produced, [])

    def test_publish_delayed_above_the_largest_tier_raises(self):
        producer = FakeProducer()
        kafka = _tier_transport(producer)
        with self.assertRaises(BabelQueueError):
            kafka.publish_delayed("orders", body(), TIERS[-1] + 1)
        self.assertEqual(producer.produced, [])

    def test_publish_delayed_picks_the_smallest_tier_and_records_the_requested_delay(self):
        producer = FakeProducer()
        _tier_transport(producer).publish_delayed("orders", body(), 6000)
        (record,) = producer.produced
        self.assertEqual(record["topic"], "orders.retry.2")
        self.assertEqual(header_map(record["headers"])["bq-delay"], "6000")


class ConfigIsolationTest(unittest.TestCase):
    def test_retry_tiers_ms_never_reaches_the_client_config(self):
        kafka = KafkaTransport(retry_tiers_ms=TIERS, **{"security.protocol": "SASL_SSL"})
        self.assertEqual(kafka._client_config, {"security.protocol": "SASL_SSL"})
        self.assertEqual(kafka.retry_tiers_ms, TIERS)

    def test_the_producer_and_consumer_configs_do_not_carry_it(self):
        configs = []

        class _Client:
            def __init__(self, conf):
                configs.append(dict(conf))

            def subscribe(self, _topics):
                pass

        fake = types.ModuleType("confluent_kafka")
        fake.Producer = _Client
        fake.Consumer = _Client
        with mock.patch.dict(sys.modules, {"confluent_kafka": fake}):
            kafka = KafkaTransport("kafka://broker:9092", retry_tiers_ms=TIERS, **{"linger.ms": 5})
            kafka._build_producer()
            kafka._build_consumer("orders")
        self.assertEqual(len(configs), 2)
        for conf in configs:
            self.assertNotIn("retry_tiers_ms", conf)
            self.assertNotIn("retry.tiers.ms", conf)
            self.assertEqual(conf["linger.ms"], 5)


class _TierMessage(OffsetMessage):
    """A record on a tier topic with a broker timestamp."""

    def __init__(self, value, headers, offset=0, topic="orders.retry.1", key=None, ts_ms=0, ts_type=1):
        super().__init__(value, headers, offset, topic=topic, key=key)
        self._ts = (ts_type, ts_ms)

    def timestamp(self):
        return self._ts


class _Clock:
    def __init__(self, seconds):
        self.now = seconds

    def __call__(self):
        return self.now


class _ReinjectConsumer(FakeConsumer):
    def __init__(self, messages=()):
        super().__init__(messages)
        self.subscribed = []
        self.paused = []
        self.resumed = []
        self.seeks = []

    def subscribe(self, topics):
        self.subscribed = list(topics)

    def pause(self, partitions):
        self.paused.extend(partitions)

    def resume(self, partitions):
        self.resumed.extend(partitions)

    def seek(self, tp):
        self.seeks.append(tp)


def _reinjector(consumer, producer, clock):
    return RetryReinjector(
        work_topics=["orders"], retry_tiers_ms=TIERS, consumer=consumer, producer=producer, clock=clock
    )


class RetryReinjectorTest(unittest.TestCase):
    RAW = '{"job":"urn:babel:orders:created","data":{"order_id":1042},"attempts":1,"zzz":{}}'

    def _record(self, ts_ms, key=b"\x00k\xff"):
        headers = [
            ("bq-job", b"urn:babel:orders:created"),
            ("bq-attempts", b"1"),
            ("bq-delay", b"5000"),
            ("bq-original-topic", b"orders"),
            ("traceparent", b"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
        ]
        return _TierMessage(self.RAW.encode("utf-8"), headers, key=key, ts_ms=ts_ms)

    def test_subscribes_to_every_tier_topic(self):
        consumer, producer = _ReinjectConsumer(), FakeProducer()
        reinjector = _reinjector(consumer, producer, _Clock(100))
        reinjector.run_once(0)
        self.assertEqual(consumer.subscribed, [retry_topic("orders", n) for n in (1, 2, 3, 4)])

    def test_a_due_record_moves_to_the_work_topic_unchanged(self):
        # due: record timestamp 100 s + 5 s tier = 105 s; now = 106 s.
        record = self._record(100_000)
        consumer, producer = _ReinjectConsumer([record]), ReportingProducer(["ok"])
        self.assertEqual(_reinjector(consumer, producer, _Clock(106)).run_once(0), 1)

        (out,) = producer.produced
        self.assertEqual(out["topic"], "orders")
        self.assertEqual(out["value"], self.RAW.encode("utf-8"))
        self.assertEqual(out["key"], b"\x00k\xff")
        headers = header_map(out["headers"])
        self.assertNotIn("bq-delay", headers)
        self.assertNotIn("bq-original-topic", headers)
        self.assertEqual(headers["traceparent"], "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
        self.assertEqual(headers["bq-job"], "urn:babel:orders:created")
        self.assertEqual(headers["bq-attempts"], "1")  # attempts is not touched
        self.assertEqual(consumer.committed, [record])

    def test_a_record_that_is_not_due_waits_with_its_partition_paused_and_is_not_committed(self):
        record = self._record(100_000)
        consumer, producer = _ReinjectConsumer([record]), ReportingProducer(["ok"])
        clock = _Clock(101)
        reinjector = _reinjector(consumer, producer, clock)

        self.assertEqual(reinjector.run_once(0), 0)
        self.assertEqual(producer.produced, [])
        self.assertEqual(consumer.committed, [])
        self.assertEqual(len(consumer.paused), 1)

        clock.now = 105.0
        self.assertEqual(reinjector.run_once(0), 1)
        self.assertEqual(consumer.committed, [record])
        self.assertEqual(len(consumer.resumed), 1)

    def test_a_producer_clock_ahead_is_clamped_to_one_tier(self):
        # The record claims to be written an hour from now: it still waits one tier, not an hour.
        now = 1_000.0
        record = self._record(int(now * 1000) + 3_600_000)
        consumer, producer = _ReinjectConsumer([record]), ReportingProducer(["ok"])
        clock = _Clock(now)
        reinjector = _reinjector(consumer, producer, clock)
        self.assertEqual(reinjector.run_once(0), 0)
        clock.now = now + 5.0
        self.assertEqual(reinjector.run_once(0), 1)

    def test_a_producer_clock_behind_is_released_now_not_before(self):
        # Timestamp an hour in the past: already due, released immediately.
        record = self._record(0)
        consumer, producer = _ReinjectConsumer([record]), ReportingProducer(["ok"])
        self.assertEqual(_reinjector(consumer, producer, _Clock(3_600)).run_once(0), 1)

    def test_an_unconfirmed_write_is_not_committed_and_the_record_is_retried(self):
        record = self._record(0)
        consumer, producer = _ReinjectConsumer([record]), ReportingProducer(["error"])
        reinjector = _reinjector(consumer, producer, _Clock(3_600))
        self.assertEqual(reinjector.run_once(0), 0)
        self.assertEqual(consumer.committed, [])
        self.assertEqual(len(consumer.seeks), 1)

    def test_two_records_on_one_partition_are_both_released_in_order(self):
        # Before the fix the held record was a single slot per partition: the second record
        # replaced the first, which was then never written nor committed (and, with the partition
        # paused, never redelivered either) -- a lost retry.
        first = self._record(100_000, key=b"first")
        second = self._record(100_000, key=b"second")
        second._offset = 1
        first._offset = 0
        consumer, producer = _ReinjectConsumer([first, second]), ReportingProducer(["ok", "ok"])
        clock = _Clock(101)
        reinjector = _reinjector(consumer, producer, clock)

        self.assertEqual(reinjector.run_once(0), 0)  # accepts first
        self.assertEqual(reinjector.run_once(0), 0)  # accepts second; first must still be held
        self.assertEqual(len(reinjector._waiting[("orders.retry.1", 0)]), 2)

        clock.now = 106.0
        self.assertEqual(reinjector.run_once(0), 2)
        self.assertEqual([r["key"] for r in producer.produced], [b"first", b"second"])
        self.assertEqual(consumer.committed, [first, second])
        self.assertEqual(reinjector._waiting, {})
        self.assertEqual(len(consumer.resumed), 1)  # the partition is resumed once, when empty

    def test_a_later_record_never_overtakes_an_earlier_one_that_is_not_due(self):
        early = self._record(100_000, key=b"early")  # due at 105 s
        late = self._record(102_000, key=b"late")  # due at 107 s (not clamped: written before `now`)
        late._offset = 1
        consumer, producer = _ReinjectConsumer([early, late]), ReportingProducer(["ok", "ok"])
        clock = _Clock(101)
        reinjector = _reinjector(consumer, producer, clock)
        reinjector.run_once(0)
        clock.now = 103.0
        reinjector.run_once(0)
        clock.now = 106.0
        self.assertEqual(reinjector.run_once(0), 1)  # only the head is due
        self.assertEqual([r["key"] for r in producer.produced], [b"early"])
        self.assertEqual(consumer.committed, [early])
        self.assertEqual(consumer.resumed, [])  # still holding `late`, partition stays paused
        clock.now = 107.0
        self.assertEqual(reinjector.run_once(0), 1)
        self.assertEqual([r["key"] for r in producer.produced], [b"early", b"late"])

    def test_a_failed_write_rewinds_to_the_failed_record_and_drops_the_held_run(self):
        first = self._record(100_000, key=b"first")
        second = self._record(100_000, key=b"second")
        first._offset, second._offset = 5, 6
        consumer, producer = _ReinjectConsumer([first, second]), ReportingProducer(["error"])
        clock = _Clock(101)
        reinjector = _reinjector(consumer, producer, clock)
        reinjector.run_once(0)
        reinjector.run_once(0)
        clock.now = 106.0
        self.assertEqual(reinjector.run_once(0), 0)
        self.assertEqual(consumer.committed, [])  # nothing past the failure is committed
        self.assertEqual(len(producer.produced), 1)  # `second` was not attempted ahead of `first`
        self.assertEqual([tp.offset for tp in consumer.seeks], [5])  # back to the failed record
        self.assertEqual(reinjector._waiting, {})  # the seek redelivers both

    def test_a_null_key_stays_null(self):
        record = self._record(0, key=None)
        consumer, producer = _ReinjectConsumer([record]), ReportingProducer(["ok"])
        _reinjector(consumer, producer, _Clock(3_600)).run_once(0)
        self.assertIsNone(producer.produced[0]["key"])

    def test_construction_needs_tiers_and_topics(self):
        with self.assertRaises(BabelQueueError):
            RetryReinjector(work_topics=["orders"], retry_tiers_ms=[], consumer=FakeConsumer(), producer=FakeProducer())
        with self.assertRaises(BabelQueueError):
            RetryReinjector(work_topics=[], retry_tiers_ms=TIERS, consumer=FakeConsumer(), producer=FakeProducer())


class HelpersTest(unittest.TestCase):
    def test_reinject_headers_drops_only_the_two_tier_headers(self):
        headers = [("bq-delay", b"1"), (b"bq-original-topic", b"t"), ("traceparent", b"x"), ("bq-job", b"j")]
        self.assertEqual(reinject_headers(headers), [("traceparent", b"x"), ("bq-job", b"j")])

    def test_target_time_clamp(self):
        self.assertEqual(target_time(1_000, 5_000, 2_000), 6_000)
        self.assertEqual(target_time(10**9, 5_000, 2_000), 7_000)
        self.assertEqual(target_time(-4_000, 5_000, 2_000), 2_000)
        self.assertEqual(target_time(None, 5_000, 2_000), 7_000)

    def test_default_tiers_constant(self):
        self.assertEqual(DEFAULT_RETRY_TIERS_MS, TIERS)
        self.assertTrue(issubclass(KafkaDeliveryError, BabelQueueError))



class TraceparentRetryChainTest(unittest.TestCase):
    """The W3C trace context survives the retry chain: work topic -> tier topic -> re-inject ->
    work topic (broker-bindings 6.3 / 6.4)."""

    TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

    def test_a_retry_parks_the_traceparent_on_the_tier_topic_and_reinject_keeps_it(self):
        headers = [
            ("traceparent", self.TRACEPARENT.encode("utf-8")),
            ("tracestate", b"a=1"),
            ("bq-replay-bypass", b"1"),
        ]
        consumer = OffsetConsumer([OffsetMessage(body(0).encode("utf-8"), headers, offset=0)])
        producer = FakeProducer()
        kafka = _tier_transport(producer, consumer)
        message = kafka.pop("orders", timeout=0)
        self.assertEqual(message.headers["traceparent"], self.TRACEPARENT)

        kafka.redeliver(message, message.body, 0)

        (parked,) = producer.produced
        tier_headers = header_map(parked["headers"])
        self.assertEqual(parked["topic"], "orders.retry.1")
        self.assertEqual(tier_headers["traceparent"], self.TRACEPARENT)
        self.assertEqual(tier_headers["tracestate"], "a=1")
        self.assertNotIn("bq-replay-bypass", tier_headers)  # only the trace context is forwarded
        self.assertEqual([k for k, _ in parked["headers"]].count("traceparent"), 1)
        self.assertEqual(tier_headers["bq-delay"], "5000")  # the tier bookkeeping is unchanged

        # the re-inject consumer drops bq-delay / bq-original-topic and keeps the trace context
        reinject_producer = FakeProducer()
        record = _TierMessage(parked["value"], parked["headers"], key=None, ts_ms=100_000)
        reinjector = _reinjector(_ReinjectConsumer([record]), reinject_producer, _Clock(106))
        reinjector.run_once(0)
        (back,) = reinject_producer.produced
        self.assertEqual(back["topic"], "orders")
        back_headers = header_map(back["headers"])
        self.assertEqual(back_headers["traceparent"], self.TRACEPARENT)
        self.assertEqual(back_headers["tracestate"], "a=1")
        self.assertNotIn("bq-delay", back_headers)
        self.assertNotIn("bq-original-topic", back_headers)

    def test_a_retry_without_trace_context_adds_no_extra_header(self):
        consumer = OffsetConsumer([OffsetMessage(body(0).encode("utf-8"), [], offset=0)])
        producer = FakeProducer()
        kafka = _tier_transport(producer, consumer)
        message = kafka.pop("orders", timeout=0)
        kafka.redeliver(message, message.body, 0)
        self.assertEqual(
            sorted(header_map(producer.produced[0]["headers"])),
            sorted(
                ["bq-job", "bq-trace-id", "bq-message-id", "bq-schema-version", "bq-source-lang",
                 "bq-attempts", "bq-delay", "bq-original-topic"]
            ),
        )


if __name__ == "__main__":
    unittest.main()
