"""Producer side of the wire contract — canonical envelope, incl. trace_id."""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path

from babelqueue import EnvelopeCodec
from babelqueue.codec import has_invalid_utf8, has_lone_surrogate, parse_envelope
from babelqueue.exceptions import BabelQueueError, EnvelopeKeyError

UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE
)
FIXTURES = Path(__file__).parent / "fixtures"


class OrderCreated:
    """A PolyglotMessage-shaped object (duck-typed)."""

    def __init__(self, order_id: int) -> None:
        self.order_id = order_id

    def get_babel_urn(self) -> str:
        return "urn:babel:orders:created"

    def to_payload(self) -> dict:
        return {"order_id": self.order_id}


class TracedOrder(OrderCreated):
    def __init__(self, order_id: int, trace_id) -> None:
        super().__init__(order_id)
        self._trace_id = trace_id

    def get_babel_trace_id(self):
        return self._trace_id


class EnvelopeCodecTest(unittest.TestCase):
    def test_canonical_shape(self) -> None:
        p = EnvelopeCodec.make("urn:babel:orders:created", {"order_id": 1042}, queue="orders")

        self.assertEqual(list(p.keys()), ["job", "trace_id", "data", "meta", "attempts"])
        self.assertEqual(p["job"], "urn:babel:orders:created")
        self.assertEqual(p["data"], {"order_id": 1042})
        self.assertEqual(p["meta"]["queue"], "orders")
        self.assertEqual(p["meta"]["lang"], "python")
        self.assertEqual(p["meta"]["schema_version"], 1)
        self.assertIsInstance(p["meta"]["created_at"], int)
        self.assertEqual(p["attempts"], 0)

    def test_forbidden_legacy_fields_absent(self) -> None:
        p = EnvelopeCodec.make("urn:babel:orders:created", {})
        self.assertNotIn("timestamp", p)
        self.assertNotIn("max_retries", p["meta"])
        self.assertNotIn("attempts", p["meta"])
        self.assertNotIn("source", p["meta"])
        self.assertNotIn("ts", p["meta"])

    def test_trace_id_is_uuid_distinct_from_meta_id(self) -> None:
        p = EnvelopeCodec.make("urn:babel:orders:created", {})
        self.assertRegex(p["trace_id"], UUID_RE)
        self.assertRegex(p["meta"]["id"], UUID_RE)
        self.assertNotEqual(p["trace_id"], p["meta"]["id"])

    def test_each_message_gets_fresh_ids(self) -> None:
        a = EnvelopeCodec.make("urn:babel:orders:created", {})
        b = EnvelopeCodec.make("urn:babel:orders:created", {})
        self.assertNotEqual(a["trace_id"], b["trace_id"])
        self.assertNotEqual(a["meta"]["id"], b["meta"]["id"])

    def test_inherited_trace_id_preserved(self) -> None:
        p = EnvelopeCodec.make("urn:babel:orders:created", {}, trace_id="trace-xyz")
        self.assertEqual(p["trace_id"], "trace-xyz")

    def test_from_message_reads_urn_and_payload(self) -> None:
        p = EnvelopeCodec.from_message(OrderCreated(7), queue="orders")
        self.assertEqual(p["job"], "urn:babel:orders:created")
        self.assertEqual(p["data"], {"order_id": 7})

    def test_from_message_inherits_trace_id(self) -> None:
        p = EnvelopeCodec.from_message(TracedOrder(7, "trace-abc"))
        self.assertEqual(p["trace_id"], "trace-abc")
        # blank inherited trace falls back to a generated one
        p2 = EnvelopeCodec.from_message(TracedOrder(7, "  "))
        self.assertRegex(p2["trace_id"], UUID_RE)

    def test_empty_urn_raises(self) -> None:
        with self.assertRaises(BabelQueueError):
            EnvelopeCodec.make("   ", {})

    def test_encode_decode_round_trips(self) -> None:
        p = EnvelopeCodec.make("urn:babel:orders:created", {"order_id": 1, "amount": "9.90"})
        body = EnvelopeCodec.encode(p)
        self.assertEqual(EnvelopeCodec.decode(body), p)
        self.assertIn('"trace_id"', body)

    def test_decode_of_malformed_json_is_empty(self) -> None:
        self.assertEqual(EnvelopeCodec.decode("not-json"), {})

    def test_encode_rejects_forbidden_keys_and_does_not_mutate_input(self) -> None:
        p = EnvelopeCodec.make("urn:babel:orders:created", {"order_id": 1})
        p["timestamp"] = 1
        p["meta"]["attempts"] = 3
        p["meta"]["ts"] = 2
        with self.assertRaises(EnvelopeKeyError) as caught:
            EnvelopeCodec.encode(p)
        self.assertEqual(caught.exception.pointer, "/timestamp")
        # the caller's envelope is untouched
        self.assertEqual(p["timestamp"], 1)
        self.assertEqual(p["meta"]["attempts"], 3)

    def test_decode_drops_forbidden_keys_with_a_warning(self) -> None:
        p = EnvelopeCodec.make("urn:babel:orders:created", {"order_id": 1})
        raw = json.loads(EnvelopeCodec.encode(p))
        raw["meta"]["max_retries"] = 5
        raw["meta"]["source"] = "php"
        with self.assertLogs("babelqueue.codec", level="WARNING") as logs:
            decoded = EnvelopeCodec.decode(json.dumps(raw))
        self.assertNotIn("max_retries", decoded["meta"])
        self.assertNotIn("source", decoded["meta"])
        self.assertTrue(EnvelopeCodec.accepts(decoded))
        self.assertEqual(len(logs.output), 2)
        self.assertTrue(any("/meta/max_retries" in line for line in logs.output))

    def test_consumes_a_php_produced_envelope(self) -> None:
        """Cross-SDK parity: decode the golden fixture produced by the PHP SDK."""
        raw = (FIXTURES / "order-created.json").read_text(encoding="utf-8")
        env = EnvelopeCodec.decode(raw)

        self.assertEqual(env["job"], "urn:babel:orders:created")
        self.assertEqual(env["data"], {"order_id": 1042})
        self.assertEqual(env["meta"]["lang"], "php")  # produced elsewhere, consumed here
        self.assertEqual(env["meta"]["schema_version"], 1)

        # Our own output has the same keys/structure (lang differs by producer).
        ours = EnvelopeCodec.make(env["job"], env["data"], queue=env["meta"]["queue"])
        self.assertEqual(list(ours.keys()), list(json.loads(raw).keys()))


def _body(data_json: str) -> str:
    return '{"job":"urn:babel:orders:created","trace_id":"t-1","data":%s,"meta":{"schema_version":1},"attempts":0}' % data_json


class LoneSurrogateTest(unittest.TestCase):
    """ADR-0045 / message-envelope.md section 6.1: a surrogate that is not part of a valid pair, in any
    JSON string, makes the body poison. Invalid UTF-8 *bytes* keep their own rule (``surrogateescape``)."""

    def test_a_lone_surrogate_escape_is_poison_and_decodes_to_an_empty_envelope(self) -> None:
        for name, raw in {
            "lone high": _body('{"a":"\\ud800"}'),
            "lone low": _body('{"a":"\\udc00"}'),
            "uppercase hex": _body('{"a":"\\uD800"}'),
            "high then non-low escape": _body('{"a":"\\ud800\\u0041"}'),
            "high then literal": _body('{"a":"\\ud800x"}'),
            "reversed pair": _body('{"a":"\\udc00\\ud800"}'),
            "two highs": _body('{"a":"\\ud800\\ud800\\udc00"}'),
            "member name": _body('{"\\ud800":1}'),
            "nested array": _body('{"a":[{"b":["\\udfff"]}]}'),
            "after a valid pair": _body('{"a":"\\ud83d\\ude00\\ud800"}'),
            "a repeated member the parser would drop": _body('{"a":"\\ud800","a":1}'),
            "unknown top-level member": _body("{}")[:-1] + ',"x":"\\ud800"}',
        }.items():
            with self.subTest(name):
                self.assertIsNotNone(EnvelopeCodec.poison_cause(raw))
                self.assertIsNotNone(EnvelopeCodec.poison_cause(raw, require_identity=False))
                self.assertEqual({}, EnvelopeCodec.decode(raw))
                self.assertEqual({}, EnvelopeCodec.decode_lenient(raw))
        self.assertTrue(has_lone_surrogate(_body('{"a":"\\ud800"}').encode("utf-8")))

    def test_valid_pairs_and_look_alikes_stay_ok(self) -> None:
        for name, raw in {
            "pair": _body('{"a":"\\ud83d\\ude00"}'),
            "uppercase pair": _body('{"a":"\\uD83D\\uDE00"}'),
            "pair in a member name": _body('{"\\ud83d\\ude00":1}'),
            "escaped backslash": _body('{"a":"\\\\ud800"}'),
            "boundary code units": _body('{"a":"\\ud7ff\\ue000"}'),
            "raw non-BMP character": _body('{"a":"\U0001f600"}'),
            "surrogate text outside any string": _body('{"a":"ud800"}'),
        }.items():
            with self.subTest(name):
                self.assertIsNone(EnvelopeCodec.poison_cause(raw))
                self.assertNotEqual({}, EnvelopeCodec.decode(raw))
        pair = EnvelopeCodec.decode(_body('{"a":"\\ud83d\\ude00"}'))
        self.assertEqual("\U0001f600", pair["data"]["a"])
        self.assertEqual("\\ud800", EnvelopeCodec.decode(_body('{"a":"\\\\ud800"}'))["data"]["a"])

    def test_a_surrogate_escaped_invalid_byte_keeps_the_invalid_utf8_rule_and_its_decode(self) -> None:
        # A transport reads an invalid UTF-8 byte as a raw lone surrogate (``surrogateescape``); that is
        # the ADR-0035 section 2 rule (``has_invalid_utf8``), not the escape rule: ``has_lone_surrogate``
        # stays out of it and the lenient decode still reads the body, as it did before ADR-0045.
        raw = _body('{"a":"\udcff"}'.replace("\\udcff", "\udcff"))
        self.assertFalse(has_lone_surrogate(raw))
        self.assertTrue(has_invalid_utf8(raw))
        self.assertIsNotNone(EnvelopeCodec.poison_cause(raw))
        self.assertNotEqual({}, EnvelopeCodec.decode_lenient(raw))
        self.assertNotEqual({}, parse_envelope(raw))

    def test_the_raw_projection_and_the_lenient_decode_never_disagree(self) -> None:
        # SQS / Pulsar ``_reconcile`` guard on ``parse_envelope`` and then re-encode ``decode_lenient``:
        # a non-empty projection must never meet an empty decode, or the body is replaced by a bare
        # ``{"attempts": N}`` and the original is lost for the DLQ.
        for raw in (
            _body('{"a":"\\ud800"}'),
            _body('{"\\udc00":1}'),
            _body('{"a":"\\ud800","a":1}'),
            _body('{"a":"\udcff"}'.replace("\\udcff", "\udcff")),
            _body('{"a":"\\ud83d\\ude00"}'),
            _body("{}"),
            "not json",
            "[1]",
        ):
            with self.subTest(raw=raw):
                self.assertEqual(not parse_envelope(raw), not EnvelopeCodec.decode_lenient(raw))

    def test_the_verdict_is_decided_before_the_identity_rule(self) -> None:
        raw = '{"job":"\\ud800","trace_id":"t","data":{},"meta":{"schema_version":1},"attempts":0}'
        self.assertIn("surrogate", EnvelopeCodec.poison_cause(raw) or "")

    def test_a_large_body_without_surrogate_escapes_is_not_scanned_string_by_string(self) -> None:
        raw = _body('{"a":"%s"}' % ("x" * 200_000))
        self.assertFalse(has_lone_surrogate(raw))
        self.assertIsNone(EnvelopeCodec.poison_cause(raw))


if __name__ == "__main__":
    unittest.main()
