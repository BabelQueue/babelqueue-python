"""The canonical BabelQueue wire envelope — the single Python implementation.

The shape is frozen as ``{job, trace_id, data, meta, attempts}`` (schema_version 1)
so a Python service interoperates byte-for-byte with the PHP/Laravel, Go, ... SDKs.
The ``job`` field carries the message URN (never a class name); ``trace_id`` is a
cross-service correlation id preserved across every hop. Pure stdlib — no deps.

Full spec: https://babelqueue.com
"""

from __future__ import annotations

import json
import logging
import re
import time
import uuid
from typing import Any, Dict, List, Mapping, Optional, Tuple

from ._envelope_shape import CORE_META_KEYS, envelope_violation
from .exceptions import BabelQueueError, EnvelopeKeyError

SCHEMA_VERSION = 1
SOURCE_LANG = "python"

#: Non-canonical keys (message-envelope.md §10), as ``(container, key)`` pairs where the
#: container is ``None`` for the top level or ``"meta"``. Policy K-15: decode WARNS and drops
#: them (old producers keep working); encode NEVER emits them and REJECTS an envelope that
#: carries one (ADR-0031 (c)). The top-level ``urn`` alias is not in this table: it is an inbound
#: alias that decode folds into ``job`` (see :meth:`EnvelopeCodec.decode`), but encode rejects it.
FORBIDDEN_KEYS: Tuple[Tuple[Optional[str], str], ...] = (
    (None, "timestamp"),
    ("meta", "max_retries"),
    ("meta", "attempts"),
    ("meta", "source"),
    ("meta", "ts"),
)

#: The closed ASCII whitespace set of ADR-0032 §5 (space, \t, \n, \v, \f, \r) — the single source for
#: every trim / blank check in the SDK (cross-SDK parity, GR-5): never a bare ``str.strip()``,
#: which also strips Unicode spaces such as U+00A0, U+2003 and U+3000. The transport modules
#: import it instead of keeping their own copy.
ASCII_WHITESPACE = " \t\n\v\f\r"

#: Logger every forbidden-key warning is reported through (one record per dropped key).
logger = logging.getLogger("babelqueue.codec")


def strip_forbidden_keys(envelope: Dict[str, Any]) -> List[str]:
    """Remove the non-canonical keys of message-envelope.md §10 from ``envelope`` in place.

    Returns the RFC 6901 pointers of the keys that were dropped (e.g. ``"/meta/max_retries"``),
    in a stable order, and logs one ``WARNING`` on :data:`logger` per dropped key naming its
    pointer. Unknown keys that are not forbidden are left untouched (forward compatibility).
    """
    dropped: List[str] = []
    for container, key in FORBIDDEN_KEYS:
        target = envelope if container is None else envelope.get(container)
        if not isinstance(target, dict) or key not in target:
            continue
        del target[key]
        pointer = "/" + key if container is None else f"/{container}/{key}"
        dropped.append(pointer)
        _warn_dropped(pointer)
    return dropped


def parse_envelope(raw: Any) -> Dict[str, Any]:
    """Parse a raw JSON body into a dict **as-is** — no forbidden-key drop, no warning.

    For read-only projections of a body that is forwarded unchanged (e.g. a transport
    deriving broker attributes from it): logging a "dropped" key there would be false,
    because the bytes on the wire keep it. Returns ``{}`` for malformed/non-object input and for a body
    holding a lone surrogate escape (poison, ADR-0045).
    Consumers that act on the envelope use :meth:`EnvelopeCodec.decode` instead.
    """
    try:
        decoded = json.loads(raw)
    except (ValueError, TypeError):
        return {}
    if not isinstance(decoded, dict) or has_lone_surrogate(raw):
        # A lone surrogate escape is poison (ADR-0045), like :meth:`EnvelopeCodec.decode_lenient` says:
        # keep the two in step, because a transport guards with this projection and then re-encodes
        # ``decode_lenient``'s result (a non-empty projection must never meet an empty decode).
        return {}
    return decoded


def has_forbidden_keys(envelope: Mapping[str, Any]) -> bool:
    """Whether ``envelope`` carries any of the non-canonical keys of message-envelope.md §10.

    The top-level ``urn`` alias is NOT included (it is not a §10 key: decode folds it into ``job``),
    although ``encode`` also rejects it — a caller deciding whether a raw body needs normalising
    before re-emit must check ``"urn" in envelope`` as well.
    """
    return _has_forbidden_keys(envelope)


def has_invalid_utf8(text: str) -> bool:
    """Whether ``text`` carries a byte that was not valid UTF-8 when the transport read it.

    Transports read a body losslessly (``errors="surrogateescape"``), so every invalid byte
    appears as a lone surrogate in ``U+DC80..U+DCFF``. A ``\\udcff`` *escape* in the JSON text is
    plain ASCII and is not flagged."""
    return any("\udc80" <= ch <= "\udcff" for ch in text)


#: A surrogate-range ``\uXXXX`` escape (``\ud800``..``\udfff``, either hex case): the only thing that
#: can make a body carry a lone surrogate, so the string-aware scan below runs only when one appears.
_SURROGATE_ESCAPE_HINT = re.compile(r"\\u[dD][89a-fA-F][0-9a-fA-F]{2}")
#: One JSON string token (valid JSON only: no quote can occur outside a string).
_JSON_STRING = re.compile(r'"[^"\\]*(?:\\.[^"\\]*)*"', re.S)
#: One escape of a JSON string: ``\uXXXX`` (group 1 = the four hex digits) or ``\<char>``. Taking an
#: escaped backslash as one escape is what keeps ``"\\ud800"`` from being read as a surrogate.
_JSON_ESCAPE = re.compile(r"\\(?:u([0-9a-fA-F]{4})|.)", re.S)


def _string_has_lone_surrogate(token: str) -> bool:
    """Whether the escapes of one JSON string token hold a surrogate that is not part of a valid
    pair (a high escape immediately followed by a low escape)."""
    high_end = -1  # where the low half of a pending high surrogate must start
    for match in _JSON_ESCAPE.finditer(token):
        unit = match.group(1)
        code = int(unit, 16) if unit is not None else None
        if high_end >= 0:
            if code is not None and 0xDC00 <= code <= 0xDFFF and match.start() == high_end:
                high_end = -1
                continue
            return True  # a high surrogate followed by anything but its low half
        if code is None:
            continue
        if 0xD800 <= code <= 0xDBFF:
            high_end = match.end()
        elif 0xDC00 <= code <= 0xDFFF:
            return True  # a low surrogate with no high one before it
    return high_end >= 0  # a high surrogate that ends the string


def has_lone_surrogate(text: Any) -> bool:
    """Whether the JSON ``text`` carries a UTF-16 surrogate that is not part of a valid pair, in any
    string (an object member name or a value, at any depth), written as a ``\\uXXXX`` escape
    (ADR-0045, message-envelope.md section 6.1, RFC 7493 section 2.1). A surrogate that is a *raw*
    character is not this rule's business: it is how a transport carries an invalid UTF-8 byte
    (``surrogateescape``), which :func:`has_invalid_utf8` and ADR-0035 section 2 own.

    A valid pair (``\\ud83d\\ude00``, either hex case) is one code point and is fine; so is an escaped
    backslash (``"\\\\ud800"``) and the boundary code units ``\\ud7ff`` / ``\\ue000``. The scan reads
    the text, not the parsed value, so a repeated member that ``json.loads`` would drop is still
    seen. Meant for text ``json.loads`` already accepted. Pure."""
    if isinstance(text, (bytes, bytearray)):
        try:
            text = bytes(text).decode("utf-8")
        except UnicodeDecodeError:
            return False  # not text; the parser's own verdict stands
    if not isinstance(text, str):
        return False
    if _SURROGATE_ESCAPE_HINT.search(text) is None:
        return False
    return any(
        "\\u" in token and _string_has_lone_surrogate(token)
        for token in _JSON_STRING.findall(text)
    )


def _is_valid_urn(value: Any) -> bool:
    """A usable identity: a string that is not blank under the ASCII set (ADR-0032 §5/§6).

    Any non-string — including the falsy ``0`` / ``False`` / ``[]`` / ``{}`` — is not a URN.
    """
    return isinstance(value, str) and value.strip(ASCII_WHITESPACE) != ""


def _parse_object(raw: Any) -> Optional[Dict[str, Any]]:
    """The parsed JSON object, or ``None`` when ``raw`` is malformed or not an object."""
    try:
        decoded = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(decoded, dict) or has_lone_surrogate(raw):
        return None  # a lone surrogate anywhere is poison (ADR-0045), like any undecodable body
    return decoded


def _fold_identity(decoded: Dict[str, Any]) -> Dict[str, Any]:
    """Drop forbidden keys and fold the ``urn`` alias into ``job`` (ADR-0031 (c), ADR-0032 §6)."""
    strip_forbidden_keys(decoded)
    if "job" in decoded and not isinstance(decoded["job"], str):
        logger.warning(
            "Ignored the non-string envelope key /job (%s)%s (ADR-0032 §6).",
            type(decoded["job"]).__name__,
            "; falling back to urn" if _is_valid_urn(decoded.get("urn")) else "",
        )
    if "urn" in decoded:
        alias = decoded.pop("urn")
        if _is_valid_urn(decoded.get("job")):
            _warn_dropped("/urn")
        elif _is_valid_urn(alias):
            decoded["job"] = alias
    return decoded


def _warn_dropped(pointer: str) -> None:
    logger.warning(
        "Dropped forbidden envelope key %s from the envelope "
        "(non-canonical, message-envelope.md §10).",
        pointer,
    )


def _first_encode_violation(envelope: Mapping[str, Any]) -> Optional[str]:
    """RFC 6901 pointer of the first key encode refuses to write, or ``None``."""
    for container, key in FORBIDDEN_KEYS:
        target = envelope if container is None else envelope.get(container)
        if isinstance(target, Mapping) and key in target:
            return "/" + key if container is None else f"/{container}/{key}"
    if "urn" in envelope:
        return "/urn"
    return None


def _has_forbidden_keys(envelope: Mapping[str, Any]) -> bool:
    for container, key in FORBIDDEN_KEYS:
        target = envelope if container is None else envelope.get(container)
        if isinstance(target, Mapping) and key in target:
            return True
    return False


class EnvelopeCodec:
    """Builds, encodes and decodes the canonical envelope."""

    SCHEMA_VERSION = SCHEMA_VERSION
    SOURCE_LANG = SOURCE_LANG

    @staticmethod
    def make(
        urn: str,
        data: Mapping[str, Any],
        *,
        queue: str = "default",
        trace_id: Optional[str] = None,
        meta: Optional[Mapping[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Build the canonical envelope for a ``(urn, data)`` pair.

        ``trace_id`` is reused when given (trace continuation), otherwise a fresh
        UUID is minted. ``attempts`` starts at 0 and is the top-level transport
        counter (kept out of the immutable ``meta`` block).

        ``meta`` (ADR-0031 (b)) adds producer-supplied entries (e.g. ``{"ext": {"acme": 1}}``) to
        the ``meta`` block next to the core keys. An entry whose key is a core ``meta`` key
        (``id``, ``queue``, ``lang``, ``schema_version``, ``created_at``) or a forbidden ``meta``
        key (message-envelope.md §10) raises :class:`~babelqueue.exceptions.EnvelopeKeyError`.
        """
        urn = (urn or "").strip(ASCII_WHITESPACE)
        if not urn:
            raise BabelQueueError(
                "A polyglot message must expose a stable, non-empty URN so consumers "
                "can identify it without any class name."
            )

        trace_id = (trace_id or "").strip(ASCII_WHITESPACE) or str(uuid.uuid4())

        extra: Dict[str, Any] = {}
        if meta is not None:
            if not isinstance(meta, Mapping):
                raise BabelQueueError("The producer meta must be a mapping of string keys to values.")
            forbidden_meta = {key for container, key in FORBIDDEN_KEYS if container == "meta"}
            for key, value in meta.items():
                if key in CORE_META_KEYS or key in forbidden_meta:
                    raise EnvelopeKeyError(
                        f"/meta/{key}",
                        f"The producer meta key /meta/{key} is reserved or forbidden "
                        "(core meta keys and message-envelope.md §10 keys cannot be set).",
                    )
                extra[key] = value

        meta_block: Dict[str, Any] = {
            "id": str(uuid.uuid4()),
            "queue": queue,
            "lang": SOURCE_LANG,
            "schema_version": SCHEMA_VERSION,
            "created_at": int(time.time() * 1000),
        }
        meta_block.update(extra)
        envelope: Dict[str, Any] = {
            "job": urn,
            "trace_id": trace_id,
            "data": dict(data),
            "meta": meta_block,
            "attempts": 0,
        }
        return envelope

    @staticmethod
    def from_message(message: Any, queue: str = "default") -> Dict[str, Any]:
        """Build the envelope from a message object (see :class:`PolyglotMessage`).

        If the message also exposes ``get_babel_trace_id()`` (see
        :class:`HasTraceId`) and returns a non-empty value, that trace id is reused.
        """
        get_trace = getattr(message, "get_babel_trace_id", None)
        trace_id = get_trace() if callable(get_trace) else None

        return EnvelopeCodec.make(
            message.get_babel_urn(),
            message.to_payload(),
            queue=queue,
            trace_id=trace_id,
        )

    @staticmethod
    def encode(envelope: Mapping[str, Any]) -> str:
        """Encode the envelope as compact UTF-8 JSON (unescaped unicode/slashes).

        Forbidden keys (message-envelope.md §10) are never emitted: an envelope that carries one
        (top-level ``timestamp``; ``meta.max_retries`` / ``meta.attempts`` / ``meta.source`` /
        ``meta.ts``) or the inbound-only top-level ``urn`` alias raises
        :class:`~babelqueue.exceptions.EnvelopeKeyError` (ADR-0031 (c)) and nothing is written.
        Envelopes produced by :meth:`decode` are always safe to re-encode: decode already drops
        those keys. Unknown, non-forbidden keys are kept as-is.
        """
        pointer = _first_encode_violation(envelope)
        if pointer is not None:
            raise EnvelopeKeyError(
                pointer,
                f"Refusing to encode the forbidden envelope key {pointer} "
                "(non-canonical, message-envelope.md §10).",
            )
        return json.dumps(envelope, ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def decode(raw: str) -> Dict[str, Any]:
        """Decode a raw JSON body; returns ``{}`` for malformed/non-object input.

        Unknown keys are kept as-is (forward compatibility). Forbidden keys
        (message-envelope.md §10) are dropped and reported as warnings on :data:`logger`
        (policy K-15: warn, never reject), so re-encoding never re-emits them.

        The ``urn`` alias is folded into ``job`` (ADR-0031 (c), ADR-0032 §6): a ``job`` that is
        not a string (``null``, number, boolean, object, array — falsy or not) is ignored with a
        warning; a ``job`` that is missing, empty or only ASCII whitespace is ignored silently.
        In both cases a valid string ``urn`` becomes ``job``. When ``job`` is valid, it wins and
        ``urn`` is dropped with a warning naming ``/urn``. A ``urn`` that is not a valid string is
        ignored (dropped). The decoded envelope never keeps a ``urn`` key.

        A readable JSON object with neither a valid ``job`` nor a valid ``urn`` raises
        :class:`~babelqueue.exceptions.BabelQueueError` (ADR-0032 §6). Malformed or non-object
        input still yields ``{}`` (the poison-path convention). Runtime and transport paths that
        must tolerate an identity-less document use :meth:`decode_lenient` instead.
        """
        parsed = _parse_object(raw)
        if parsed is None:
            return {}
        decoded = _fold_identity(parsed)
        if not _is_valid_urn(decoded.get("job")):
            raise BabelQueueError(
                "The envelope has neither a valid string 'job' nor a valid string 'urn' "
                "(ADR-0032 section 6)."
            )
        return decoded

    @staticmethod
    def decode_lenient(raw: str) -> Dict[str, Any]:
        """Like :meth:`decode`, but an envelope without any valid identity does not raise.

        The forbidden-key drop, the ``urn`` fold and the non-string ``job`` warning are identical;
        a document with neither a valid ``job`` nor a valid ``urn`` comes back without a usable
        ``job`` (:meth:`urn` is ``""``, :meth:`accepts` is ``False``). For the runtime dispatch,
        the transports' attempts reconciliation and ``redrive``, which must keep routing such a
        body down the poison / pass-through path instead of failing the delivery. Malformed or
        non-object input yields ``{}``.
        """
        parsed = _parse_object(raw)
        return {} if parsed is None else _fold_identity(parsed)

    @staticmethod
    def poison_cause(
        raw: str, *, require_identity: bool = True, require_schema_version: bool = False
    ) -> Optional[str]:
        """Why ``raw`` is a **poison** body, or ``None`` when it decodes into an envelope with an
        identity (ADR-0036 decision 4, conformance ``identity_verdict``).

        A body is poison when it is not exactly one JSON object (malformed, BOM, trailing tokens,
        ``NaN`` / ``Infinity``, a bare ``null``, an array, a scalar), when a known member has the
        wrong type (the trigger set of :func:`~babelqueue._envelope_shape.envelope_violation`, the
        Go reference's typed ``Decode``), when the core parser cannot read it, or, with
        ``require_identity``, when it has neither a valid string ``job`` nor a valid string
        ``urn`` (ADR-0032 section 6: a ``job`` that is not a string is ignored, a blank one falls
        back to ``urn``, a ``urn`` that is not a non-blank string is ignored; the last value of a
        repeated member wins). A poison body is never handed to a handler and never takes the
        unknown-URN strategies, which are for a valid envelope whose URN has no handler.

        ``require_identity=False`` keeps only the structural checks, for a delivery that a
        transport routes on an out-of-band identity property (the Pulsar ``bq-job``), which is
        outside the identity rule.

        ``require_schema_version=True`` adds the version half of error-handling.md section 7 and
        message-envelope.md section 8 rule 2: a body with no ``meta``, or whose ``meta.schema_version``
        is missing, ``null`` or not the supported version, is poison too (a retry cannot change the
        verdict, and no handler may see a body whose layout this SDK does not know). The runtime
        applies it to every delivery; the default (off) keeps the pure *decoder* verdict of
        conformance ``identity_verdict``. Pure: no warning is logged and nothing is mutated."""
        if has_invalid_utf8(raw):
            # error-handling.md section 7: a body that is not valid UTF-8 is poison even when its
            # invalid bytes sit inside a JSON string, where ``json.loads`` would accept the lone
            # surrogate they were escaped to. It must never reach a handler or be re-encoded.
            return "the body is not valid UTF-8"
        try:
            violation = envelope_violation(raw)
            if violation is not None:
                return violation
            parsed = json.loads(raw)
        except (ValueError, RecursionError, TypeError) as exc:
            return "the core decoder cannot parse the body: " + str(exc)
        if has_lone_surrogate(raw):
            # ADR-0045 (message-envelope.md section 6.1, RFC 7493 section 2.1): a surrogate that is
            # not part of a valid pair, in any string, has no Unicode scalar value. Decoding it would
            # corrupt it or crash the re-encode, so the body is poison, before the identity rule.
            return "the body holds a lone UTF-16 surrogate in a JSON string (ADR-0045)"
        if not isinstance(parsed, dict):
            return "the JSON root is not an object"
        if require_identity and not (_is_valid_urn(parsed.get("job")) or _is_valid_urn(parsed.get("urn"))):
            return "the body carries no valid 'job' or 'urn' identity (ADR-0032 section 6)"
        if require_schema_version:
            return EnvelopeCodec.unsupported_schema_cause(parsed)
        return None

    @staticmethod
    def unsupported_schema_cause(envelope: Mapping[str, Any]) -> Optional[str]:
        """Why ``envelope`` carries an unsupported ``meta.schema_version``, or ``None`` when it is
        the supported one. An absent ``meta``, an absent member and an explicit ``null`` read as
        "no version" and are as unsupported as a different number (``1.0``, ``True`` and ``"1"``
        are not the integer ``1`` either). Pure."""
        meta = envelope.get("meta")
        version = meta.get("schema_version") if isinstance(meta, dict) else None
        if type(version) is int and version == SCHEMA_VERSION:
            return None
        return "unsupported meta.schema_version %r (supported: %d)" % (version, SCHEMA_VERSION)

    @staticmethod
    def urn(envelope: Mapping[str, Any]) -> str:
        """The message URN: canonical ``job``, with ``urn`` accepted as an alias.

        A ``job`` that is not a valid string (missing, non-string, empty or only ASCII
        whitespace) falls back to ``urn``; a ``urn`` that is not a valid string is ignored.
        """
        job = envelope.get("job")
        if _is_valid_urn(job):
            return str(job)
        alias = envelope.get("urn")
        return str(alias) if _is_valid_urn(alias) else ""

    @staticmethod
    def accepts(envelope: Mapping[str, Any]) -> bool:
        """Whether a consumer should accept this envelope (consumer-side validation).

        Rejects messages with no URN, an unsupported ``meta.schema_version``, a
        missing/blank ``trace_id``, or a non-object ``data`` / non-integer
        ``attempts``. (Accepts the ``urn`` alias, unlike the producer JSON Schema.)
        """
        if EnvelopeCodec.urn(envelope) == "":
            return False

        meta = envelope.get("meta")
        if not isinstance(meta, dict) or meta.get("schema_version") != SCHEMA_VERSION:
            return False

        if not isinstance(envelope.get("data"), dict):
            return False

        attempts = envelope.get("attempts")
        if not isinstance(attempts, int) or isinstance(attempts, bool):
            return False

        trace_id = envelope.get("trace_id")
        if not isinstance(trace_id, str) or trace_id.strip(ASCII_WHITESPACE) == "":
            return False

        return True
