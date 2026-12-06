"""The BabelQueue runtime: produce and consume polyglot messages.

    from babelqueue import BabelQueue

    app = BabelQueue("redis://localhost:6379/0", queue="orders")

    @app.handler("urn:babel:orders:created")
    def on_order_created(data, meta):
        ...                       # AI/ML, data processing, anything

    app.publish("urn:babel:orders:created", {"order_id": 1042})
    app.run()                     # consume forever

Routing is by URN; the wire format is the canonical envelope (shared core codec),
so this interoperates with the PHP/Laravel, Symfony, Go, ... SDKs. Retry uses the
top-level ``attempts`` counter; failures past ``max_attempts`` go to a dead-letter
queue when enabled.

Graceful shutdown: when :meth:`BabelQueue.consume` runs on the main thread it handles
SIGTERM/SIGINT — it stops taking new messages, lets the in-flight handler finish (or
releases its message back to the broker once ``shutdown_timeout`` elapses), then closes
the transport. A second signal forces an immediate exit (``KeyboardInterrupt``).
Delivery stays at-least-once: a message is acked or released, never dropped, but a handler
that finishes right as the deadline fires may still see its message released and redelivered.
"""

from __future__ import annotations

import inspect
import json
import logging
import random
import signal
import threading
from dataclasses import replace
from types import FrameType
from typing import Any, Callable, Dict, Mapping, NamedTuple, Optional, Tuple

from . import dead_letter
from .codec import EnvelopeCodec, has_forbidden_keys, parse_envelope
from .dead_letter import DeadLetterEvent, DeadLetterObserver, NativeDeadLetterSettler
from ._poison_record import build_poison_record
from .exceptions import BabelQueueError, UnknownUrnError
from .headers import _headers_scope
from .replay import HEADER_REPLAY_BYPASS, _replay_scope
from .routing import UnknownUrnStrategy
from .transport import (
    NON_NUMERIC_ATTEMPTS_ROUTE,
    Abandoner,
    DeadLetterNamer,
    DeadLetterWriter,
    HeaderPublisher,
    InPlaceRetrier,
    NativeSettler,
    PoisonRoute,
    ReceivedMessage,
    Redeliverer,
    Rewinder,
    Transport,
    make_transport,
    publish_keeping_route,
)

Handler = Callable[..., None]

#: Accepted ``retry_jitter`` values: no jitter, or "full" jitter (``uniform(0, d(n))``).
RETRY_JITTERS = ("none", "full")


def retry_delay(
    n: int,
    base: float = 0.0,
    multiplier: float = 1.0,
    maximum: float = 0.0,
    jitter: str = "none",
    uniform: Callable[[float, float], float] = random.uniform,
) -> float:
    """The worker-side retry backoff (ADR-0034 §9) for the ``n``-th attempt (1-based, the new
    ``attempts`` value): ``d(n) = min(maximum, base * multiplier ** (n - 1))`` with ``maximum``
    of 0 meaning no cap; ``jitter="full"`` returns ``uniform(0, d(n))``."""
    delay = float(base) * float(multiplier) ** max(int(n) - 1, 0)
    if maximum and maximum > 0:
        delay = min(float(maximum), delay)
    if jitter == "full":
        return uniform(0.0, delay)
    return delay

#: Logger the runtime reports settlement failures on (e.g. a failed ack after a successful handler).
logger = logging.getLogger("babelqueue.app")

#: Signals :meth:`BabelQueue.consume` turns into a graceful shutdown (main thread only).
SHUTDOWN_SIGNALS = tuple(
    s for s in (getattr(signal, "SIGTERM", None), getattr(signal, "SIGINT", None)) if s is not None
)

# Dispatch phases, read by the signal handler to decide what an interrupt may do.
_IDLE = "idle"
_HANDLING = "handling"  # the user handler is running; its message is not settled yet
_SETTLING = "settling"  # ack / retry / dead-letter in progress; must not be interrupted


class _ShutdownDeadline(BaseException):
    """Raised inside a running handler when ``shutdown_timeout`` elapses during a graceful
    shutdown, so the loop can release the in-flight message instead of waiting forever.
    A ``BaseException`` so the dispatch-level ``except Exception`` does not swallow it."""


class _PoisonRetryError(UnknownUrnError):
    """The failure a poison body takes down the bounded FAIL path with. It is an
    :class:`~babelqueue.exceptions.UnknownUrnError` (the existing dead-letter ``reason`` of such a
    retry does not change), but a poison body that runs out its attempts with no DLQ is an
    ``exhausted`` terminal drop, not an ``unknown_urn`` one (ADR-0044 decision 2)."""


def _log_text(value: Any) -> str:
    """``value`` as a log-safe string: only strings are reported, and a lone surrogate (a body the
    runtime already judged poison) is escaped so a handler's ``encode`` never raises on it."""
    if not isinstance(value, str):
        return ""
    return value.encode("utf-8", "backslashreplace").decode("utf-8")


class PublishResult(NamedTuple):
    """The outcome of :meth:`BabelQueue.publish_envelope`: ``(envelope, error)``.

    ``envelope`` is the envelope that was handed to the transport (``None`` when building or
    encoding it failed, so nothing was ever handed over); ``error`` is the exception that stopped
    the publish (``None`` on success). A failed transport publish therefore still yields the
    envelope that was attempted, which is what an observability wrapper needs.
    """

    envelope: Optional[Dict[str, Any]]
    error: Optional[Exception]


class BabelQueue:
    def __init__(
        self,
        broker_url: str = "memory://",
        *,
        transport: Optional[Transport] = None,
        queue: str = "default",
        on_unknown_urn: str = UnknownUrnStrategy.FAIL,
        max_attempts: int = 3,
        dead_letter: bool = False,
        dead_letter_queue: Optional[str] = None,
        dead_letter_suffix: Optional[str] = None,
        retry_backoff: float = 0.0,
        retry_backoff_multiplier: float = 1.0,
        retry_backoff_max: float = 0.0,
        retry_jitter: str = "none",
        unknown_urn_release_delay: float = 0.0,
        shutdown_timeout: float = 30.0,
        dead_letter_observer: Optional[DeadLetterObserver] = None,
    ) -> None:
        """
        ``retry_backoff`` / ``unknown_urn_release_delay`` are the seconds a released message
        stays invisible before redelivery on transports that release natively
        (:class:`~babelqueue.transport.Redeliverer`, e.g. SQS ``ChangeMessageVisibility``,
        Redis ``:delayed``); other transports re-publish immediately, as before. Both default to
        0 s (immediate redelivery); on SQS every release bumps ``ApproximateReceiveCount``, so pair
        ``max_attempts`` with a queue ``RedrivePolicy`` to bound poison-message loops.

        ``retry_backoff`` is the *base* of the worker-side retry backoff (ADR-0034 §9):
        ``d(n) = min(retry_backoff_max, retry_backoff * retry_backoff_multiplier ** (n - 1))``
        seconds, ``n`` being the new ``attempts`` value; ``retry_backoff_max`` of 0 means no cap
        and ``retry_jitter="full"`` draws ``uniform(0, d(n))``. The defaults (multiplier 1, max 0,
        jitter ``"none"``) keep the historical constant delay. Kafka does not apply it: its retry
        delay is the retry-topic tier.

        ``shutdown_timeout`` bounds how long a graceful shutdown waits for the in-flight handler
        before releasing its message. Keep it above your longest handler run: a released
        message is redelivered and its handler runs again, and on brokers that count
        deliveries (SQS ``ApproximateReceiveCount``) the release also consumes an attempt.

        ``dead_letter_observer`` (ADR-0039 section 5.1) is an optional callback
        :data:`~babelqueue.dead_letter.DeadLetterObserver` the runtime calls once per dead-letter it
        carried out itself, after the DLQ write (or the native dead-letter) is confirmed. A failed
        write, a native no-op and a broker-side dead-letter are not reported. An exception it
        raises is logged and never changes how the message is settled.
        """
        self.transport = transport if transport is not None else make_transport(broker_url)
        self.queue = queue
        self.on_unknown_urn = on_unknown_urn
        self.max_attempts = max_attempts
        self.dead_letter_enabled = bool(dead_letter)
        self.dead_letter_queue = dead_letter_queue
        #: ``None`` = not set: the transport's :class:`~babelqueue.transport.DeadLetterNamer` default
        #: (SQS: ``<queue>-dlq``) or else ``.dlq``. An explicit value is handed to the namer.
        self.dead_letter_suffix = dead_letter_suffix
        self.retry_backoff = float(retry_backoff)
        if retry_jitter not in RETRY_JITTERS:
            raise ValueError(f"retry_jitter must be one of {RETRY_JITTERS}, got {retry_jitter!r}")
        self.retry_backoff_multiplier = float(retry_backoff_multiplier)
        self.retry_backoff_max = float(retry_backoff_max)
        self.retry_jitter = retry_jitter
        self.unknown_urn_release_delay = float(unknown_urn_release_delay)
        self.shutdown_timeout = float(shutdown_timeout)
        self.dead_letter_observer = dead_letter_observer
        self._handlers: Dict[str, Handler] = {}
        self._stop = threading.Event()
        self._rewind_pause = 1.0  # seconds to wait before a rewound gated message is re-polled
        self._phase = _IDLE
        self._last_phase = _IDLE
        self._signalled = False
        self._deadline_hit = False
        self._deadline_timer: Optional[threading.Timer] = None
        self._deadline_lock = threading.Lock()

    # -- Produce ------------------------------------------------------------

    def publish(
        self,
        urn: str,
        data: Mapping[str, Any],
        *,
        queue: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> str:
        """Publish a message; returns its id (``meta.id``)."""
        return self._published_id(self.publish_envelope(urn, data, queue=queue, trace_id=trace_id))

    def publish_with_headers(
        self,
        urn: str,
        data: Mapping[str, Any],
        headers: Mapping[str, str],
        *,
        queue: Optional[str] = None,
        trace_id: Optional[str] = None,
    ) -> str:
        """Publish a message together with out-of-band transport ``headers``; returns its id.

        The headers ride **beside** the frozen envelope (GR-1) on the transport's per-message
        metadata channel — e.g. a W3C ``traceparent`` for cross-hop span linkage (ADR-0028) —
        never inside it. It is the produce-side counterpart of the headers the runtime surfaces
        to a handler via :func:`~babelqueue.headers.headers_from_context`.

        When the transport implements :class:`~babelqueue.transport.HeaderPublisher` and
        ``headers`` is non-empty, the headers are propagated; otherwise it transparently falls
        back to a plain :meth:`publish` (the headers are dropped — no error, no regression),
        exactly as :func:`~babelqueue.redrive.redrive` degrades. Passing empty headers is
        equivalent to :meth:`publish`, so callers need not branch on transport capability.
        """
        return self._published_id(
            self.publish_envelope(urn, data, queue=queue, trace_id=trace_id, headers=headers)
        )

    def publish_envelope(
        self,
        urn: str,
        data: Mapping[str, Any],
        *,
        queue: Optional[str] = None,
        trace_id: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
    ) -> PublishResult:
        """Publish like :meth:`publish` / :meth:`publish_with_headers`, but **return** the outcome
        instead of raising: a :class:`PublishResult` ``(envelope, error)`` pair.

        It is the one place that builds and sends the envelope. The two plain publish methods
        delegate to it and re-raise ``error``, so their behaviour is unchanged (an empty ``queue``
        resolves to :attr:`queue`, exactly as there). The difference is what a failure leaves
        behind:

        * ``make`` or ``encode`` failed (e.g. a blank URN, or ``data`` that is not JSON
          serializable): ``envelope`` is ``None``, because nothing was ever handed to the
          transport; ``error`` is the exception.
        * the transport failed: ``envelope`` is the envelope that was handed to it (``meta.id``,
          ``trace_id`` and ``meta.queue`` are readable), and ``error`` is the exception.
        * success: ``(envelope, None)``.

        ``headers`` are the out-of-band transport headers of :meth:`publish_with_headers`
        (empty or ``None`` means a plain publish). The observability wrapper
        :func:`babelqueue.otel.publish` uses it to read the produced identity on the failure path.
        Only ``Exception`` is captured; ``KeyboardInterrupt`` and friends propagate.
        """
        target = queue or self.queue
        try:
            envelope = EnvelopeCodec.make(urn, data, queue=target, trace_id=trace_id)
            body = EnvelopeCodec.encode(envelope)
        except Exception as exc:  # noqa: BLE001 - returned to the caller, which re-raises it
            return PublishResult(None, exc)
        try:
            if headers and isinstance(self.transport, HeaderPublisher):
                self.transport.publish_with_headers(target, body, dict(headers))
            else:
                self.transport.publish(target, body)
        except Exception as exc:  # noqa: BLE001 - returned to the caller, which re-raises it
            return PublishResult(envelope, exc)
        return PublishResult(envelope, None)

    @staticmethod
    def _published_id(result: PublishResult) -> str:
        if result.error is not None:
            raise result.error
        assert result.envelope is not None  # no error means the envelope was built and sent
        return result.envelope["meta"]["id"]

    # -- Register handlers --------------------------------------------------

    def handler(self, urn: str) -> Callable[[Handler], Handler]:
        """Decorator: register ``fn`` as the handler for ``urn``."""

        def decorator(fn: Handler) -> Handler:
            self._handlers[urn] = fn
            return fn

        return decorator

    def register(self, urn: str, fn: Handler) -> None:
        self._handlers[urn] = fn

    # -- Consume ------------------------------------------------------------

    def consume(
        self,
        queue: Optional[str] = None,
        *,
        max_messages: Optional[int] = None,
        timeout: float = 1.0,
        handle_signals: bool = True,
    ) -> int:
        """Consume messages until stopped (or ``max_messages`` processed).

        Returns the number of messages processed. With ``max_messages`` set, the
        loop stops once that many are handled or the queue drains within ``timeout``.

        Graceful shutdown: with ``handle_signals`` (the default) and when called on the main
        thread — Python only allows signal handlers there — SIGTERM and SIGINT are handled for
        the duration of the call (the previous handlers are restored afterwards). The first
        signal sets the stop flag: no new message is taken, the in-flight handler is allowed
        to finish and settle (ack/retry), and if it is still running after
        ``shutdown_timeout`` seconds it is interrupted and its message is released back to the
        broker unchanged. The transport is then closed. A second signal forces the exit by
        raising ``KeyboardInterrupt`` inside the handler (its message is released too), which
        the loop swallows as it always did. Off the main thread no handler is installed; call
        :meth:`stop` to end the loop.

        Delivery is at-least-once: a message is either acked or released, never dropped. A
        released message is redelivered and handled again — including, rarely, one whose
        handler had just returned when the ``shutdown_timeout`` deadline fired, before its ack.
        On SQS a release (shutdown included) counts as a delivery in ``ApproximateReceiveCount``
        and therefore advances ``attempts`` — keep ``shutdown_timeout`` above the handler time.
        """
        target = queue or self.queue
        self._warn_if_retries_cannot_redeliver()
        processed = 0
        self._signalled = False
        self._deadline_hit = False
        previous = self._install_signal_handlers() if handle_signals else {}
        inflight: Optional[ReceivedMessage] = None
        try:
            while not self._stop.is_set() and (max_messages is None or processed < max_messages):
                received = self.transport.pop(target, timeout=timeout)
                if received is None:
                    if max_messages is not None:
                        break
                    continue
                inflight = received
                self._last_phase = _IDLE
                if self._stop.is_set():
                    # Reserved after the stop was requested: hand it straight back.
                    inflight = None
                    self._release_unprocessed(received)
                    break
                try:
                    self.dispatch(received)
                except _ShutdownDeadline:
                    inflight = None
                    self._release_unprocessed(received)
                    break
                inflight = None
                processed += 1
        except KeyboardInterrupt:  # graceful Ctrl-C / forced shutdown
            # Release an interrupted message unless its settlement (ack/retry) had started —
            # then it is already (being) settled and releasing it would duplicate it.
            if inflight is not None and self._last_phase != _SETTLING:
                self._release_unprocessed(inflight)
        finally:
            self._cancel_deadline()
            self._restore_signal_handlers(previous)
            # Reset on exit, not on entry, so a stop() racing a consume() that is just
            # starting (e.g. on a worker thread) is honoured rather than wiped.
            self._stop.clear()
            if self._signalled:
                self.transport.close()
        return processed

    def stop(self) -> None:
        """Ask a running :meth:`consume` loop to stop after its in-flight message.

        Thread-safe; usable where no signal handler can be installed (e.g. a worker thread).
        A stop requested before :meth:`consume` gets going is honoured: the next ``consume``
        returns without taking a message (the flag is reset when ``consume`` returns).
        Unlike a signal-driven shutdown it does not close the transport.
        """
        self._stop.set()

    run = consume

    def dispatch(self, received: ReceivedMessage) -> None:
        """Route one reserved message to its handler and acknowledge it.

        The delivered message's out-of-band transport headers are surfaced onto the context for
        the span of this dispatch (:func:`~babelqueue.headers.headers_from_context`), so a handler
        or an optional wrapper (e.g. the ``otel`` module reading a W3C ``traceparent``, ADR-0028)
        can read metadata that travels beside the frozen envelope (GR-1).
        """
        with _headers_scope(received.headers), _replay_scope(
            bool(received.headers.get(HEADER_REPLAY_BYPASS))
        ):
            # A version-gated delivery is rejected without decoding its body (broker-bindings
            # §3.7/§4.7/§5.7/§6.7/§7.7): the raw body goes to the DLQ byte-identical, so there is
            # no envelope to read here.
            gated = received.route_urn.startswith(_UNSUPPORTED_SCHEMA_ROUTE_PREFIX)
            # A body that does not decode, or has no identity, is poison (ADR-0036 decisions 4 and
            # 6): never decoded leniently into an empty envelope, never handed to a handler and
            # never routed as an unknown URN. A delivery that carries an out-of-band routing URN is
            # exempt from the identity half of the rule only.
            #
            # Every delivery, whichever transport it came from, also needs a supported
            # ``meta.schema_version`` (error-handling.md section 7, message-envelope.md section 8
            # rule 2; the Rust and Go runtimes apply the same gate): a body with no ``meta``, or
            # whose version is missing, ``null`` or not 1, is poison. No handler runs for it and a
            # retry cannot change the verdict. A transport that already hands its poison over under
            # a poison route (Kafka, Redis) is not classified twice for the rest: only this version
            # half is still applied here to a delivery it let through.
            classifies = getattr(self.transport, "classifies_poison", False)
            poison_cause = None
            if gated:
                pass
            elif not classifies:
                poison_cause = EnvelopeCodec.poison_cause(
                    received.body,
                    require_identity=not received.route_urn,
                    require_schema_version=True,
                )
            elif received.route_urn != NON_NUMERIC_ATTEMPTS_ROUTE:
                version_cause = EnvelopeCodec.poison_cause(
                    received.body, require_identity=False, require_schema_version=True
                )
                if version_cause is not None:
                    # The transport judged the record deliverable (Kafka checks only the
                    # ``bq-schema-version`` header, not the body's own member). It takes the same
                    # poison route a record the transport classified itself would have (broker-bindings
                    # section 6.5): the runtime dead-letters it raw-wrapped, drops it on DELETE or
                    # retries it through the bounded FAIL path.
                    received = replace(
                        received,
                        route_urn=PoisonRoute(
                            _UNSUPPORTED_SCHEMA_ROUTE_PREFIX + "poison",
                            received.queue,
                            received.queue,
                            self._poison_attempts(received),
                            version_cause,
                        ),
                    )
                    gated = True
            envelope = (
                {}
                if gated or poison_cause is not None
                else EnvelopeCodec.decode_lenient(received.body)
            )
            urn = str(envelope.get("job") or envelope.get("urn") or "")
            if received.route_urn and envelope:
                # Transport-supplied routing override; body untouched. Only for a body that
                # decodes: an undecodable one (decode() yields {}) stays on the poison path.
                urn = received.route_urn
            handler = (
                self._handlers.get(urn) if urn and poison_cause is None else None
            )

            try:
                if poison_cause is not None:
                    self._phase = _SETTLING
                    self._route_body_poison(received, poison_cause)
                    return
                if handler is None:
                    self._phase = _SETTLING
                    self._route_unknown(urn, received, envelope)
                    return
                self._phase = _HANDLING
                self._invoke(handler, envelope)  # flips the phase to _SETTLING on return
                self._phase = _SETTLING
            except Exception as exc:  # noqa: BLE001 - one bad message must not kill the loop
                self._phase = _SETTLING
                if poison_cause is not None or received.route_urn.startswith(
                    _UNSUPPORTED_SCHEMA_ROUTE_PREFIX
                ):
                    # A version-gated or poison delivery never takes the generic retry path, even
                    # when its dead-letter write fails: a retry re-publish may rebuild the version
                    # header from the (valid) body and walk the message past the gate into a
                    # handler, and a poison body has no envelope to retry. It is left unacked; the
                    # broker (or a rewind, for cumulative-offset brokers such as Kafka) brings it
                    # back and the same decision is taken again.
                    logger.error(
                        "Dead-lettering a version-gated or poison message (route %r) on queue %r "
                        "failed; it was NOT retried or acknowledged; it will come back and the "
                        "dead-letter write will be retried.",
                        received.route_urn,
                        received.queue,
                        exc_info=exc,
                    )
                    if received.route_urn.startswith(_UNSUPPORTED_SCHEMA_ROUTE_PREFIX):
                        self._abandon_unsettled(received)
                    else:
                        self._rewind_unsettled(received)
                    return
                self._retry_or_dead_letter(received, envelope, exc)
            else:
                # Outside the handler's try: a failed ack is not a handler failure, so it must
                # never send an already-processed message down the retry/release path.
                self._ack_settled(received)
            finally:
                self._last_phase = self._phase
                self._phase = _IDLE

    # -- Internals ----------------------------------------------------------

    def _install_signal_handlers(self) -> Dict[int, Any]:
        """Install the graceful-shutdown handlers; returns the ones they replaced."""
        if threading.current_thread() is not threading.main_thread():
            return {}
        previous: Dict[int, Any] = {}
        for signum in SHUTDOWN_SIGNALS:
            try:
                previous[signum] = signal.signal(signum, self._on_shutdown_signal)
            except (ValueError, OSError):  # pragma: no cover - unsupported on this platform
                continue
        return previous

    @staticmethod
    def _restore_signal_handlers(previous: Dict[int, Any]) -> None:
        for signum, handler in previous.items():
            try:
                signal.signal(signum, handler if handler is not None else signal.SIG_DFL)
            except (ValueError, OSError):  # pragma: no cover - defensive
                continue

    def _on_shutdown_signal(self, signum: int, frame: Optional[FrameType]) -> None:
        if self._deadline_hit:
            # Delivered by the deadline timer: interrupt a still-running handler.
            if self._phase == _HANDLING:
                raise _ShutdownDeadline()
            return
        if self._stop.is_set() and self._signalled:
            # Second signal: force the exit unless a settlement is mid-flight (it is short and
            # the loop exits right after it anyway).
            if self._phase != _SETTLING:
                raise KeyboardInterrupt
            return
        self._signalled = True
        self._stop.set()
        if self._phase != _HANDLING:
            return
        if self.shutdown_timeout <= 0:
            raise _ShutdownDeadline()
        self._start_deadline()

    def _start_deadline(self) -> None:
        main_ident = threading.main_thread().ident

        def expire() -> None:
            # Under the lock so the interrupt is never sent after consume() has cancelled the
            # deadline and is about to restore the previous (possibly default) handlers.
            with self._deadline_lock:
                if self._deadline_timer is not timer:
                    return
                self._deadline_hit = True
                kill = getattr(signal, "pthread_kill", None)
                if kill is not None and main_ident is not None and SHUTDOWN_SIGNALS:
                    kill(main_ident, SHUTDOWN_SIGNALS[0])
                else:  # pragma: no cover - platforms without pthread_kill (Windows)
                    import _thread

                    _thread.interrupt_main()

        timer = threading.Timer(self.shutdown_timeout, expire)
        timer.daemon = True
        with self._deadline_lock:
            self._deadline_timer = timer
        timer.start()

    def _cancel_deadline(self) -> None:
        with self._deadline_lock:
            timer, self._deadline_timer = self._deadline_timer, None
        if timer is not None:
            timer.cancel()

    def _retry_delay(self, attempts: int) -> float:
        """Seconds to hold a failed message before redelivery; ``attempts`` is the new count.

        With no backoff configured (``retry_backoff`` of 0) a transport may name its own default wait
        through a ``default_retry_delay`` attribute: the legacy Redis layout, which has no delayed set,
        holds a failed message for its ``retry_after`` lease instead of putting it straight back on the
        ready list (ADR-0044, owner decision 2026-12-05)."""
        if self.retry_backoff <= 0:
            default = getattr(self.transport, "default_retry_delay", 0.0)
            if isinstance(default, (int, float)) and default > 0:
                return float(default)
        return retry_delay(
            attempts,
            self.retry_backoff,
            self.retry_backoff_multiplier,
            self.retry_backoff_max,
            self.retry_jitter,
        )

    def _release(self, received: ReceivedMessage, body: str, delay: float) -> None:
        """Give ``received`` back to the broker for redelivery.

        A :class:`~babelqueue.transport.Redeliverer` transport releases natively (e.g. SQS
        ``ChangeMessageVisibility(VisibilityTimeout=delay)``); otherwise ``body`` is
        re-published and the original acknowledged, immediately (the historical behaviour).
        """
        if isinstance(self.transport, Redeliverer):
            self.transport.redeliver(received, body, delay)
            return
        self._publish_for(received, received.queue, _without_forbidden_keys(body))
        self._ack_settled(received)

    def _publish_for(self, received: ReceivedMessage, queue: str, body: str) -> None:
        """Publish ``body`` to ``queue`` on behalf of ``received`` (a retry / release re-publish
        or its dead-letter record). Keeps the routing URN the broker property carried on this
        delivery when the transport can pin it (:class:`RoutedPublisher`), so a property/body
        mismatch does not flip to the body URN on the next attempt or in the DLQ."""
        publish_keeping_route(self.transport, queue, body, received.route_urn, received.key)

    def _write_dead_letter(
        self,
        received: ReceivedMessage,
        queue: str,
        body: str,
        *,
        source_queue: Optional[str] = None,
        reason: str = "",
    ) -> None:
        """Write the dead-letter record ``body`` to ``queue`` and settle ``received``.

        A :class:`~babelqueue.transport.DeadLetterWriter` transport does both as one guarded step
        (a failed write propagates, never acks); otherwise publish, then acknowledge.

        The single chokepoint of every BabelQueue DLQ write (ADR-0039 section 5.2): once the write
        is confirmed the dead-letter observer is told (``source_queue`` defaults to the queue
        ``received`` came from, ``reason`` is empty for a raw body). A failed write raises before
        that, so the observer is never called for it."""
        if isinstance(self.transport, DeadLetterWriter):
            self.transport.dead_letter(received, queue, body)
        else:
            self._publish_for(received, queue, body)
            self._ack_settled(received)
        self._notify_dead_letter(source_queue or received.queue, queue, reason)

    def _notify_dead_letter(self, queue: str, dead_letter_queue: str, reason: str) -> None:
        """Tell :attr:`dead_letter_observer` about a confirmed dead-letter. A raising observer is
        logged and swallowed: it must never change the settle outcome (ADR-0039 section 5.1)."""
        observer = self.dead_letter_observer
        if observer is None:
            return
        try:
            observer(DeadLetterEvent(queue=queue, dead_letter_queue=dead_letter_queue, reason=reason))
        except Exception:  # noqa: BLE001 - an observer must never affect settlement
            logger.error(
                "The dead-letter observer failed for a message from queue %r; the dead-letter "
                "itself was already settled and is unaffected.",
                queue,
                exc_info=True,
            )

    def _terminal_drop(
        self,
        received: ReceivedMessage,
        reason: str,
        envelope: Optional[Mapping[str, Any]] = None,
        attempts: Optional[int] = None,
        detail: str = "",
    ) -> None:
        """End a message the SDK itself finishes without handling it or keeping it anywhere (the DLQ
        is off or has no target): write the one warning of ADR-0044 decision 2, then acknowledge it.

        ``reason`` is ``exhausted`` | ``unknown_urn`` | ``dead_letter_disabled``. The record carries
        ``reason``, ``meta_id``, ``trace_id``, ``queue`` and ``attempts`` both as ``key=value`` pairs in
        the message and as ``extra`` fields; ``meta_id`` / ``trace_id`` come from ``envelope`` or else
        from the delivered body (empty when it is not an envelope) and ``attempts`` is left empty when
        it is not known. An explicit ``on_unknown_urn=delete`` does not come through here."""
        meta_id, trace_id = self._drop_identity(received, envelope)
        attempts_text = "" if attempts is None else str(attempts)
        queue = _log_text(received.queue)
        logger.warning(
            "Terminal drop: reason=%s meta_id=%s trace_id=%s queue=%s attempts=%s%s",
            reason, meta_id, trace_id, queue, attempts_text, (" -- " + detail) if detail else "",
            extra={
                "reason": reason,
                "meta_id": meta_id,
                "trace_id": trace_id,
                "queue": queue,
                "attempts": attempts_text,
            },
        )
        self._ack_settled(received)

    @staticmethod
    def _drop_identity(
        received: ReceivedMessage, envelope: Optional[Mapping[str, Any]]
    ) -> Tuple[str, str]:
        """``(meta.id, trace_id)`` of a dropped message: from the decoded ``envelope`` when it has them,
        else from the delivered body when that is a JSON object; empty strings otherwise."""
        meta_id = trace_id = ""
        sources = [envelope] if envelope else []
        sources.append(_read_object(received.body))
        for source in sources:
            meta = source.get("meta") if isinstance(source, Mapping) else None
            if not meta_id and isinstance(meta, Mapping):
                meta_id = _log_text(meta.get("id"))
            if not trace_id and isinstance(source, Mapping):
                trace_id = _log_text(source.get("trace_id"))
        return meta_id, trace_id

    def _ack_settled(self, received: ReceivedMessage) -> None:
        """Acknowledge a message whose outcome is already final (handled, dead-lettered,
        re-published, dropped or deleted by the unknown-URN strategy).

        A broker failure here (e.g. SQS ``DeleteMessage``) is **not** a handler failure: it is
        logged on :data:`logger` as an ack failure and the message is *not* released — releasing
        it (on SQS at a 0 s default backoff) would redeliver an already-processed message at once.
        The broker redelivers it on its own (SQS: when the visibility timeout expires), so delivery
        stays at-least-once; dedupe on ``meta.id`` (:mod:`babelqueue.idempotency`) if the side
        effect must not repeat. Never stops the consume loop.
        """
        try:
            self.transport.ack(received)
        except Exception:  # noqa: BLE001 - reported distinctly, never retried as a handler failure
            logger.error(
                "Failed to acknowledge a processed message on queue %r; it was NOT released and "
                "will be redelivered by the broker (SQS: after its visibility timeout).",
                received.queue,
                exc_info=True,
            )

    def _settle_native(self, received: ReceivedMessage, reason: str, description: str) -> bool:
        """Hand ``received`` to the transport's :class:`~babelqueue.transport.NativeSettler`
        capability and report whether it did: ``False`` means the transport has none and the caller
        keeps its previous settle. The event is logged and never retried by the SDK; a failing call
        is logged too and leaves the message unacknowledged (the broker redelivers it).

        A transport that also implements :class:`~babelqueue.dead_letter.NativeDeadLetterSettler`
        is settled through that variant instead, and the dead-letter observer is told only when it
        returns ``True`` (a native dead-letter the SDK carried out, ADR-0039 section 5.1)."""
        transport = self.transport
        if not isinstance(transport, (NativeDeadLetterSettler, NativeSettler)):
            return False
        logger.warning(
            "Left to the broker's native mechanism (not acknowledged, not retried): queue %r, "
            "route %r, reason %s.",
            received.queue, received.route_urn, reason,
        )
        try:
            if isinstance(transport, NativeDeadLetterSettler):
                # The optional variant (ADR-0039 section 5.1) says whether the broker really
                # dead-lettered the message: only a literal ``True`` is a dead-letter the SDK
                # carried out (an abandon, or the SQS-style no-op, is not).
                if transport.settle_native_dead_letter(received, reason, description) is True:
                    self._notify_dead_letter(received.queue, "", "")
            else:
                transport.settle_native(received, reason, description)
        except Exception:  # noqa: BLE001 - reported, never kills the loop
            logger.error(
                "Native settle of a message on queue %r failed; it stays unacknowledged and will "
                "be redelivered by the broker.",
                received.queue,
                exc_info=True,
            )
        return True

    def _abandon_unsettled(self, received: ReceivedMessage) -> None:
        """A version-gated delivery whose dead-letter write failed: a :class:`Rewinder` transport is
        rewound (:meth:`_rewind_unsettled`); an :class:`~babelqueue.transport.Abandoner` transport
        (Azure Service Bus) abandons its lock so the broker redelivers it at once, after the same
        short pause. Any other transport leaves it to its lock or visibility timeout."""
        if isinstance(self.transport, Rewinder) or not isinstance(self.transport, Abandoner):
            self._rewind_unsettled(received)
            return
        try:
            self.transport.abandon(received)
        except Exception:  # noqa: BLE001 - reported, never kills the loop
            logger.error(
                "Failed to abandon an unsettled version-gated message (route %r) on queue %r.",
                received.route_urn,
                received.queue,
                exc_info=True,
            )
            return
        self._stop.wait(self._rewind_pause)

    def _rewind_unsettled(self, received: ReceivedMessage) -> None:
        """Make a deliberately unsettled message come back (cumulative-offset brokers such as Kafka
        would otherwise lose it when a later record on the partition is committed), after a short
        pause so an unavailable DLQ is not hammered in a hot loop."""
        if not isinstance(self.transport, Rewinder):
            return
        try:
            self.transport.rewind(received)
        except Exception:  # noqa: BLE001 - reported, never kills the loop
            logger.error(
                "Failed to rewind an unsettled message (route %r) on queue %r.",
                received.route_urn,
                received.queue,
                exc_info=True,
            )
            return
        self._stop.wait(self._rewind_pause)

    def _leave_republish_unsettled(self, received: ReceivedMessage, exc: BaseException) -> None:
        """A retry release / re-publish failed (e.g. a Kafka transport without retry tiers, or a
        broker write error): acknowledging the message would lose it, so it is logged and left
        **unsettled** -- never acked, never committed -- and the consume loop carries on (Go
        ``leaveRepublishUnsettled``). A :class:`~babelqueue.transport.Rewinder` transport (Kafka)
        seeks back to the record and the loop pauses ``_rewind_pause`` seconds first so a broker
        that stays unavailable is not hammered in a hot loop; any other transport redelivers the
        message when its reservation or visibility timeout lapses."""
        logger.error(
            "Re-publishing a message for retry on queue %r (route %r) failed; it was NOT "
            "acknowledged and will be redelivered.",
            received.queue,
            received.route_urn,
            exc_info=exc,
        )
        self._rewind_unsettled(received)

    def _release_unprocessed(self, received: ReceivedMessage) -> None:
        """Release a message whose handler never completed (shutdown): unchanged body
        (normalised only if it carries a forbidden key or a ``urn`` alias), no backoff, and the
        runtime adds no ``attempts`` increment. A broker that counts
        deliveries still counts it: on SQS the release bumps ``ApproximateReceiveCount``, so the
        redelivered envelope reads one more attempt (and a ``RedrivePolicy`` sees it too).

        A :class:`~babelqueue.transport.Rewinder` transport (Kafka) is rewound instead: its record
        was never committed, so seeking back redelivers it untouched, with no retry-tier hop and
        no attempt counted."""
        if isinstance(self.transport, Rewinder):
            try:
                self.transport.rewind(received)
            except Exception:  # noqa: BLE001 - reported, shutdown goes on
                logger.error(
                    "Failed to rewind an unprocessed message on queue %r at shutdown.",
                    received.queue,
                    exc_info=True,
                )
            return
        self._release(received, received.body, 0.0)

    def _invoke(self, handler: Handler, envelope: Mapping[str, Any]) -> None:
        data = dict(envelope.get("data") or {})
        meta = dict(envelope.get("meta") or {})
        if _handler_wants_envelope(handler):
            handler(data, meta, dict(envelope))
        else:
            handler(data, meta)
        # As early as possible after the handler returns: narrows (cannot fully close) the
        # window in which a shutdown deadline would release an already-handled message.
        self._phase = _SETTLING

    def _warn_if_retries_cannot_redeliver(self) -> None:
        """Warn at start-up how a failing handler is retried on Kafka without tiers.

        A tierless :class:`~babelqueue.kafka_transport.KafkaTransport` has no tier to republish a
        retry to, so the runtime redelivers the record in place (uncommitted, rewound after a
        pause) and counts the deliveries per offset; at ``max_attempts`` it is written to the DLQ
        and committed, or committed and dropped with a terminal-drop warning when there is no DLQ.
        It is a warning, not a start-up error: nothing is wrong until a handler fails.
        """
        if self._retries_in_place() and self.max_attempts > 1:
            logger.warning(
                "The Kafka transport has no retry tiers: a failing handler (max_attempts=%d) is "
                "redelivered in place -- the record stays uncommitted, is re-read after a pause and "
                "counted per offset in this process -- and once it reaches max_attempts it is %s. "
                "Configure retry_tiers_ms to retry through the tiers instead.",
                self.max_attempts,
                "written to the dead-letter topic and committed" if self.dead_letter_enabled
                else "committed and dropped with a terminal-drop warning (reason=exhausted); "
                "enable dead_letter to keep it in <topic>.dlq",
            )

    def _route_unknown(self, urn: str, received: ReceivedMessage, envelope: Mapping[str, Any]) -> None:
        strategy = self.on_unknown_urn
        # A Kafka poison record (§6.5: not valid UTF-8 / not a decodable body) is not an unknown URN: it
        # never decoded into an envelope, so the URN part of ``on_unknown_urn`` has no say. It takes
        # the Go reference's ``routePoison`` order, which is checked before the generic DELETE
        # branch: DELETE drops it; with the DLQ on (``dead_letter`` or the DEAD_LETTER strategy) it
        # is dead-lettered (wrapped, reason ``poison``) and committed; with the DLQ off it takes the
        # bounded FAIL path (retry through the tiers up to ``max_attempts``, then drop), never an
        # unconditional DLQ write. Other transports' version-gated deliveries keep their order below.
        # The Redis (Laravel layout) poison reservation (ADR-0033 A1: a body that does not decode as
        # an envelope) is a different, unconditional case: it is dead-lettered as an ADR-0035 poison
        # record (broker-bindings §1.1 / §1.3), and
        # ``on_unknown_urn=DELETE`` must not silently discard it. Only that one route is lifted
        # ahead of DELETE; the generic version-gated prefix below keeps its order.
        if isinstance(received.route_urn, PoisonRoute):
            self._route_poison(received)
            return
        if received.route_urn == NON_NUMERIC_ATTEMPTS_ROUTE:
            # broker-bindings §1.1 / ADR-0033: the DLQ write is an unconditional MUST, so it does
            # not depend on ``dead_letter_enabled`` (Go ``settleTransportPoison`` does the same).
            self._settle_transport_poison(received)
            return
        if strategy == UnknownUrnStrategy.DELETE:
            self._ack_settled(received)
            return
        # A transport's version-gated delivery (unsupported ``bq-schema-version``) can never gain
        # a handler and must not be retried: a retry re-publishes through paths that may rebuild
        # the version header from the (valid) body, or never advance the attempt counter, so the
        # gate would be bypassed or the message would loop. It goes straight to the DLQ (or is
        # dropped when no DLQ is configured).
        if received.route_urn.startswith(_UNSUPPORTED_SCHEMA_ROUTE_PREFIX):
            self._settle_version_gated(received)
            return
        # An undecodable body or a body naming no URN can never gain a handler either, so
        # releasing it unchanged would redeliver it forever. It takes the bounded FAIL path
        # instead (retry up to max_attempts, then dead-letter or drop); only a genuinely unknown
        # URN keeps the verbatim release.
        if strategy == UnknownUrnStrategy.RELEASE and urn:
            try:
                self._release(received, received.body, self.unknown_urn_release_delay)
            except Exception as release_exc:  # noqa: BLE001 - a failed release must not stop the worker
                # Go ``routeUnknown``: the release failed (e.g. a Kafka transport without retry
                # tiers), so acknowledging would lose the message. Left unsettled, loop survives.
                self._leave_republish_unsettled(received, release_exc)
            return
        if strategy == UnknownUrnStrategy.DEAD_LETTER:
            if not self.dead_letter_enabled:
                # ADR-0044 decision 4: the strategy never writes a record while dead-lettering is off,
                # whatever it used to do. It is a terminal drop, not a quiet one.
                self._terminal_drop(
                    received, "dead_letter_disabled", envelope, _counted_attempts(envelope),
                    "no handler is mapped for URN [%s], on_unknown_urn=dead_letter and dead-lettering "
                    "is off" % _log_text(urn),
                )
                return
            self._dead_letter(received, dict(envelope), "unknown_urn", None)
            return
        # FAIL (and RELEASE of a poison message) — surfaced through the retry/dead-letter path
        # (never kills the loop).
        raise UnknownUrnError(f"No handler mapped for URN [{urn or '(empty)'}].")

    def _route_poison(self, received: ReceivedMessage) -> None:
        """Settle a Kafka poison delivery the way Go ``routePoison`` does.

        DELETE drops it. With the DLQ on (``dead_letter`` or the DEAD_LETTER strategy) it is written
        to the DLQ wrapped (``reason: poison``). With the DLQ off it takes the bounded FAIL path:
        retried through the transport's tiers until ``max_attempts``, then dropped. The attempt
        count comes from the record (``bq-attempts``), because a poison delivery has no decoded
        envelope; the retry body is a bare ``{"attempts": N}`` that stays poison on redelivery.
        Called from the dispatch ``try``: a failed DLQ write propagates and is rewound there."""
        route = received.route_urn
        if self.on_unknown_urn == UnknownUrnStrategy.DELETE:
            self._ack_settled(received)
            return
        if self.dead_letter_enabled:
            self._settle_version_gated(received, always=True, reason="poison")
            return
        # The record's own ``bq-attempts``; the counted value of a drop is that + 1 (ADR-0036 decision 8).
        attempts = int(getattr(route, "attempts", 0) or 0)
        if self.on_unknown_urn == UnknownUrnStrategy.DEAD_LETTER:
            # ADR-0044 decision 4: the strategy never writes while dead-lettering is off.
            self._terminal_drop(
                received, "dead_letter_disabled", attempts=attempts + 1,
                detail="a poison record, on_unknown_urn=dead_letter and dead-lettering is off",
            )
            return
        if self._retry_tiers_unavailable():
            # broker-bindings §6.5 / ADR-0036 decision 5: no retry tier, no dead-lettering and not
            # ``delete`` degrades to ``delete``. The bounded retry of a poison record needs a tier
            # and would raise, leaving the record uncommitted with ``bq-attempts`` never advancing,
            # so the partition would block. Commit, drop, and say so (a terminal drop, ADR-0044).
            self._terminal_drop(
                received, "dead_letter_disabled", attempts=attempts + 1,
                detail="a poison record (route %r): the Kafka transport has no retry tiers and "
                "dead-lettering is off, so it can be neither retried nor dead-lettered "
                "(broker-bindings section 6.5, degrade-to-delete); the offset was committed"
                % _log_text(str(route)),
            )
            return
        self._retry_or_dead_letter(
            received,
            {"attempts": attempts},
            _PoisonRetryError("The record is poison: it carries no decodable envelope."),
        )

    def _route_body_poison(self, received: ReceivedMessage, cause: str) -> None:
        """Settle a body that does not decode into an envelope, or has no identity, on SQS, AMQP,
        Pulsar, Azure Service Bus, Artemis, the memory transport and any other transport that does
        not classify poison itself (ADR-0036 decisions 2, 4 and 6; Go ``routePoison``).

        The body is never handed to a handler and never takes the unknown-URN strategies:

        * ``on_unknown_urn=DELETE`` drops it (acknowledged and logged);
        * with the DLQ on (``dead_letter`` or the DEAD_LETTER strategy) it is written to the DLQ as
          the ADR-0035 record with ``reason: "poison"`` (original body preserved) and acknowledged
          after the write, with no retry;
        * with the DLQ off, on a transport with a native mechanism (SQS, Azure Service Bus: the
          :class:`~babelqueue.transport.NativeSettler` capability) it is settled natively on the first
          delivery -- not acknowledged, not re-published, not retried, body unchanged (ADR-0037
          decision 2);
        * with the DLQ off on any other transport it takes the bounded FAIL path (``RELEASE`` is
          replaced by it, a poison body would otherwise be released forever): re-published with
          ``attempts + 1`` up to ``max_attempts``, then dropped. The count is the larger of the
          transport's own delivery count and the ``attempts`` of the bare body a previous retry left
          behind.

        A failed DLQ write propagates: :meth:`dispatch` leaves the delivery unacknowledged."""
        if self.on_unknown_urn == UnknownUrnStrategy.DELETE:
            logger.warning(
                "Dropping a poison message on queue %r (on_unknown_urn=delete): %s.",
                received.queue, cause,
            )
            self._ack_settled(received)
            return
        attempts = self._poison_attempts(received)
        if self.dead_letter_enabled:
            self._settle_transport_poison(received, cause, attempts)
            return
        # DLQ off, strategy not delete: a transport with a native mechanism (SQS, Azure Service Bus)
        # settles the poison body natively on the first delivery (ADR-0037 decision 2, "Go and
        # Python"), the ``dead_letter`` strategy included (ADR-0044 decision 4: nothing is written),
        # instead of the bounded retry or the terminal drop below.
        if self._settle_native(received, "poison", "the body does not decode into a valid envelope: " + cause):
            return
        if self.on_unknown_urn == UnknownUrnStrategy.DEAD_LETTER:
            # ADR-0044 decision 4: the strategy never writes while dead-lettering is off.
            self._terminal_drop(
                received, "dead_letter_disabled", attempts=attempts + 1,
                detail="a poison body (%s), on_unknown_urn=dead_letter and dead-lettering is off"
                % _log_text(cause),
            )
            return
        self._retry_or_dead_letter(
            received,
            {"attempts": attempts},
            _PoisonRetryError("The message is poison: " + cause),
        )

    @staticmethod
    def _poison_attempts(received: ReceivedMessage) -> int:
        """Deliveries a poison body has already had: the larger of the transport's own count and
        the integer ``attempts`` of the body (a bare ``{"attempts": N}`` left by a retry)."""
        body_attempts = _read_object(received.body).get("attempts")
        if isinstance(body_attempts, bool) or not isinstance(body_attempts, int):
            body_attempts = 0
        return max(int(received.native_attempts or 0), body_attempts, 0)

    def _retries_in_place(self) -> bool:
        """Whether a failed delivery is retried in place and counted in this process: a transport with no
        tier to retry through (Kafka without ``retry_tiers_ms``) that can count deliveries. It does not
        matter whether dead-lettering is on: the DLQ only decides how the bound ends (a DLQ write, or a
        logged terminal drop), never whether the first failure is written or stalls the partition."""
        return self._retry_tiers_unavailable() and isinstance(self.transport, InPlaceRetrier)

    def _retry_tiers_unavailable(self) -> bool:
        """Whether the transport is a Kafka transport with no retry tiers configured."""
        tiers = getattr(self.transport, "retry_tiers_ms", None)
        return isinstance(tiers, list) and not tiers and isinstance(self.transport, Redeliverer)

    def _settle_transport_poison(
        self, received: ReceivedMessage, cause: Optional[str] = None, attempts: int = 0
    ) -> None:
        """Dead-letter a poison delivery (broker-bindings §1.1 / §1.3, ADR-0033, ADR-0035): a Redis
        poison reservation (unconditional) or, via :meth:`_route_body_poison`, a poison body of any
        other transport (``cause`` and ``attempts`` are then known).

        The DLQ write is an unconditional MUST, so it ignores ``dead_letter_enabled``. The record
        follows ADR-0035 like every other poison record: a strict JSON object body is spliced byte
        for byte with a ``dead_letter`` member (``reason: "poison"``), anything else is carried as
        ``raw`` (base64 plus ``raw_encoding`` when it is not valid UTF-8, never U+FFFD). A failed
        DLQ write propagates: the delivery stays reserved (see :meth:`dispatch`), never dropped."""
        block = dead_letter.annotate(
            {},
            "poison",
            received.queue,
            attempts,
            error="Undecodable BabelQueue body" + (": " + cause if cause else ""),
            exception=BabelQueueError.__name__,
        )["dead_letter"]
        self._write_dead_letter(
            received,
            self._dead_letter_target(received),
            build_poison_record(received.body, block),
            reason="poison",
        )

    def _dead_letter_target(self, received: ReceivedMessage) -> str:
        """The queue a dead-lettered delivery is written to: the configured ``dead_letter_queue``, else
        the transport's :class:`~babelqueue.transport.DeadLetterNamer` name (SQS: ``<queue>-dlq``, FIFO
        ``<queue>-dlq.fifo``, an explicit ``dead_letter_suffix`` placed before ``.fifo``; ADR-0037
        decision 7), else ``<queue><dead_letter_suffix>`` (default ``.dlq``)."""
        if self.dead_letter_queue:
            return self.dead_letter_queue
        if isinstance(self.transport, DeadLetterNamer):
            return self.transport.dead_letter_queue_name(received.queue, self.dead_letter_suffix)
        return received.queue + (".dlq" if self.dead_letter_suffix is None else self.dead_letter_suffix)

    def _settle_version_gated(
        self, received: ReceivedMessage, always: bool = False, reason: str = ""
    ) -> None:
        """Dead-letter a version-gated delivery directly (no retry). With no DLQ set it is left to the
        transport's native mechanism when the transport has the :class:`~babelqueue.transport.NativeSettler`
        capability (SQS, Azure Service Bus; ADR-0037 decision 1 rule 3) and dropped otherwise.

        ``reason`` is what the dead-letter observer is told (``""`` for a raw version-gated body;
        ``"poison"`` for a Kafka poison record, whose DLQ record the transport wraps with that reason).

        ``always`` writes the DLQ record in every configuration, ignoring ``dead_letter_enabled``.
        A Kafka poison record reaches it with the DLQ already on (:meth:`_route_poison`). The Redis
        poison reservation does not come through here: it has its own ADR-0035 record
        (:meth:`_settle_transport_poison`).

        The gate rejects the message *without decoding it*, so the DLQ record is the incoming raw
        body, byte-identical, with no ``dead_letter`` block (matching the Java, .NET and Node
        SDKs). A failed DLQ write propagates: the delivery is left unacknowledged and handed back
        (see :meth:`dispatch`), never retried.
        """
        if always or self.dead_letter_enabled:
            self._write_dead_letter(
                received, self._dead_letter_target(received), received.body, reason=reason
            )
            return
        # No DLQ to hold it (broker-bindings §5.7 rule 3), the ``dead_letter`` strategy included: with
        # dead-lettering off nothing is ever written (ADR-0044 decision 4). A transport with a native
        # mechanism (SQS, Azure Service Bus) leaves it to that mechanism instead of dropping it
        # (ADR-0037 decision 1).
        if self._settle_native(
            received,
            "unsupported schema version",
            "the message declares a schema version this consumer does not support",
        ):
            return
        # Any other transport: the drop is deliberate, but it must not be silent (ADR-0044).
        self._terminal_drop(
            received, "dead_letter_disabled",
            detail="an undeliverable message (route %r, %d body characters): it can never be handled "
            "and no dead-letter queue is configured" % (_log_text(str(received.route_urn)), len(received.body)),
        )

    def _retry_or_dead_letter(
        self, received: ReceivedMessage, envelope: Dict[str, Any], exc: BaseException
    ) -> None:
        attempts = int(envelope.get("attempts", 0)) + 1
        envelope["attempts"] = attempts

        if self._retries_in_place():
            # Kafka with no retry tiers (broker-bindings 6.5 "No tiers: bounded retry in place", ADR-0044
            # decision 3): there is nowhere to republish to, and raising would stall the partition
            # for ever. Redeliver the record in place and count the deliveries in this process; at the
            # handler-failure cap write it to the DLQ and commit it, or with no DLQ commit it and write
            # the ``exhausted`` / ``unknown_urn`` drop warning. The first failure writes nothing.
            transport = self.transport
            assert isinstance(transport, InPlaceRetrier)
            attempts = max(attempts, transport.count_in_place_delivery(received))
            envelope["attempts"] = attempts  # the DLQ record reports the in-place count too
            if attempts < self.max_attempts:
                logger.info(
                    "Redelivering a failed message in place on queue %r (delivery %d of %d): the Kafka "
                    "transport has no retry tiers.",
                    received.queue, attempts, self.max_attempts,
                )
                self._rewind_unsettled(received)
                return
        elif attempts < self.max_attempts:
            try:
                self._release(received, EnvelopeCodec.encode(envelope), self._retry_delay(attempts))
            except Exception as release_exc:  # noqa: BLE001 - a failed release must not stop the worker
                self._leave_republish_unsettled(received, release_exc)
            return

        if self.dead_letter_enabled:
            reason = "unknown_urn" if isinstance(exc, UnknownUrnError) else "failed"
            self._dead_letter(received, envelope, reason, exc)  # a failed write raises: the count stays
            self._forget_in_place(received)
            return

        # Retries exhausted, no DLQ configured: a terminal drop (ack so it leaves the queue), loudly
        # (ADR-0044). An unknown URN that used up its attempts says so; a handler failure, or a poison
        # body on the bounded path, is "exhausted".
        reason = (
            "unknown_urn"
            if isinstance(exc, UnknownUrnError) and not isinstance(exc, _PoisonRetryError)
            else "exhausted"
        )
        # A transport whose broker owns the terminal decision (SQS: ``RedrivePolicy``; Azure Service Bus:
        # ``MaxDeliveryCount``) is not dropped from: with the DLQ off the delivery is left to that
        # mechanism, not deleted or completed, and this is not a terminal drop (ADR-0044 decision 5;
        # broker-bindings 3.5 / 4.5: ``fail`` does not delete, retry exhaustion stays native).
        if self._leave_to_broker(
            received, reason,
            "retries are exhausted after %d attempts and no dead-letter queue is configured" % attempts,
        ):
            return
        self._terminal_drop(
            received, reason, envelope, attempts,
            "retries are exhausted after %d attempts and no dead-letter queue is configured" % attempts,
        )
        self._forget_in_place(received)

    def _forget_in_place(self, received: ReceivedMessage) -> None:
        """Drop the in-place delivery count of a record that was settled for good (a no-op elsewhere)."""
        if isinstance(self.transport, InPlaceRetrier):
            self.transport.forget_in_place_delivery(received)

    def _leave_to_broker(self, received: ReceivedMessage, reason: str, description: str) -> bool:
        """Hand an exhausted delivery back to a broker that owns the terminal decision, and report whether
        it did (``False``: the transport has no such mechanism and the caller ends the message itself).

        Chosen by capability, never by name: a transport that can :class:`~babelqueue.transport.Abandoner`
        abandons the lock, so the broker redelivers it until its own ``MaxDeliveryCount`` dead-letters
        it (Azure Service Bus; **no** explicit ``DeadLetter``, unlike the poison route); a plain
        :class:`~babelqueue.transport.NativeSettler` that does not dead-letter by itself leaves it
        untouched (SQS: no ``DeleteMessage``, visibility expiry, then the queue's ``RedrivePolicy``).
        Logged as a warning, never as a terminal drop; a failing settle is logged and leaves the
        message unsettled for the broker to redeliver."""
        transport = self.transport
        if isinstance(transport, Abandoner):
            logger.warning(
                "Left to the broker's native mechanism (abandoned, not completed, not dead-lettered): "
                "queue %r, route %r, reason %s: %s.",
                received.queue, received.route_urn, reason, description,
            )
            try:
                transport.abandon(received)
            except Exception:  # noqa: BLE001 - reported, never kills the loop
                logger.error(
                    "Failed to abandon an exhausted message on queue %r; it stays locked until the "
                    "lock lapses and the broker redelivers it.",
                    received.queue,
                    exc_info=True,
                )
            return True
        if isinstance(transport, NativeSettler) and not isinstance(transport, NativeDeadLetterSettler):
            return self._settle_native(received, reason, description)
        return False

    def _dead_letter(
        self,
        received: ReceivedMessage,
        envelope: Dict[str, Any],
        reason: str,
        exc: Optional[BaseException],
    ) -> None:
        original_queue = str((envelope.get("meta") or {}).get("queue") or received.queue)
        annotated = dead_letter.annotate(
            envelope,
            reason,
            original_queue,
            int(envelope.get("attempts", 0)),
            error=(str(exc) if exc is not None else None),
            exception=(type(exc).__name__ if exc is not None else None),
        )
        self._write_dead_letter(
            received,
            self._dead_letter_target(received),
            EnvelopeCodec.encode(annotated),
            source_queue=original_queue,
            reason=reason,
        )


#: Reserved ``ReceivedMessage.route_urn`` prefix a transport uses to hand over a delivery it
#: version-gated (broker-bindings §5.7 step 3, e.g. the pulsar transport's ``bq-schema-version``
#: check). Not a ``urn:babel:`` URN, so no handler owns it. Must equal
#: ``UNSUPPORTED_SCHEMA_ROUTE_PREFIX`` of the pulsar, sqs, asb, kafka and artemis transports (locked
#: by a test); never reaches the wire. A delivery under it is dead-lettered directly, never retried.
_UNSUPPORTED_SCHEMA_ROUTE_PREFIX = "babelqueue:unsupported-schema-version:"


def _read_object(body: str) -> Dict[str, Any]:
    """The JSON object ``body`` holds, read as-is for reporting only (a poison body's ``attempts`` and
    identity); ``{}`` when it is not one. Unlike :func:`~babelqueue.codec.parse_envelope` it still reads
    a body with a lone surrogate escape: that body is poison, but its counters are not lost."""
    try:
        decoded = json.loads(body)
    except (ValueError, TypeError, RecursionError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _counted_attempts(envelope: Mapping[str, Any]) -> Optional[int]:
    """The counted attempts of a decoded ``envelope`` (its ``attempts`` + 1, ADR-0036 decision 8), or
    ``None`` when it carries no integer ``attempts``."""
    value = envelope.get("attempts")
    return value + 1 if isinstance(value, int) and not isinstance(value, bool) else None


def _without_forbidden_keys(body: str) -> str:
    """``body`` unchanged, unless it carries a forbidden envelope key (message-envelope.md §10,
    e.g. from a legacy producer) or a ``urn`` alias — then it is re-encoded without it (warned by the codec), so a
    raw-body re-publish never re-emits a key the decode boundary reported as dropped."""
    parsed = parse_envelope(body)
    # ``urn`` is not a §10 key but ``encode`` rejects it and ADR-0031 (a)/(c) forbid re-emitting it.
    if not parsed or not (has_forbidden_keys(parsed) or "urn" in parsed):
        return body
    # ``decode`` (not the raw parse) so the dropped keys — and a top-level ``urn`` alias, folded
    # into ``job`` — are gone before ``encode``, which rejects them (ADR-0031 (c)).
    return EnvelopeCodec.encode(EnvelopeCodec.decode_lenient(body))


def _handler_wants_envelope(fn: Handler) -> bool:
    """True if the handler takes a 3rd positional arg (the full envelope)."""
    try:
        params = list(inspect.signature(fn).parameters.values())
    except (TypeError, ValueError):  # pragma: no cover - builtins/C callables
        return False
    positional = [
        p for p in params
        if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(p.kind == p.VAR_POSITIONAL for p in params)
    return has_varargs or len(positional) >= 3
