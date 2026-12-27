from __future__ import annotations

import asyncio
import gc
import json
from pathlib import Path

import pytest

import fitz_py
from fitz_py._runtime import AsyncSubscription, RequestGate
from fitz_py.domains.kv import KVTransaction
from fitz_py.domains.lease import LeaseClient
from fitz_py.domains.notice import NoticeClient
from fitz_py.domains.queue import QueueClient
from fitz_py.domains.rpc import RPCClient
from fitz_py.domains.schedule import DeliveryMode, ScheduleClient, ScheduleEntry
from fitz_py.domains.stream import StreamClient, StreamSession, _assert_stream_pattern
from fitz_py.errors import (
    ERR_SCHEDULE_BACKEND_ERROR,
    CodecError,
    FitzConnectionError,
    FitzTimeoutError,
    FitzTransportError,
    KVError,
    LeaseError,
    NoticeError,
    ProtocolError,
    QueueError,
    RequestQueueFullError,
    RPCError,
    ScheduleError,
    StreamError,
    SubscriptionBackpressureError,
    is_retryable,
)
from fitz_py.multiplexer import Multiplexer
from fitz_py.protocol.buffer import BufferReader, BufferWriter
from fitz_py.protocol.frame import FrameCodec, FrameParser
from fitz_py.protocol.messages import (
    MSG_KV_GET,
    MSG_KV_INSERT,
    MSG_KV_SCAN,
    MSG_LEASE_ACQUIRE,
    MSG_LEASE_EXTEND,
    MSG_LEASE_QUERY,
    MSG_LEASE_RELEASE,
    MSG_LEASE_SUBSCRIBE,
    MSG_LEASE_UNSUBSCRIBE,
    MSG_NOTICE_SUBSCRIBE,
    MSG_NOTICE_UNSUBSCRIBE,
    MSG_NOTICE_UNSUBSCRIBE_ALL,
    MSG_QUEUE_AVAILABILITY_NOTIFY,
    MSG_QUEUE_ENQUEUE,
    MSG_QUEUE_RESERVE,
    MSG_QUEUE_SUBSCRIBE,
    MSG_RPC_REQUEST,
    MSG_RPC_SUBSCRIBE_WORKER,
    MSG_SCHEDULE_CANCEL,
    MSG_SCHEDULE_CREATE,
    MSG_SCHEDULE_CREATE_BATCH,
    MSG_SCHEDULE_LIST,
    MSG_SCHEDULE_LIST_V2,
    MSG_SCHEDULE_NOTIFY,
    MSG_SCHEDULE_SUBSCRIBE,
    MSG_SCHEDULE_UNSUBSCRIBE,
    MSG_STREAM_APPEND,
    MSG_STREAM_BEGIN,
    MSG_STREAM_COMMIT,
    MSG_STREAM_GET_METADATA,
    MSG_STREAM_LAST,
    MSG_STREAM_READ,
    MSG_STREAM_ROLLBACK,
    MSG_STREAM_SUBSCRIBE,
    MSG_STREAM_UNSUBSCRIBE,
)
from fitz_py.protocol.response import parse_response
from fitz_py.transport.tcp import TcpTransport
from fitz_py.transport.websocket import WebSocketTransport
from fitz_py.types import ClientConfig, ConcurrencyLimits


def test_schedule_backend_error_code_is_distinct_and_retryable() -> None:
    error = ScheduleError("backend busy", "BACKEND_ERROR", ERR_SCHEDULE_BACKEND_ERROR)

    assert ERR_SCHEDULE_BACKEND_ERROR == 7006
    assert not is_retryable(error)


@pytest.mark.parametrize(
    ("error_type", "code", "expected"),
    [
        (KVError, 1005, True),
        (StreamError, 2005, True),
        (NoticeError, 3005, True),
        (LeaseError, 5005, True),
        (KVError, 1009, False),
        (LeaseError, 5006, False),
        (KVError, 1011, False),
        (RPCError, 6010, False),
    ],
)
def test_retryability_matches_server_domain_codes(error_type, code, expected) -> None:
    assert (
        is_retryable(error_type("server error", "SERVER", code, 5 if expected else 0, 0))
        is expected
    )


async def test_schedule_create_batch_encodes_each_definition() -> None:
    connection = FakeConnection({706: b"\x00"})
    entries = (
        ScheduleEntry("schedule://r/a/jobs/one", "* * * * *", DeliveryMode.BROADCAST, b"one"),
        ScheduleEntry("schedule://r/a/jobs/two", "0 * * * *", DeliveryMode.SINGLE, b"two"),
    )

    await ScheduleClient(connection).create_batch(entries)

    message_type, payload = connection.sent[0]
    assert message_type == MSG_SCHEDULE_CREATE_BATCH
    reader = BufferReader(payload)
    assert reader.read_u32_be() == 2
    for entry in entries:
        assert reader.read_route() == entry.route
        assert reader.read_string() == entry.cron
        assert reader.read_u8() == (0 if entry.delivery_mode is DeliveryMode.BROADCAST else 1)
        assert reader.read_bytes(reader.read_u32_be()) == entry.payload
    assert reader.is_eof()


async def test_schedule_list_v2_decodes_cursor_page() -> None:
    response = BufferWriter()
    response.write_u8(0)
    response.write_u8(1)
    response.write_u8(1)
    response.write_u8(1)
    response.write_string("next-cursor")
    response.write_u8(1)
    response.write_route("schedule://r/a/jobs/one")
    response.write_string("* * * * *")
    response.write_u8(0)
    response.write_u32_be(3)
    response.write_bytes(b"one")
    response.write_u8(0)
    connection = FakeConnection({MSG_SCHEDULE_LIST: response.build()})

    page = await ScheduleClient(connection).list_v2(cursor="prior-cursor", limit=5)

    message_type, payload = connection.sent[0]
    assert message_type == MSG_SCHEDULE_LIST_V2
    reader = BufferReader(payload)
    assert reader.read_u8() == 1
    assert reader.read_string() == "prior-cursor"
    assert reader.read_optional_u64() == 5
    assert reader.is_eof()
    assert page.has_more is True
    assert page.continuation == "next-cursor"
    assert page.entries[0].route == "schedule://r/a/jobs/one"
    assert page.entries[0].payload == b"one"


@pytest.mark.parametrize("message_type", [MSG_SCHEDULE_CREATE_BATCH, MSG_SCHEDULE_LIST_V2])
async def test_schedule_extensions_decode_common_error_envelope(message_type: int) -> None:
    connection = FakeConnection({message_type: _coded_error(7006, "busy", error_class=6, effect=1)})
    schedule = ScheduleClient(connection)
    with pytest.raises(ScheduleError, match="busy") as raised:
        if message_type == MSG_SCHEDULE_CREATE_BATCH:
            await schedule.create_batch(())
        else:
            await schedule.list_v2()
    assert raised.value.domain_code == 7006
    assert raised.value.error_class == 6
    assert raised.value.effect == 1
    assert not is_retryable(raised.value)


@pytest.mark.parametrize("message_type", [MSG_SCHEDULE_CREATE_BATCH, MSG_SCHEDULE_LIST_V2])
async def test_schedule_extensions_reject_legacy_uncoded_error(message_type: int) -> None:
    schedule = ScheduleClient(FakeConnection({message_type: _plain_error("busy")}))
    with pytest.raises(ProtocolError):
        if message_type == MSG_SCHEDULE_CREATE_BATCH:
            await schedule.create_batch(())
        else:
            await schedule.list_v2()


class FakeConnection:
    def __init__(
        self,
        responses: dict[int, bytes | list[bytes]] | None = None,
        *,
        capabilities: int = 0,
    ) -> None:
        self.config = ClientConfig(url="tcp://localhost:1")
        self.generation = 1
        self.responses = responses or {}
        self.capabilities = capabilities
        self.sent: list[tuple[int, bytes]] = []
        self.notifications = {}
        self.request_started = asyncio.Event()
        self.two_requests = asyncio.Event()

    async def request(self, message_type: int, payload: bytes) -> bytes:
        self.sent.append((message_type, payload))
        self.request_started.set()
        if len(self.sent) >= 2:
            self.two_requests.set()
        response = self.responses[message_type]
        return response.pop(0) if isinstance(response, list) else response

    async def send(self, message_type: int, payload: bytes) -> None:
        self.sent.append((message_type, payload))

    def register_notification_handler(self, message_type, handler) -> None:
        self.notifications[message_type] = handler

    def register_push_classifier(self, *_args) -> None: ...
    def on_reconnect(self, *_args, **_kwargs):
        return lambda: None

    def on_disconnect(self, *_args):
        return lambda: None

    def dispatch_async(self, work):
        asyncio.create_task(work())
        return True

    async def run_with_retry(self, operation, *, replay_safe):
        assert replay_safe
        return await operation()


class PendingLeaseConnection(FakeConnection):
    def __init__(self) -> None:
        super().__init__()
        self.release_request = asyncio.Event()

    async def request(self, message_type: int, payload: bytes) -> bytes:
        self.sent.append((message_type, payload))
        self.request_started.set()
        await self.release_request.wait()
        raise FitzConnectionError("transport disconnected")


def test_clean_break_public_surface() -> None:
    assert hasattr(fitz_py, "ClientConfig")
    assert hasattr(fitz_py, "FitzLogger")
    assert not hasattr(fitz_py, "ErrKvKeyNotFound")
    assert not hasattr(fitz_py, "ReconnectOptions")


def test_config_is_frozen_and_validated() -> None:
    config = ClientConfig(url="tcp://localhost:7777", limits=ConcurrencyLimits(max_in_flight=2))
    assert config.limits.max_in_flight == 2
    with pytest.raises(ValueError):
        ClientConfig(url="")
    with pytest.raises(ValueError, match=r"reconnect\.backoff"):
        ClientConfig(
            url="tcp://localhost:7777",
            reconnect=fitz_py.ReconnectPolicy(backoff=0),
        )


def test_service_name_uses_utf8_byte_limit_and_rejects_surrogates() -> None:
    assert ClientConfig(url="tcp://localhost", service_name="é" * 64).service_name == "é" * 64
    with pytest.raises(ValueError, match="128 UTF-8 bytes"):
        ClientConfig(url="tcp://localhost", service_name="é" * 65)
    with pytest.raises(ValueError, match="valid Unicode"):
        ClientConfig(url="tcp://localhost", service_name="bad\ud800name")


def test_buffer_round_trip() -> None:
    writer = BufferWriter(1)
    writer.write_u8(7)
    writer.write_u64_be(2**63)
    writer.write_string("hello")
    reader = BufferReader(writer.build())
    assert (reader.read_u8(), reader.read_u64_be(), reader.read_string()) == (7, 2**63, "hello")
    assert reader.is_eof()


def test_frame_parser_requires_a_complete_transport_frame() -> None:
    frame = FrameCodec.encode_frame(42, b"payload")
    parser = FrameParser()
    with pytest.raises(CodecError, match="truncated"):
        parser.parse_frames(frame[:3])
    parsed = parser.parse_frames(frame)
    assert [(item.message_type, item.payload) for item in parsed] == [(42, b"payload")]


def test_response_envelopes_are_strict() -> None:
    assert parse_response(b"\0data").data == b"data"
    response = parse_response(_coded_error(4005, "full", error_class=5, effect=0))
    assert (response.error_code, response.error) == (4005, "full")


@pytest.mark.asyncio
async def test_request_gate_is_bounded() -> None:
    gate = RequestGate(1, 0)
    release = await gate.acquire()
    with pytest.raises(RequestQueueFullError):
        await gate.acquire()
    release()


@pytest.mark.asyncio
async def test_subscription_backpressure_is_explicit() -> None:
    async def close() -> None: ...

    subscription = AsyncSubscription("x", 1, close)
    assert subscription.push(1)
    assert not subscription.push(2)
    with pytest.raises(SubscriptionBackpressureError):
        await anext(subscription)


def connected_multiplexer() -> Multiplexer:
    mux = Multiplexer()
    mux.set_capabilities(2, 0)
    mux.set_connected()
    return mux


@pytest.mark.asyncio
async def test_multiplexer_late_reply_cannot_consume_new_request_response() -> None:
    mux = connected_multiplexer()
    sent: list[bytes] = []

    async def send(frame: bytes) -> None:
        sent.append(frame)

    request = FrameCodec.encode_frame(9, b"x")
    with pytest.raises(FitzTimeoutError):
        await mux.request(9, request, send, 0.01)
    next_task = asyncio.create_task(mux.request(9, request, send, 1))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    first_id, second_id = [FrameCodec.decode_frame(frame).correlation_id for frame in sent]
    mux.dispatch_correlated(first_id, 9, b"late")
    assert not next_task.done()
    mux.dispatch_correlated(second_id, 9, b"current")
    assert await next_task == b"current"


@pytest.mark.asyncio
async def test_multiplexer_ambiguous_send_timeout_does_not_reuse_correlation() -> None:
    mux = connected_multiplexer()
    sent: list[bytes] = []

    async def ambiguous_send(frame: bytes) -> None:
        sent.append(frame)
        raise FitzTimeoutError("drain timed out")

    request = FrameCodec.encode_frame(9, b"x")
    with pytest.raises(FitzTimeoutError, match="drain"):
        await mux.request(9, request, ambiguous_send, 1)

    async def send(frame: bytes) -> None:
        sent.append(frame)

    next_task = asyncio.create_task(mux.request(9, request, send, 1))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    first_id, second_id = [FrameCodec.decode_frame(frame).correlation_id for frame in sent]
    assert first_id != second_id
    mux.dispatch_correlated(first_id, 9, b"late-first")
    mux.dispatch_correlated(second_id, 9, b"second-response")
    assert await next_task == b"second-response"


@pytest.mark.asyncio
async def test_multiplexer_disconnect_fails_waiters() -> None:
    mux = connected_multiplexer()
    task = asyncio.create_task(
        mux.request(100, FrameCodec.encode_frame(100, b""), lambda _: asyncio.sleep(0), 1)
    )
    await asyncio.sleep(0)
    mux.set_disconnected()
    with pytest.raises(FitzConnectionError):
        await task


@pytest.mark.asyncio
async def test_multiplexer_correlates_out_of_order_same_type_responses() -> None:
    mux = connected_multiplexer()
    sent: list[bytes] = []

    async def send(frame: bytes) -> None:
        sent.append(frame)

    first = asyncio.create_task(mux.request(202, FrameCodec.encode_frame(202, b"first"), send, 1))
    second = asyncio.create_task(mux.request(202, FrameCodec.encode_frame(202, b"second"), send, 1))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    first_id, second_id = [FrameCodec.decode_frame(frame).correlation_id for frame in sent]
    assert first_id != second_id
    mux.dispatch_correlated(second_id, 202, b"second-response")
    mux.dispatch_correlated(first_id, 202, b"first-response")
    assert await first == b"first-response"
    assert await second == b"second-response"


@pytest.mark.asyncio
async def test_multiplexer_requires_hello_before_requests() -> None:
    mux = Multiplexer()
    mux.set_connected()
    with pytest.raises(FitzConnectionError, match="HELLO"):
        await mux.request(100, FrameCodec.encode_frame(100, b""), lambda _: asyncio.sleep(0), 1)


def test_unknown_correlation_is_a_protocol_error_and_never_falls_through() -> None:
    mux = Multiplexer()
    received: list[bytes] = []
    mux.register_notification_handler(400, received.append)

    with pytest.raises(ProtocolError, match="Unexpected response correlation"):
        mux.dispatch_correlated(99, 400, b"later-grant")

    assert received == []


@pytest.mark.asyncio
async def test_correlated_request_waits_for_final_phase() -> None:
    mux = Multiplexer()
    mux.set_connected()
    mux.set_capabilities(2, 0)
    sent: list[bytes] = []

    async def send(frame: bytes) -> None:
        sent.append(frame)

    pending = asyncio.create_task(
        mux.request(400, FrameCodec.encode_frame(400, b"acquire"), send, 1)
    )
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    correlation = FrameCodec.decode_frame(sent[0]).correlation_id

    mux.dispatch_correlated(correlation, 400, b"queued", response_final=False)
    assert not pending.done()
    mux.dispatch_correlated(correlation, 400, b"granted", response_final=True)

    assert await pending == b"granted"


def test_multiplexer_reports_push_decoder_failures() -> None:
    failures: list[BaseException] = []
    mux = Multiplexer(failures.append)

    def fail(_payload: bytes) -> None:
        raise ValueError("malformed push")

    mux.register_notification_handler(7, fail)
    mux.dispatch(7, b"bad")

    assert len(failures) == 1
    assert str(failures[0]) == "malformed push"


@pytest.mark.asyncio
async def test_queue_reserve_encodes_broker_wait_and_route_results() -> None:
    body = BufferWriter()
    body.write_u8(0)
    body.write_u32_be(1)
    body.write_route("queue://r/a/one")
    body.write_u64_be(10)
    body.write_u64_be(11)
    body.write_u32_be(3)
    body.write_bytes(b"msg")
    connection = FakeConnection({MSG_QUEUE_RESERVE: body.build()})
    items = await QueueClient(connection).reserve("queue://r/a/*", lease=30, wait=5)
    assert (items[0].route, items[0].body) == ("queue://r/a/one", b"msg")
    reader = BufferReader(connection.sent[0][1])
    reader.read_route()
    reader.read_u64_be()
    assert reader.read_u8() == 1
    assert reader.read_u32_be() == 1
    assert reader.read_u8() == 1
    assert reader.read_u64_be() == 5


@pytest.mark.asyncio
async def test_rpc_call_is_fire_and_forget_without_ack() -> None:
    connection = FakeConnection()
    call = await RPCClient(connection).open_call("rpc://r/a/work", b"input")
    assert connection.sent[0][0] == MSG_RPC_REQUEST
    await call.aclose()


@pytest.mark.asyncio
async def test_schedule_create_encodes_delivery_mode() -> None:
    connection = FakeConnection({MSG_SCHEDULE_CREATE: b"\0"})
    route = "schedule://r/a/jobs/nightly"
    assert (
        await ScheduleClient(connection).create(
            route, "0 0 * * *", delivery_mode=DeliveryMode.BROADCAST
        )
        == route
    )
    reader = BufferReader(connection.sent[0][1])
    assert reader.read_route() == route
    assert reader.read_string() == "0 0 * * *"
    assert reader.read_u8() == 0


@pytest.mark.asyncio
async def test_schedule_create_coerces_string_delivery_mode() -> None:
    connection = FakeConnection({MSG_SCHEDULE_CREATE: b"\0"})
    await ScheduleClient(connection).create(
        "schedule://r/a/jobs/nightly",
        "0 0 * * *",
        delivery_mode="broadcast",
    )

    reader = BufferReader(connection.sent[0][1])
    reader.read_route()
    reader.read_string()
    assert reader.read_u8() == 0


@pytest.mark.asyncio
async def test_stream_commit_coerces_string_mode() -> None:
    connection = FakeConnection({MSG_STREAM_COMMIT: b"\0\0\0\0\0"})
    session = StreamSession(connection, 7)

    await session.commit("sync")

    reader = BufferReader(connection.sent[0][1])
    assert reader.read_u64_be() == 7
    assert reader.read_u8() == 1


@pytest.mark.asyncio
async def test_stream_session_decodes_canonical_begin_and_append_responses() -> None:
    begin = BufferWriter()
    begin.write_u8(0)
    begin.write_u64_be(5)
    begin.write_u32_be(0)
    append = BufferWriter()
    append.write_u8(0)
    append.write_u32_be(8)
    append.write_u64_be(12)
    connection = FakeConnection(
        {
            MSG_STREAM_BEGIN: begin.build(),
            MSG_STREAM_APPEND: append.build(),
        }
    )

    session = await StreamClient(connection).begin("stream://r/a/events")

    assert await session.append(11, b"event") == 12


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "selector",
    ["stream://*/area/resource", "stream://*/area/*", "stream://*/*/resource"],
)
async def test_stream_global_filters_decode_extended_cursor(selector: str) -> None:
    page = BufferWriter()
    page.write_u32_be(0)
    page.write_u64_be(9)
    page.write_u8(0)
    page.write_u8(0)
    page.write_u8(1)
    page.write_u64_be(12)
    page.write_u8(0)
    page.write_u8(1)
    page.write_u64_be(13)
    page.write_u8(1)
    page.write_u64_be(14)
    envelope = BufferWriter()
    envelope.write_u8(0)
    envelope.write_u8(0)
    envelope.write_u32_be(len(page.build()))
    envelope.write_bytes(page.build())
    connection = FakeConnection({MSG_STREAM_READ: envelope.build()})

    result = await StreamClient(connection).read_page(selector, 0)

    assert result.cursor.last_global_offset == 12
    assert result.cursor.cursor_fingerprint == 13
    assert result.cursor.captured_watermark == 14


def test_stream_selectors_match_canonical_conformance_fixture() -> None:
    fixture_path = Path(__file__).parents[2] / "docs/clients/spec/stream-read-conformance.json"
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))

    assert fixture["version"] == 2
    for entry in fixture["selectors"]:
        _assert_stream_pattern(entry["selector"])
    for selector in fixture["invalidSelectors"]:
        with pytest.raises(StreamError):
            _assert_stream_pattern(selector)


@pytest.mark.asyncio
async def test_kv_reverse_scan_accepts_descending_bounds() -> None:
    connection = FakeConnection({MSG_KV_SCAN: b"\0\0\0\0\0\0"})
    transaction = KVTransaction(connection, "kv://r/a/items", 7)

    page = await transaction.scan_page(start_key=b"z", end_key=b"a", reverse=True)

    assert page.entries == ()
    reader = BufferReader(connection.sent[0][1])
    reader.read_u64_be()
    reader.read_route()
    assert reader.read_u8() == 1
    assert reader.read_bytes(reader.read_u32_be()) == b"z"
    assert reader.read_u8() == 1
    assert reader.read_bytes(reader.read_u32_be()) == b"a"
    assert reader.read_u8() == 0
    assert reader.read_u8() == 1


@pytest.mark.asyncio
async def test_kv_scan_rejects_pair_count_larger_than_payload() -> None:
    response = BufferWriter()
    response.write_u8(0)
    response.write_u32_be(0xFFFFFFFF)
    response.write_u8(0)
    transaction = KVTransaction(
        FakeConnection({MSG_KV_SCAN: response.build()}), "kv://r/a/items", 7
    )

    with pytest.raises(KVError, match="pair count exceeds payload"):
        await transaction.scan_page()


@pytest.mark.asyncio
async def test_kv_scan_rejects_limit_outside_wire_range() -> None:
    transaction = KVTransaction(FakeConnection(), "kv://r/a/items", 7)

    for limit in (-1, 0x1_0000_0000, True, 1.5):
        with pytest.raises(KVError, match="SCAN limit must be an integer"):
            await transaction.scan_page(limit=limit)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_kv_scan_iterator_reports_truncation_even_with_page_limit() -> None:
    connection = FakeConnection({MSG_KV_SCAN: b"\0\0\0\0\0\1"})
    transaction = KVTransaction(connection, "kv://r/a/items", 7)

    with pytest.raises(KVError, match="SCAN page was truncated") as raised:
        async for _ in transaction.scan(limit=1):
            pytest.fail("truncated scan must fail before yielding a partial result")

    assert raised.value.code == "KV_SCAN_TRUNCATED"


def _scan_page_response(pairs: list[tuple[bytes, bytes]], has_more: bool) -> bytes:
    writer = BufferWriter()
    writer.write_u8(0)
    writer.write_u32_be(len(pairs))
    for key, value in pairs:
        writer.write_u32_be(len(key))
        writer.write_bytes(key)
        writer.write_u32_be(len(value))
        writer.write_bytes(value)
    writer.write_u8(1 if has_more else 0)
    return writer.build()


@pytest.mark.parametrize("reverse, key, options", [(False, b"a", 2), (True, b"z", 3)])
@pytest.mark.asyncio
async def test_kv_scan_all_resumes_exclusively_without_optional_capabilities(
    reverse, key, options
) -> None:
    connection = FakeConnection(
        {MSG_KV_SCAN: [_scan_page_response([(key, b"1")], True), _scan_page_response([], False)]}
    )
    transaction = KVTransaction(connection, "kv://r/a/items", 7)
    assert [entry.key async for entry in transaction.scan_all(reverse=reverse)] == [key]
    reader = BufferReader(connection.sent[1][1])
    reader.read_u64_be()
    reader.read_route()
    assert reader.read_u8() == 1
    assert reader.read_bytes(reader.read_u32_be()) == key
    assert reader.read_u8() == 0
    assert reader.read_optional_u64() is None
    assert reader.read_u8() == options
    assert reader.is_eof()


@pytest.mark.asyncio
async def test_kv_error_response_decodes_domain_code_and_message() -> None:
    connection = FakeConnection({MSG_KV_INSERT: _coded_error(1055, "Key already exists")})
    transaction = KVTransaction(connection, "kv://r/a/items", 7)

    with pytest.raises(KVError, match="Key already exists") as raised:
        await transaction.insert(b"key", b"value")

    assert raised.value.domain_code == 1055


@pytest.mark.asyncio
async def test_schedule_backend_error_response_preserves_distinct_code() -> None:
    connection = FakeConnection(
        {MSG_SCHEDULE_LIST: _coded_error(ERR_SCHEDULE_BACKEND_ERROR, "backend busy")}
    )

    with pytest.raises(ScheduleError, match="backend busy") as raised:
        await ScheduleClient(connection).list_schedules()

    assert raised.value.domain_code == 7006
    assert not is_retryable(raised.value)


@pytest.mark.asyncio
async def test_domain_success_decoders_reject_malformed_flags_and_lengths() -> None:
    transaction = KVTransaction(FakeConnection({MSG_KV_GET: b"\0\2"}), "kv://r/a/items", 7)
    with pytest.raises(KVError, match="found flag"):
        await transaction.get(b"key")

    with pytest.raises(QueueError, match="item id"):
        await QueueClient(FakeConnection({MSG_QUEUE_ENQUEUE: b"\0junk"})).enqueue(
            "queue://r/a/items", b"body"
        )

    with pytest.raises(LeaseError, match="held flag"):
        await LeaseClient(FakeConnection({MSG_LEASE_QUERY: b"\0\2"})).query("lease://r/a/item")

    schedule = BufferWriter()
    schedule.write_bytes(b"\0\1\0\0\2")
    with pytest.raises(ScheduleError, match="entry marker"):
        await ScheduleClient(FakeConnection({MSG_SCHEDULE_LIST: schedule.build()})).list_schedules()

    with pytest.raises(StreamError, match="optional u64 flag"):
        await StreamClient(FakeConnection({MSG_STREAM_GET_METADATA: b"\0\2"})).metadata(
            "stream://r/a/item"
        )


def _lease_success(response_type: int, token: int) -> bytes:
    writer = BufferWriter()
    writer.write_u8(0)
    writer.write_u8(response_type)
    writer.write_u64_be(token)
    return writer.build()


def _coded_error(code: int, message: str, *, error_class: int = 0, effect: int = 0) -> bytes:
    writer = BufferWriter()
    writer.write_u8(1)
    writer.write_u16_be(code)
    writer.write_u8(error_class)
    writer.write_u8(effect)
    writer.write_string(message)
    return writer.build()


def _plain_error(message: str) -> bytes:
    writer = BufferWriter()
    writer.write_u8(1)
    writer.write_string(message)
    return writer.build()


@pytest.mark.asyncio
async def test_lease_operations_decode_coded_error_envelopes() -> None:
    error = _coded_error(5001, "HeldByOther")
    connection = FakeConnection(
        dict.fromkeys(
            (
                MSG_LEASE_ACQUIRE,
                MSG_LEASE_EXTEND,
                MSG_LEASE_QUERY,
                MSG_LEASE_RELEASE,
                MSG_LEASE_SUBSCRIBE,
                MSG_LEASE_UNSUBSCRIBE,
            ),
            error,
        )
    )
    client = LeaseClient(connection)

    operations = (
        client.acquire("lease://r/a/leader", ttl=30),
        client.query("lease://r/a/leader"),
        client._extend("lease://r/a/leader", "owner", 1, 30),
        client._release("lease://r/a/leader", "owner", 1),
        client._subscribe_wire("lease://r/a/leader"),
        client._unsubscribe_wire("lease://r/a/leader"),
    )
    for operation in operations:
        with pytest.raises(LeaseError, match="HeldByOther") as raised:
            await operation
        assert raised.value.domain_code == 5001


@pytest.mark.asyncio
async def test_lease_uses_stable_nonempty_owner_for_handle_lifecycle() -> None:
    extended = BufferWriter()
    extended.write_u8(0)
    extended.write_u64_be(10)
    connection = FakeConnection(
        {
            MSG_LEASE_ACQUIRE: _lease_success(0, 9),
            MSG_LEASE_EXTEND: extended.build(),
            MSG_LEASE_RELEASE: b"\0",
        }
    )
    lease = await LeaseClient(connection).acquire("lease://r/a/leader", ttl=30)
    await lease.extend(30)
    await lease.release()

    owners = []
    for _, payload in connection.sent:
        reader = BufferReader(payload)
        reader.read_route()
        owners.append(reader.read_route())
    assert owners == [lease.owner_id] * 3
    assert lease.owner_id


@pytest.mark.asyncio
async def test_queued_lease_wait_serializes_uncorrelated_deferred_responses() -> None:
    connection = FakeConnection(
        {
            MSG_LEASE_ACQUIRE: _lease_success(2, 0),
        }
    )
    client = LeaseClient(connection)
    first = asyncio.create_task(client.acquire("lease://r/a/first", ttl=30, wait=30))
    second = asyncio.create_task(client.acquire("lease://r/a/second", ttl=30, wait=30))

    await asyncio.wait_for(connection.request_started.wait(), 1)
    await asyncio.sleep(0)
    assert len(connection.sent) == 1
    handler = connection.notifications[MSG_LEASE_ACQUIRE]
    handler(_lease_success(0, 10))
    assert (await first).token == 10
    await asyncio.wait_for(connection.two_requests.wait(), 1)
    handler(_lease_success(0, 11))
    assert (await second).token == 11


@pytest.mark.asyncio
async def test_duplicate_queued_lease_acquire_returns_typed_terminal_error() -> None:
    client = LeaseClient(FakeConnection({MSG_LEASE_ACQUIRE: _lease_success(3, 0)}))

    with pytest.raises(LeaseError) as raised:
        await client.acquire("lease://r/a/leader", ttl=30, wait=5)

    assert raised.value.code == "LEASE_ALREADY_QUEUED"


@pytest.mark.asyncio
async def test_cancelled_queued_lease_retains_fifo_tombstone() -> None:
    connection = FakeConnection({MSG_LEASE_ACQUIRE: _lease_success(2, 0)})
    client = LeaseClient(connection)
    first = asyncio.create_task(client.acquire("lease://r/a/first", ttl=30, wait=30))
    await asyncio.wait_for(connection.request_started.wait(), 1)
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first

    second = asyncio.create_task(client.acquire("lease://r/a/second", ttl=30, wait=30))
    await asyncio.sleep(0)
    assert len(connection.sent) == 1
    handler = connection.notifications[MSG_LEASE_ACQUIRE]
    handler(_lease_success(0, 10))
    await asyncio.wait_for(connection.two_requests.wait(), 1)
    handler(_lease_success(0, 11))

    assert (await second).token == 11


@pytest.mark.asyncio
async def test_queued_lease_wait_is_unblocked_by_disconnect() -> None:
    connection = FakeConnection({MSG_LEASE_ACQUIRE: _lease_success(2, 0)})
    client = LeaseClient(connection)
    pending = asyncio.create_task(client.acquire("lease://r/a/first", ttl=30, wait=30))
    await asyncio.wait_for(connection.request_started.wait(), 1)

    client._disconnect()

    with pytest.raises(FitzConnectionError, match="interrupted"):
        await pending


@pytest.mark.asyncio
@pytest.mark.parametrize("wait", [0, 30])
async def test_disconnect_during_primary_acquire_has_no_unretrieved_internal_future(
    wait: int,
) -> None:
    connection = PendingLeaseConnection()
    client = LeaseClient(connection)
    loop = asyncio.get_running_loop()
    contexts: list[dict[str, object]] = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: contexts.append(context))

    try:
        pending = asyncio.create_task(client.acquire("lease://r/a/first", ttl=30, wait=wait))
        await asyncio.wait_for(connection.request_started.wait(), 1)

        client._disconnect()
        connection.release_request.set()

        with pytest.raises(FitzConnectionError, match="transport disconnected"):
            await pending
        del pending
        gc.collect()
        await asyncio.sleep(0)
        assert contexts == []
        assert not client._queued
    finally:
        loop.set_exception_handler(previous_handler)


@pytest.mark.asyncio
async def test_stream_operations_decode_common_error_envelopes() -> None:
    error = _coded_error(2052, "stream conflict")
    connection = FakeConnection(
        dict.fromkeys(
            (
                MSG_STREAM_APPEND,
                MSG_STREAM_COMMIT,
                MSG_STREAM_ROLLBACK,
                MSG_STREAM_LAST,
                MSG_STREAM_GET_METADATA,
                MSG_STREAM_SUBSCRIBE,
                MSG_STREAM_UNSUBSCRIBE,
            ),
            error,
        )
    )
    client = StreamClient(connection)
    operations = (
        StreamSession(connection, 1).append(0, b"event"),
        StreamSession(connection, 2).commit("sync"),
        StreamSession(connection, 3).rollback(),
        client.peek("stream://r/a/events"),
        client.metadata("stream://r/a/events"),
        client._subscribe_wire("stream://r/a/*"),
        client._unsubscribe_wire("stream://r/a/*"),
    )

    for operation in operations:
        with pytest.raises(StreamError, match="stream conflict"):
            await operation


@pytest.mark.asyncio
async def test_stream_append_accepts_opaque_non_offset_metadata() -> None:
    response = BufferWriter()
    response.write_u8(0)
    response.write_u32_be(3)
    response.write_bytes(b"new")
    connection = FakeConnection({MSG_STREAM_APPEND: response.build()})
    session = StreamSession(connection, 1)

    assert await session.append(0, b"event", metadata=b"", discriminator="") is None
    reader = BufferReader(connection.sent[0][1])
    reader.read_u64_be()
    reader.read_u64_be()
    reader.read_bytes(reader.read_u32_be())
    assert reader.read_u8() == 1
    assert reader.read_u32_be() == 0
    assert reader.read_u8() == 1
    assert reader.read_string() == ""
    assert reader.is_eof()


def test_schedule_subscription_accepts_wildcard_patterns() -> None:
    client = ScheduleClient(FakeConnection())

    client.subscribe("schedule://r/a/*/run")
    client.subscribe("schedule://**")


@pytest.mark.asyncio
async def test_schedule_subscribe_decodes_common_error() -> None:
    connection = FakeConnection(
        {MSG_SCHEDULE_SUBSCRIBE: _coded_error(7003, "bad pattern", error_class=3)}
    )

    with pytest.raises(ScheduleError, match="bad pattern"):
        await ScheduleClient(connection)._subscribe_wire("schedule://r/a/*/run")


@pytest.mark.asyncio
async def test_schedule_crud_list_and_notification_wire_contracts() -> None:
    listing = BufferWriter()
    listing.write_u8(0)
    listing.write_u8(1)
    listing.write_u8(0)
    listing.write_u8(0)
    listing.write_u8(1)
    listing.write_string("schedule://r/a/jobs/nightly")
    listing.write_string("0 0 * * *")
    listing.write_u8(1)
    listing.write_u32_be(3)
    listing.write_bytes(b"job")
    listing.write_u8(0)
    subscribed = BufferWriter()
    subscribed.write_u8(0)
    subscribed.write_u8(1)
    subscribed.write_u64_be(44)
    connection = FakeConnection(
        {
            MSG_SCHEDULE_CANCEL: b"\0",
            MSG_SCHEDULE_LIST: listing.build(),
            MSG_SCHEDULE_SUBSCRIBE: subscribed.build(),
            MSG_SCHEDULE_UNSUBSCRIBE: b"\0",
        }
    )
    client = ScheduleClient(connection)

    await client.cancel("schedule://r/a/jobs/nightly")
    page = await client.list_schedules(limit=5)
    subscription = await client._subscriptions.subscribe("schedule://r/a/*/nightly")
    notify = BufferWriter()
    notify.write_u64_be(44)
    notify.write_route("schedule://r/a/jobs/nightly")
    notify.write_u32_be(4)
    notify.write_bytes(b"fire")
    connection.notifications[MSG_SCHEDULE_NOTIFY](notify.build())

    assert page.total_count is None
    assert page.entries[0].delivery_mode is DeliveryMode.SINGLE
    assert page.entries[0].payload == b"job"
    assert (await anext(subscription)).payload == b"fire"
    await subscription.aclose()


@pytest.mark.asyncio
async def test_schedule_rejects_invalid_pagination_and_decode_shapes() -> None:
    client = ScheduleClient(FakeConnection())
    with pytest.raises(ValueError, match="cursors"):
        await client.list_schedules(offset=-1)
    with pytest.raises(ValueError, match="1000"):
        await client.list_schedules(limit=1001)

    malformed = BufferWriter()
    malformed.write_u8(0)
    malformed.write_u8(1)
    malformed.write_u8(0)
    malformed.write_u8(0)
    malformed.write_u8(1)
    malformed.write_string("schedule://r/a/jobs/nightly")
    malformed.write_string("0 0 * * *")
    malformed.write_u8(9)
    connection = FakeConnection({MSG_SCHEDULE_LIST: malformed.build()})
    with pytest.raises(ScheduleError, match="delivery mode"):
        await ScheduleClient(connection).list_schedules()


@pytest.mark.asyncio
async def test_notice_first_subscribe_is_single_flight() -> None:
    subscribe = BufferWriter()
    subscribe.write_u8(0)
    subscribe.write_u8(1)
    subscribe.write_u64_be(8)
    connection = FakeConnection(
        {
            MSG_NOTICE_SUBSCRIBE: subscribe.build(),
            MSG_NOTICE_UNSUBSCRIBE: b"\0",
        }
    )
    client = NoticeClient(connection)

    first, second = await asyncio.gather(
        client.open_subscription("notice://r/a/*"),
        client.open_subscription("notice://r/a/*"),
    )

    assert [kind for kind, _ in connection.sent].count(MSG_NOTICE_SUBSCRIBE) == 1
    await first.aclose()
    await second.aclose()


@pytest.mark.asyncio
async def test_notice_unsubscribe_all_finishes_local_consumers() -> None:
    subscribe = BufferWriter()
    subscribe.write_u8(0)
    subscribe.write_u8(1)
    subscribe.write_u64_be(8)
    connection = FakeConnection(
        {
            MSG_NOTICE_SUBSCRIBE: subscribe.build(),
            MSG_NOTICE_UNSUBSCRIBE_ALL: b"\0",
        }
    )
    client = NoticeClient(connection)
    subscription = await client.open_subscription("notice://r/a/*")

    await client.unsubscribe_all()

    with pytest.raises(StopAsyncIteration):
        await anext(subscription)


@pytest.mark.asyncio
async def test_queue_reserve_rejects_batch_above_broker_limit() -> None:
    with pytest.raises(ValueError, match="1024"):
        await QueueClient(FakeConnection()).reserve(
            "queue://r/a/jobs",
            lease=30,
            batch_size=1025,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("selector", ["queue://*/cats/*", "queue://**"])
async def test_queue_accepts_canonical_global_selectors(selector: str) -> None:
    connection = FakeConnection({MSG_QUEUE_RESERVE: b"\0"})

    assert await QueueClient(connection).reserve(selector, lease=30) == []


@pytest.mark.asyncio
async def test_queue_rejects_falsey_non_integral_delay() -> None:
    client = QueueClient(FakeConnection())

    with pytest.raises(TypeError, match="integer"):
        await client.enqueue("queue://r/a/jobs", b"x", delay=0.0)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="integer"):
        await client.enqueue("queue://r/a/jobs", b"x", delay=False)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_queue_notify_decodes_current_broker_count_payload() -> None:
    subscribe = BufferWriter()
    subscribe.write_u8(0)
    subscribe.write_u8(1)
    subscribe.write_u64_be(4)
    connection = FakeConnection({MSG_QUEUE_SUBSCRIBE: subscribe.build()})
    client = QueueClient(connection)
    subscription = await client._subscriptions.subscribe("queue://r/a/*")
    notify = BufferWriter()
    notify.write_u64_be(4)
    notify.write_route("queue://r/a/jobs")
    notify.write_u64_be(3)
    notify.write_u64_be(2)
    notify.write_u64_be(1)

    connection.notifications[MSG_QUEUE_AVAILABILITY_NOTIFY](notify.build())

    availability = await anext(subscription)
    assert (availability.ready, availability.delayed, availability.inflight) == (3, 2, 1)


@pytest.mark.asyncio
async def test_rpc_worker_subscribe_decodes_current_coded_error() -> None:
    connection = FakeConnection(
        {MSG_RPC_SUBSCRIBE_WORKER: _coded_error(6012, "invalid worker pattern")}
    )

    async def handler(_request, _writer) -> None: ...

    with pytest.raises(RPCError, match="invalid worker pattern") as raised:
        await RPCClient(connection).register_worker("rpc://r/**", handler)

    assert raised.value.domain_code == 6012


def test_transport_defaults_match_broker_contract() -> None:
    config = ClientConfig(url="tcp://localhost")
    transport = TcpTransport("tcp://localhost")

    assert config.max_frame_size == 1_048_576
    assert transport._port == 4091


@pytest.mark.asyncio
async def test_websocket_rejects_oversized_outbound_frame() -> None:
    class Socket:
        async def send(self, _data: bytes) -> None:
            raise AssertionError("oversized frame reached socket")

    transport = WebSocketTransport("ws://localhost", max_frame_size=8)
    transport._socket = Socket()  # type: ignore[assignment]

    with pytest.raises(FitzTransportError, match="exceeds max frame size"):
        await transport.send(b"x" * 9)


def test_invalid_queue_route_fails_before_io() -> None:
    connection = FakeConnection()
    with pytest.raises(QueueError):
        asyncio.run(QueueClient(connection).enqueue("queue://bad", b"x"))


@pytest.mark.parametrize("operation", ["append", "commit"])
@pytest.mark.parametrize(
    ("code", "message"),
    [(2050, "unrelated wording"), (2052, "concurrency conflict"), (2006, "backend unavailable")],
)
async def test_stream_session_preserves_common_error_code(
    operation: str, code: int, message: str
) -> None:
    writer = BufferWriter()
    writer.write_u8(1)
    writer.write_u16_be(code)
    writer.write_u8(6 if code == 2006 else 0)
    writer.write_u8(1 if code == 2006 else 0)
    writer.write_string(message)
    connection = FakeConnection(
        {MSG_STREAM_APPEND: writer.build(), MSG_STREAM_COMMIT: writer.build()}
    )
    session = StreamSession(connection, 7)

    with pytest.raises(StreamError) as raised:
        if operation == "append":
            await session.append(0, b"event")
        else:
            await session.commit("sync")

    assert raised.value.domain_code == code
    assert message in str(raised.value)
