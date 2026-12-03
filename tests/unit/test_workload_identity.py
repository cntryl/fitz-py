from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest
from websockets.asyncio.server import serve

from examples.workload_identity import aws_provider, azure_provider, projected_provider
from fitz_py import Client, HeartbeatPolicy, Observability, ReconnectPolicy
from fitz_py.protocol.buffer import BufferReader
from fitz_py.protocol.extensions import (
    EXTENSIONS_PRESENT,
    decode_payload,
    encode_capabilities,
    encode_payload,
)
from fitz_py.protocol.frame import FrameCodec
from fitz_py.protocol.messages import MSG_CONNECT, MSG_SERVER_HELLO

AUDIENCE = "https://fitz.example.com/worker"
SCOPE = "api://fitz/.default"


def connect_token(raw: bytes) -> str:
    frame = FrameCodec.decode_frame(raw)
    assert frame.message_type == MSG_CONNECT
    body, _ = decode_payload(frame.payload, frame.message_type, frame.flags)
    reader = BufferReader(body)
    reader.read_u16_be()
    reader.read_u16_be()
    reader.read_u32_be()
    return reader.read_string()


def hello(session: int) -> bytes:
    body = (
        (3).to_bytes(2, "big")
        + (0).to_bytes(4, "big")
        + (1_048_576).to_bytes(4, "big")
        + (64).to_bytes(4, "big")
        + session.to_bytes(8, "big")
    )
    payload = encode_payload(body, ((1, encode_capabilities((1, 2))),))
    return FrameCodec.encode_frame(MSG_SERVER_HELLO, payload, flags=EXTENSIONS_PRESENT)


@asynccontextmanager
async def loopback_peer(protocol, frames, first_disconnect):
    async def session(receive, send):
        try:
            data = await receive()
        except (asyncio.IncompleteReadError, EOFError):
            await frames.put(None)
            return
        await frames.put(connect_token(data))
        await send(hello(frames.qsize() + 1))
        if first_disconnect is not None and not first_disconnect.is_set():
            await first_disconnect.wait()
        else:
            await receive()

    async def tcp(reader, writer):
        async def receive():
            size = int.from_bytes(await reader.readexactly(4), "big")
            return await reader.readexactly(size)

        async def send(data):
            writer.write(len(data).to_bytes(4, "big") + data)
            await writer.drain()

        try:
            await session(receive, send)
        except asyncio.IncompleteReadError:
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    async def ws(socket):
        from websockets.exceptions import ConnectionClosed

        async def receive():
            try:
                return await socket.recv()
            except ConnectionClosed as exc:
                raise EOFError from exc

        try:
            await session(receive, socket.send)
        except EOFError:
            pass

    if protocol == "tcp":
        async with await asyncio.start_server(tcp, "127.0.0.1", 0) as server:
            yield f"tcp://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    else:
        async with serve(ws, "127.0.0.1", 0) as server:
            yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/ws"


def provider_double(identity, outcomes):
    expires = datetime.now(UTC) + timedelta(minutes=5)
    if identity == "aws":
        method = Mock(
            side_effect=[
                {"WebIdentityToken": token, "Expiration": expires}
                if isinstance(token, str)
                else token
                for token in outcomes
            ]
        )
        return (
            aws_provider(SimpleNamespace(get_web_identity_token=method), AUDIENCE),
            method,
            call(Audience=[AUDIENCE], SigningAlgorithm="RS256", DurationSeconds=300),
        )
    method = AsyncMock(
        side_effect=[
            SimpleNamespace(token=token, expires_on=int(expires.timestamp()))
            if isinstance(token, str)
            else token
            for token in outcomes
        ]
    )
    return azure_provider(SimpleNamespace(get_token=method), SCOPE), method, call(SCOPE)


@pytest.mark.parametrize("transport", ["tcp", "ws"])
@pytest.mark.parametrize("identity", ["aws", "azure"])
async def test_sends_fresh_identity_token_on_connect_and_reconnect(transport, identity):
    provider, method, expected_call = provider_double(identity, ["first-token", "next-token"])
    frames = asyncio.Queue()
    first_disconnect = asyncio.Event()
    authenticated = asyncio.Queue()

    def observe(event):
        if event.event == "authenticated":
            authenticated.put_nowait(event)

    async with (
        asyncio.timeout(5),
        loopback_peer(transport, frames, first_disconnect) as url,
        Client(
            url,
            token_provider=provider,
            heartbeat=HeartbeatPolicy(enabled=False),
            reconnect=ReconnectPolicy(max_attempts=1, backoff=0.01, max_backoff=0.01),
            observability=Observability(on_lifecycle_event=observe),
        ),
    ):
        assert await frames.get() == "first-token"
        await authenticated.get()
        first_disconnect.set()
        assert await frames.get() == "next-token"
        await authenticated.get()
    assert method.call_args_list == [expected_call, expected_call]


@pytest.mark.parametrize("transport", ["tcp", "ws"])
@pytest.mark.parametrize("identity", ["aws", "azure"])
async def test_provider_failure_sends_no_connect(transport, identity):
    provider, _, _ = provider_double(identity, [RuntimeError("provider unavailable")])
    frames = asyncio.Queue()
    async with asyncio.timeout(5), loopback_peer(transport, frames, None) as url:
        client = Client(url, token_provider=provider)
        try:
            with pytest.raises(RuntimeError, match="provider unavailable"):
                await client.connect()
            assert await frames.get() is None
        finally:
            await client.aclose()


@pytest.mark.parametrize("identity", ["aws", "azure"])
async def test_rejects_near_expiry_token(identity):
    expires = datetime.now(UTC) + timedelta(seconds=15)
    if identity == "aws":
        sts = SimpleNamespace(
            get_web_identity_token=Mock(
                return_value={"WebIdentityToken": "near-expiry", "Expiration": expires}
            )
        )
        provider = aws_provider(sts, AUDIENCE)
    else:
        credential = SimpleNamespace(
            get_token=AsyncMock(
                return_value=SimpleNamespace(
                    token="near-expiry", expires_on=int(expires.timestamp())
                )
            )
        )
        provider = azure_provider(credential, SCOPE)
    with pytest.raises(ValueError, match="no usable token"):
        await provider()


async def test_projected_provider_reopens_rotated_file(tmp_path):
    token = tmp_path / "token"
    token.write_text("first-token\n", encoding="utf-8")
    provider = projected_provider(token)

    assert await provider() == "first-token"
    replacement = tmp_path / "replacement"
    replacement.write_text("next-token", encoding="utf-8")
    replacement.replace(token)
    assert await provider() == "next-token"
