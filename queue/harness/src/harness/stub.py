"""The fake API for the I/O jobs: `GET /delay/<ms>` answers 200 after `<ms>` milliseconds.

Several processes serve one port (`SO_REUSEPORT`); the kernel spreads the connections over them.

It stands in for an external API. Connections stay open (HTTP/1.1 keep-alive),
so each library's client pool reuses them. Run it as its own process:
`python -m harness.stub --host 127.0.0.1 --port 18080`.

Each connection is an `asyncio.Protocol` with a byte buffer. When a request
head is complete, the stub schedules the answer with `loop.call_later`. It
reads the next head only after it answers, so one request per connection is in
flight at a time, as the benchmark's clients send them. There is no task, no
stream and no future per request, so that 2 stub processes can answer 10,000
requests per second and do not set the rate of an I/O chart.
"""

import argparse
import asyncio
import enum
import sys
from dataclasses import dataclass

MAX_DELAY_MS = 60_000
MAX_HEADER_BYTES = 16_384
"""The longest request head. A connection with more unanswered bytes is refused."""
LISTEN_BACKLOG = 4096
DELAY_PREFIX = b"/delay/"
HEAD_END = b"\r\n\r\n"
CLOSE_REQUEST = b"connection: close"
"""A head that contains this, in any case, closes the connection after its answer."""
RESPONSE_OK = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Type: text/plain\r\n\r\nok"
RESPONSE_BAD = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"
RESPONSE_HEAD_TOO_LONG = (
    b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
)


@dataclass(frozen=True, slots=True)
class BadRequest:
    """The request is not `GET /delay/<ms>` with `<ms>` up to `MAX_DELAY_MS`."""


def parse_delay_ms(request_head: bytes) -> int | BadRequest:
    """The delay of a `GET /delay/<ms>` request. Does no I/O."""
    line = request_head.split(b"\r\n", 1)[0]
    match line.split(b" "):
        case [b"GET", path, _] if path.startswith(DELAY_PREFIX) and path[len(DELAY_PREFIX) :].isdigit():
            delay = int(path[len(DELAY_PREFIX) :])
            return delay if delay <= MAX_DELAY_MS else BadRequest()
        case _:
            return BadRequest()


class StubDefect(RuntimeError):
    """A connection reached a state that its protocol does not allow. A bug in the stub."""


class AfterAnswer(enum.Enum):
    """What a connection does after it answers a request."""

    READ_NEXT = enum.auto()
    CLOSE = enum.auto()


@dataclass(frozen=True, slots=True)
class _NotConnected:
    """asyncio made the protocol and has not given it the transport yet."""


@dataclass(frozen=True, slots=True)
class _ReadingHead:
    """No request is in flight. The buffer holds the start of the next head, or nothing."""

    transport: asyncio.Transport


@dataclass(frozen=True, slots=True)
class _Answering:
    """A request waits for `answer`. Bytes that arrive meanwhile stay in the buffer."""

    transport: asyncio.Transport
    answer: asyncio.Handle
    after: AfterAnswer


@dataclass(frozen=True, slots=True)
class _Closed:
    """The connection is closed or lost. It reads and answers nothing more."""


type _ConnectionState = _NotConnected | _ReadingHead | _Answering | _Closed


class _DelayProtocol(asyncio.Protocol):
    """One client connection of the fake API."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._buffer = bytearray()
        self._state: _ConnectionState = _NotConnected()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        match transport:
            case asyncio.Transport():
                self._state = _ReadingHead(transport)
            case _:
                raise StubDefect(f"a TCP server gave a {type(transport).__name__}, not a Transport")

    def data_received(self, data: bytes) -> None:
        """Buffer `data`, then answer a complete head. Refuses over `MAX_HEADER_BYTES` unanswered bytes."""
        self._buffer += data
        match self._state:
            case _ReadingHead(transport=transport) if len(self._buffer) > MAX_HEADER_BYTES:
                transport.write(RESPONSE_HEAD_TOO_LONG)
                self._close(transport)
            case _ReadingHead(transport=transport):
                self._start_answer(transport)
            case _Answering(transport=transport, answer=answer) if len(self._buffer) > MAX_HEADER_BYTES:
                answer.cancel()
                self._close(transport)
            case _Answering() | _Closed():
                pass
            case _NotConnected():
                raise StubDefect("data arrived before the connection was made")

    def eof_received(self) -> bool:
        """Keep the connection open for a request in flight, then close it. Close it now otherwise."""
        match self._state:
            case _Answering(transport=transport, answer=answer):
                self._state = _Answering(transport, answer, AfterAnswer.CLOSE)
                return True
            case _ReadingHead() | _Closed() | _NotConnected():
                return False

    def connection_lost(self, exc: Exception | None) -> None:
        match self._state:
            case _Answering(answer=answer):
                answer.cancel()
            case _ReadingHead() | _Closed() | _NotConnected():
                pass
        self._state = _Closed()
        self._buffer.clear()

    def _start_answer(self, transport: asyncio.Transport) -> None:
        """Take the next complete head out of the buffer and schedule its answer. Without one, wait."""
        end = self._buffer.find(HEAD_END)
        if end < 0:
            return
        size = end + len(HEAD_END)
        head = bytes(self._buffer[:size])
        del self._buffer[:size]
        after = AfterAnswer.CLOSE if CLOSE_REQUEST in head.lower() else AfterAnswer.READ_NEXT
        match parse_delay_ms(head):
            case int() as delay_ms:
                answer = self._loop.call_later(delay_ms / 1000, self._answer, RESPONSE_OK)
            case BadRequest():
                answer = self._loop.call_soon(self._answer, RESPONSE_BAD)
        self._state = _Answering(transport, answer, after)

    def _answer(self, response: bytes) -> None:
        """Write `response` for the request in flight; then read the next head or close."""
        match self._state:
            case _Answering(transport=transport, after=after):
                transport.write(response)
                match after:
                    case AfterAnswer.READ_NEXT:
                        self._state = _ReadingHead(transport)
                        self._start_answer(transport)
                    case AfterAnswer.CLOSE:
                        self._close(transport)
            case _ReadingHead() | _Closed() | _NotConnected():
                raise StubDefect(f"an answer ran in state {type(self._state).__name__}")

    def _close(self, transport: asyncio.Transport) -> None:
        """Close after the written bytes are sent; drop the buffer."""
        transport.close()
        self._state = _Closed()
        self._buffer.clear()


async def start(host: str, port: int) -> asyncio.Server:
    """Listen on `host:port` and serve in the running loop. Port 0 takes a free port."""
    loop = asyncio.get_running_loop()
    return await loop.create_server(
        lambda: _DelayProtocol(loop), host, port, backlog=LISTEN_BACKLOG, reuse_port=True
    )


async def serve(host: str, port: int) -> None:
    """Serve until the process is stopped."""
    server = await start(host, port)
    async with server:
        await server.serve_forever()


def main() -> int:
    """Stub entry point. Returns the process exit code."""
    parser = argparse.ArgumentParser(prog="qbench-stub")
    _ = parser.add_argument("--host", default="127.0.0.1")
    _ = parser.add_argument("--port", type=int, default=18080)
    arguments = parser.parse_args()
    try:
        asyncio.run(serve(str(arguments.host), int(arguments.port)))
    except KeyboardInterrupt:
        return 0
    except OSError as exc:
        print(f"stub cannot listen on {arguments.host}:{arguments.port}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
