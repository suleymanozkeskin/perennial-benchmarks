"""The fake API over real local sockets, and the two I/O bodies against it in child processes.

The bodies run in a child process because their settings, event file and HTTP clients are
per-process state: each test gets a fresh process with its own environment and event file.
"""

import asyncio
import os
import re
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from bench_common.bodies import IO_DELAY_MS
from bench_common.events import Event, EventKind, TaskKind
from bench_common.result import Err, Ok
from bench_common.settings import ENV_CPU_LOOPS, ENV_CPU_NATIVE_ROUNDS, ENV_EVENT_DIR, ENV_STUB_URL

from harness.eventlog import read_all
from harness.stub import MAX_HEADER_BYTES, start

HOST = "127.0.0.1"
ANSWER_TIMEOUT_S = 5.0
CHILD_TIMEOUT_S = 60.0
CHILD_SCRIPT = Path(__file__).with_name("io_body_child.py")
JOBS = 8
SHORT_TIMEOUT_MS = 20
"""A client timeout that ends before the stub's `IO_DELAY_MS` answer."""
PAD_HEAD = b"GET /delay/0 HTTP/1.1\r\nX-Pad: "
HEAD_END = b"\r\n\r\n"


@dataclass(frozen=True, slots=True)
class Answer:
    """A response of the stub: its status code and body."""

    status: int
    body: bytes


def _request(path: str, *headers: str) -> bytes:
    lines = [f"GET {path} HTTP/1.1", "Host: stub", *headers]
    return ("\r\n".join(lines) + "\r\n\r\n").encode("ascii")


async def _read_answer(reader: asyncio.StreamReader) -> Answer:
    head = await asyncio.wait_for(reader.readuntil(HEAD_END), ANSWER_TIMEOUT_S)
    status_line, *header_lines = head.decode("ascii").split("\r\n")
    lengths = [
        int(line.split(":", 1)[1]) for line in header_lines if line.lower().startswith("content-length:")
    ]
    assert len(lengths) == 1, head
    body = await asyncio.wait_for(reader.readexactly(lengths[0]), ANSWER_TIMEOUT_S)
    return Answer(int(status_line.split(" ")[1]), body)


async def _read_to_end(reader: asyncio.StreamReader) -> bytes:
    """The bytes after the last answer, up to the end of the connection."""
    return await asyncio.wait_for(reader.read(), ANSWER_TIMEOUT_S)


async def _with_stub[T](scenario: Callable[[int], Awaitable[T]]) -> T:
    """Run `scenario` with the port of a stub on a free port, then stop the stub."""
    server = await start(HOST, 0)
    port = int(server.sockets[0].getsockname()[1])
    try:
        return await scenario(port)
    finally:
        server.close()
        server.close_clients()
        await asyncio.wait_for(server.wait_closed(), ANSWER_TIMEOUT_S)


def test_the_stub_answers_get_delay_0_with_200_over_a_socket() -> None:
    async def scenario(port: int) -> Answer:
        reader, writer = await asyncio.open_connection(HOST, port)
        writer.write(_request("/delay/0"))
        answer = await _read_answer(reader)
        writer.close()
        return answer

    assert asyncio.run(_with_stub(scenario)) == Answer(200, b"ok")


def test_the_stub_keeps_the_connection_open_and_answers_after_the_delay() -> None:
    async def scenario(port: int) -> tuple[Answer, Answer, float]:
        reader, writer = await asyncio.open_connection(HOST, port)
        writer.write(_request("/delay/0"))
        first = await _read_answer(reader)
        sent = time.monotonic()
        writer.write(_request("/delay/50"))
        second = await _read_answer(reader)
        waited_s = time.monotonic() - sent
        writer.close()
        return first, second, waited_s

    first, second, waited_s = asyncio.run(_with_stub(scenario))
    assert (first, second) == (Answer(200, b"ok"), Answer(200, b"ok"))
    assert waited_s >= 0.05


def test_the_stub_answers_400_to_a_bad_request_and_keeps_the_connection_open() -> None:
    bad_requests = (
        _request("/delay/abc"),
        _request("/delay/60001"),
        _request("/other/5"),
        b"POST /delay/0 HTTP/1.1\r\nHost: stub\r\n\r\n",
    )

    async def scenario(port: int) -> list[Answer]:
        reader, writer = await asyncio.open_connection(HOST, port)
        answers: list[Answer] = []
        for request in (*bad_requests, _request("/delay/0")):
            writer.write(request)
            answers.append(await _read_answer(reader))
        writer.close()
        return answers

    assert asyncio.run(_with_stub(scenario)) == [Answer(400, b"")] * len(bad_requests) + [Answer(200, b"ok")]


def test_the_stub_closes_the_connection_after_answering_a_connection_close_request() -> None:
    async def scenario(port: int) -> tuple[Answer, bytes]:
        reader, writer = await asyncio.open_connection(HOST, port)
        writer.write(_request("/delay/0", "Connection: close"))
        answer = await _read_answer(reader)
        rest = await _read_to_end(reader)
        writer.close()
        return answer, rest

    assert asyncio.run(_with_stub(scenario)) == (Answer(200, b"ok"), b"")


def test_the_stub_answers_a_waiting_request_after_the_client_ends_its_side() -> None:
    async def scenario(port: int) -> tuple[Answer, bytes]:
        reader, writer = await asyncio.open_connection(HOST, port)
        writer.write(_request("/delay/20"))
        writer.write_eof()
        answer = await _read_answer(reader)
        rest = await _read_to_end(reader)
        writer.close()
        return answer, rest

    assert asyncio.run(_with_stub(scenario)) == (Answer(200, b"ok"), b"")


def test_the_stub_answers_a_head_of_exactly_max_header_bytes() -> None:
    head = PAD_HEAD + b"a" * (MAX_HEADER_BYTES - len(PAD_HEAD) - len(HEAD_END)) + HEAD_END
    assert len(head) == MAX_HEADER_BYTES

    async def scenario(port: int) -> Answer:
        reader, writer = await asyncio.open_connection(HOST, port)
        writer.write(head)
        answer = await _read_answer(reader)
        writer.close()
        return answer

    assert asyncio.run(_with_stub(scenario)) == Answer(200, b"ok")


def test_the_stub_refuses_a_head_longer_than_max_header_bytes_and_closes() -> None:
    unfinished_head = PAD_HEAD + b"a" * (MAX_HEADER_BYTES + 1 - len(PAD_HEAD))

    async def scenario(port: int) -> tuple[Answer, bytes]:
        reader, writer = await asyncio.open_connection(HOST, port)
        writer.write(unfinished_head)
        answer = await _read_answer(reader)
        rest = await _read_to_end(reader)
        writer.close()
        return answer, rest

    assert asyncio.run(_with_stub(scenario)) == (Answer(431, b""), b"")


@pytest.fixture
def stub_url() -> Iterator[str]:
    """The URL of a stub that serves on its own event loop in a thread of the test process."""
    loop = asyncio.new_event_loop()
    server = loop.run_until_complete(start(HOST, 0))
    port = int(server.sockets[0].getsockname()[1])
    thread = threading.Thread(target=loop.run_forever, name="stub", daemon=True)
    thread.start()
    try:
        yield f"http://{HOST}:{port}"
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(ANSWER_TIMEOUT_S)
        server.close()
        server.close_clients()
        loop.run_until_complete(asyncio.wait_for(server.wait_closed(), ANSWER_TIMEOUT_S))
        loop.close()


def _closed_port() -> int:
    """A port that nothing listens on: bound once to get a free number, then closed."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind((HOST, 0))
        return int(probe.getsockname()[1])


def _run_child(
    mode: str, url: str, event_dir: Path, *child_options: str
) -> subprocess.CompletedProcess[str]:
    """Run `JOBS` I/O jobs in `io_body_child.py` with the settings the harness gives a worker."""
    environment = os.environ | {
        ENV_EVENT_DIR: str(event_dir),
        ENV_STUB_URL: url,
        ENV_CPU_LOOPS: "1",
        ENV_CPU_NATIVE_ROUNDS: "1",
    }
    return subprocess.run(
        [sys.executable, str(CHILD_SCRIPT), mode, str(JOBS), *child_options],
        env=environment,
        capture_output=True,
        text=True,
        timeout=CHILD_TIMEOUT_S,
        check=False,
    )


def _events(event_dir: Path) -> tuple[Event, ...]:
    match read_all(event_dir):
        case Ok(value=events):
            return events
        case Err(error=error):
            pytest.fail(f"{event_dir} does not decode: {error!r}")


def _assert_every_job_waited_on_the_stub(events: tuple[Event, ...], kind: TaskKind) -> None:
    started = {event.job_id: event.monotonic_ns for event in events if event.event == EventKind.STARTED}
    finished = {event.job_id: event.monotonic_ns for event in events if event.event == EventKind.FINISHED}
    assert {event.kind for event in events} == {kind}
    assert set(started) == set(finished) == set(range(1, JOBS + 1))
    assert all(finished[job] - started[job] >= IO_DELAY_MS * 1_000_000 for job in started)


def _assert_no_job_finished(events: tuple[Event, ...]) -> None:
    assert [event for event in events if event.event == EventKind.FINISHED] == []


def test_the_async_body_runs_io_jobs_that_wait_on_the_stub(stub_url: str, tmp_path: Path) -> None:
    child = _run_child("async", stub_url, tmp_path)
    assert child.returncode == 0, child.stderr
    assert child.stdout.split() == [str(job) for job in range(1, JOBS + 1)]
    _assert_every_job_waited_on_the_stub(_events(tmp_path), TaskKind.IO_ASYNC)


def test_the_sync_body_runs_io_jobs_on_threads_that_wait_on_the_stub(stub_url: str, tmp_path: Path) -> None:
    child = _run_child("sync", stub_url, tmp_path)
    assert child.returncode == 0, child.stderr
    assert child.stdout.split() == [str(job) for job in range(1, JOBS + 1)]
    _assert_every_job_waited_on_the_stub(_events(tmp_path), TaskKind.IO_BLOCKING)


def test_the_async_body_fails_the_job_when_the_fake_api_refuses_the_connection(tmp_path: Path) -> None:
    url = f"http://{HOST}:{_closed_port()}"
    child = _run_child("async", url, tmp_path)
    assert child.returncode == 1
    failure = (
        rf"IoBodyFailure: job \d+: GET {re.escape(url)}/delay/{IO_DELAY_MS} failed: ClientConnectorError\("
    )
    assert re.search(failure, child.stderr), child.stderr
    _assert_no_job_finished(_events(tmp_path))


def test_the_sync_body_fails_the_job_when_the_fake_api_refuses_the_connection(tmp_path: Path) -> None:
    url = f"http://{HOST}:{_closed_port()}"
    child = _run_child("sync", url, tmp_path)
    assert child.returncode == 1
    failure = (
        rf"IoBodyFailure: job \d+: GET {re.escape(url)}/delay/{IO_DELAY_MS} failed: NewConnectionError\("
    )
    assert re.search(failure, child.stderr), child.stderr
    _assert_no_job_finished(_events(tmp_path))


def test_the_async_body_fails_the_job_when_the_answer_comes_after_the_timeout(
    stub_url: str, tmp_path: Path
) -> None:
    child = _run_child("async", stub_url, tmp_path, str(SHORT_TIMEOUT_MS))
    assert child.returncode == 1
    failure = rf"IoBodyFailure: job \d+: GET {re.escape(stub_url)}/delay/{IO_DELAY_MS} failed: TimeoutError\("
    assert re.search(failure, child.stderr), child.stderr
    _assert_no_job_finished(_events(tmp_path))


def test_the_sync_body_fails_the_job_when_the_answer_comes_after_the_timeout(
    stub_url: str, tmp_path: Path
) -> None:
    child = _run_child("sync", stub_url, tmp_path, str(SHORT_TIMEOUT_MS))
    assert child.returncode == 1
    failure = (
        rf"IoBodyFailure: job \d+: GET {re.escape(stub_url)}/delay/{IO_DELAY_MS} failed: ReadTimeoutError\("
    )
    assert re.search(failure, child.stderr), child.stderr
    _assert_no_job_finished(_events(tmp_path))


def test_the_async_body_fails_the_job_on_a_status_other_than_200(stub_url: str, tmp_path: Path) -> None:
    url = f"{stub_url}/missing"
    child = _run_child("async", url, tmp_path)
    assert child.returncode == 1
    failure = rf"IoBodyFailure: job \d+: GET {re.escape(url)}/delay/{IO_DELAY_MS} returned 400"
    assert re.search(failure, child.stderr), child.stderr
    _assert_no_job_finished(_events(tmp_path))


def test_the_sync_body_fails_the_job_on_a_status_other_than_200(stub_url: str, tmp_path: Path) -> None:
    url = f"{stub_url}/missing"
    child = _run_child("sync", url, tmp_path)
    assert child.returncode == 1
    failure = rf"IoBodyFailure: job \d+: GET {re.escape(url)}/delay/{IO_DELAY_MS} returned 400"
    assert re.search(failure, child.stderr), child.stderr
    _assert_no_job_finished(_events(tmp_path))
