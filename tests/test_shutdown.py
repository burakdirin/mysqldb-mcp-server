"""Shutting the server down by signal: statements are stopped first, within a bound.

The server runs as a client would start it, from MYSQL_MCP_COMMAND if set, and is spoken to
over a raw pipe, so that a signal can be sent while stdin stays open.
"""

import json
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import replace
from typing import IO, Any

import pytest
from support import (
    HEAVY_TAIL,
    admin_rows,
    freezable_proxy,
    running_statements,
    server_command,
    server_env,
)

from mysqldb_mcp_server.config import Config
from mysqldb_mcp_server.connection import KILL_SECONDS, ConnectGate, kill
from mysqldb_mcp_server.database import SHUTDOWN_SECONDS
from mysqldb_mcp_server.session import STOP_SECONDS

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")


class StdioServer:
    """The server in a child process, with stdin, stdout and stderr as pipes."""

    def __init__(self, env: dict[str, str]) -> None:
        self.process = subprocess.Popen(  # noqa: S603 - the command is the server under test
            server_command(),
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.stdin = _stream(self.process.stdin)
        self.stdout = _stream(self.process.stdout)
        self.send(
            id=0,
            method="initialize",
            params={
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "1"},
            },
        )
        self.stdout.readline()
        self.send(method="notifications/initialized")

    def send(self, **message: Any) -> None:
        self.stdin.write(json.dumps({"jsonrpc": "2.0", **message}) + "\n")
        self.stdin.flush()

    def call(self, request_id: int, sql: str) -> None:
        arguments = {"name": "mysql_query", "arguments": {"sql": sql}}
        self.send(id=request_id, method="tools/call", params=arguments)

    def signal_and_wait(self, *signals: int, timeout: float) -> tuple[int, list[Any], str, float]:
        """Send the signals, then return exit status, responses, stderr and seconds taken.

        Stdin stays open: the signals alone must end the process.
        """
        start = time.perf_counter()
        for number in signals:
            self.process.send_signal(number)
            time.sleep(0.1)
        try:
            status = self.process.wait(timeout=timeout)
        finally:
            if self.process.poll() is None:
                self.process.kill()
        elapsed = time.perf_counter() - start
        # Read through the text buffers: communicate() would skip what readline() buffered.
        output, errors = self.stdout.read(), _stream(self.process.stderr).read()
        return status, [json.loads(line) for line in output.splitlines()], errors, elapsed


def _stream(stream: IO[str] | None) -> IO[str]:
    assert stream is not None
    return stream


@contextmanager
def stdio_server(config: Config, **env: str) -> Generator[StdioServer, None, None]:
    server = StdioServer({**server_env(config), **env})
    try:
        yield server
    finally:
        if server.process.poll() is None:
            server.process.kill()
            server.process.communicate()


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT, signal.SIGHUP])
def test_a_signal_stops_statements_and_exits_cleanly(users: dict[str, Config], number: int) -> None:
    reader = users["reader"]
    with stdio_server(reader, MYSQL_MAX_ROWS="5") as server:
        server.call(1, HEAVY_TAIL)
        cut_short = json.loads(server.stdout.readline())
        server.call(2, "SELECT /*+ MAX_EXECUTION_TIME(0) */ SLEEP(30)")
        time.sleep(0.5)
        status, responses, errors, elapsed = server.signal_and_wait(number, timeout=15)

    assert cut_short["result"]["structuredContent"]["truncated"] is True
    assert status == 0
    assert "Traceback" not in errors
    assert elapsed < STOP_SECONDS + 2
    # The call in flight was answered before the process exited.
    assert [response["id"] for response in responses] == [2]
    assert running_statements(reader.user) == 0


def test_a_second_signal_exits_at_once(users: dict[str, Config]) -> None:
    reader = users["reader"]
    with stdio_server(reader) as server:
        server.call(1, "SELECT /*+ MAX_EXECUTION_TIME(0) */ SLEEP(30)")
        time.sleep(0.5)
        status, _, errors, elapsed = server.signal_and_wait(
            signal.SIGTERM, signal.SIGINT, timeout=15
        )
    # A forced exit may leave the statement running.
    for (thread_id,) in admin_rows(
        "SELECT id FROM performance_schema.processlist WHERE user = %s", (reader.user,)
    ):
        admin_rows(f"KILL {thread_id}")

    assert status == 1
    assert "Traceback" not in errors
    assert elapsed < 1.5


def test_a_signal_does_not_wait_long_for_a_server_that_does_not_answer(
    users: dict[str, Config],
) -> None:
    with freezable_proxy() as proxy:
        proxy.frozen.set()
        # Writes are allowed, so the server does not connect at startup.
        config = replace(users["admin"], port=proxy.port)
        with stdio_server(config, MYSQL_ALLOW_WRITE="true") as server:
            server.call(1, "SELECT 1")
            time.sleep(0.5)
            status, _, errors, elapsed = server.signal_and_wait(signal.SIGTERM, timeout=30)

    assert status == 0
    assert "Traceback" not in errors
    assert elapsed < SHUTDOWN_SECONDS + 2


def test_killing_a_session_is_bounded_against_a_trickling_server() -> None:
    """A server that sends one byte at a time never trips a per-read timeout."""
    listener = socket.create_server(("127.0.0.1", 0))
    done = threading.Event()

    def trickle() -> None:
        client, _ = listener.accept()
        with client:
            client.sendall(b"\xff\xff\x00\x00")  # A 64 KB packet, which never arrives.
            while not done.wait(0.5):
                client.sendall(b"x")

    thread = threading.Thread(target=trickle)
    thread.start()
    config = Config(host="127.0.0.1", user="nobody", port=listener.getsockname()[1])
    try:
        start = time.perf_counter()
        reason = kill(config, ConnectGate(), 1, "server-uuid")
        elapsed = time.perf_counter() - start
    finally:
        done.set()
        thread.join()
        listener.close()

    assert reason == "MySQL did not respond"
    assert elapsed < KILL_SECONDS + 1


def test_a_failure_of_the_mcp_server_ends_the_process_with_its_traceback(
    users: dict[str, Config],
) -> None:
    """The signal handling must not keep the process alive when serving fails."""
    script = (
        "import anyio\n"
        "from mcp.server import MCPServer\n"
        "from mysqldb_mcp_server import main\n"
        "async def fail(self):\n"
        "    await anyio.sleep(0.5)\n"
        "    raise RuntimeError('serving failed')\n"
        "MCPServer.run_stdio_async = fail\n"
        "main()\n"
    )
    started = subprocess.run(  # noqa: S603 - this interpreter, running the server under test
        [sys.executable, "-c", script],
        env=server_env(users["reader"]),
        stdin=subprocess.PIPE,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )

    assert started.returncode == 1
    assert "RuntimeError: serving failed" in started.stderr
