"""Limits of a call: deadline, row and size caps, memory, concurrency and TLS."""

import contextlib
import json
import os
import socket
import threading
import time
import tracemalloc
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import replace

import anyio
import pytest
from mcp.types import CallToolResult
from support import (
    ADMIN,
    BIG_ROWS,
    SCHEMA,
    USERS,
    admin_rows,
    connect,
    data,
    error_text,
    query,
    running_statements,
)

from mysqldb_mcp_server.config import Config
from mysqldb_mcp_server.connection import connect as connect_mysql
from mysqldb_mcp_server.connection import kill
from mysqldb_mcp_server.database import CONCURRENT_CALLS, MAX_RESULT_BYTES, READ_LIMIT

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("user", USERS)
async def test_result_is_truncated_at_the_row_cap_and_the_rest_is_not_read(
    users: dict[str, Config], user: str
) -> None:
    async with connect(users[user], max_rows=5) as client:
        start = time.perf_counter()
        capped = data(await query(client, "SELECT id FROM big"))
        elapsed = time.perf_counter() - start
        exact = data(await query(client, "SELECT id FROM big LIMIT 5"))

    assert (capped["rows"], capped["truncated"]) == ([[1], [2], [3], [4], [5]], True)
    assert (exact["row_count"], exact["truncated"]) == (5, False)
    assert elapsed < 1
    assert running_statements(users[user].user) == 0


async def test_result_is_truncated_at_the_size_cap_with_bounded_memory(
    users: dict[str, Config],
) -> None:
    async with connect(users["reader"], max_rows=BIG_ROWS) as client:
        tracemalloc.start()
        result = data(await query(client, "SELECT payload FROM big"))
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        huge = error_text(await query(client, "SELECT id, REPEAT('a', 30000) AS s FROM big"))

    size = len(json.dumps(result["rows"], ensure_ascii=False).encode())
    assert result["truncated"] is True
    assert MAX_RESULT_BYTES * 0.9 < size <= MAX_RESULT_BYTES
    # The table holds about 100 MB; only a little more than the result is held in memory.
    assert peak < 2 * 1024 * 1024
    assert "The first row is larger than the 24 KB result limit" in huge
    assert "SUBSTRING(column, 1, 200)" in huge


@pytest.mark.parametrize("user", USERS)
@pytest.mark.parametrize(
    "sql",
    [
        # The hint lifts max_execution_time, so only the deadline stops these.
        "SELECT /*+ MAX_EXECUTION_TIME(0) */ SLEEP(10)",
        "SELECT /*+ SET_VAR(max_execution_time = 0) */ MAX(a.id + b.id) FROM big a, big b",
    ],
)
async def test_runaway_statement_is_stopped_on_the_server_at_the_deadline(
    users: dict[str, Config], user: str, sql: str
) -> None:
    async with connect(users[user], query_timeout=1) as client:
        start = time.perf_counter()
        result = await query(client, sql)
        elapsed = time.perf_counter() - start
        after = data(await query(client, "SELECT 1 AS one"))

    assert "ran longer than the 1-second limit and was stopped" in error_text(result)
    assert elapsed < 3
    assert running_statements(users[user].user) == 0
    assert after["rows"] == [[1]]


async def test_concurrent_queries_do_not_clash() -> None:
    async with connect() as client:
        results: list[CallToolResult] = []

        async def run(i: int) -> None:
            results.append(await query(client, f"SELECT {i}, SLEEP(0.2)"))

        async with anyio.create_task_group() as group:
            for i in range(10):
                group.start_soon(run, i)

    assert sorted(data(r)["rows"][0][0] for r in results) == list(range(10))


@pytest.mark.parametrize(
    ("ssl_mode", "fragment"),
    [
        # The server's automatically generated certificate is self-signed.
        ("VERIFY_CA", "certificate verify failed"),
        ("REQUIRED", None),
    ],
)
async def test_ssl_mode_is_applied(ssl_mode: str, fragment: str | None) -> None:
    async with connect(ssl_mode=ssl_mode) as client:
        result = await query(client, "SHOW SESSION STATUS LIKE 'Ssl_version'")

    if fragment is None:
        assert data(result)["rows"][0][1].startswith("TLSv1")
    else:
        assert fragment in error_text(result)


async def test_execute_is_stopped_on_the_server_at_the_deadline(users: dict[str, Config]) -> None:
    async with connect(users["admin"], allow_write=True, query_timeout=1) as client:
        result = await client.call_tool(
            "mysql_execute", {"sql": f"UPDATE {SCHEMA}.items SET name = 'x' WHERE SLEEP(5)"}
        )

    assert "ran longer than the 1-second limit and was stopped. Changes it made" in error_text(
        result
    )
    assert running_statements(ADMIN.user) == 0
    assert admin_rows(f"SELECT name FROM {SCHEMA}.items WHERE id = 1") == [("apple",)]


async def test_wide_rows_are_not_read_into_memory(users: dict[str, Config]) -> None:
    sql = "SELECT REPEAT('a', 20000000) AS a, REPEAT('b', 20000000) AS b, REPEAT('c', 20000000)"
    async with connect(users["reader"]) as client:
        tracemalloc.start()
        result = await query(client, sql)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

    assert "The first row is larger than the 24 KB result limit" in error_text(result)
    assert peak < 3 * READ_LIMIT


async def test_execute_refuses_to_read_a_wide_row(users: dict[str, Config]) -> None:
    async with connect(users["admin"], allow_write=True) as client:
        tracemalloc.start()
        result = await client.call_tool("mysql_execute", {"sql": "SELECT REPEAT('a', 20000000)"})
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

    assert "returned a row larger than 4 MiB, which mysql_execute does not read" in error_text(
        result
    )
    assert peak < 3 * READ_LIMIT


async def test_column_names_count_toward_the_size_cap(users: dict[str, Config]) -> None:
    columns = ", ".join(f"{i} AS `{'c' * 200}{i}`" for i in range(2000))
    async with connect(users["reader"]) as client:
        result = await query(client, f"SELECT {columns} FROM items WHERE 0")

    assert "too many columns, or column names too long" in error_text(result)
    assert len(error_text(result)) < 300


async def test_calls_beyond_the_concurrency_limit_wait_for_a_slot(
    users: dict[str, Config],
) -> None:
    calls = 2 * CONCURRENT_CALLS + 8
    async with connect(users["reader"], query_timeout=3) as client:
        results: list[CallToolResult] = []

        async def run() -> None:
            results.append(await query(client, "SELECT SLEEP(0.5) AS slept"))

        async with anyio.create_task_group() as group:
            for _ in range(calls):
                group.start_soon(run)

    assert [data(r)["rows"] for r in results] == [[[0]]] * calls


async def test_no_call_takes_longer_than_its_timeout_while_the_server_is_busy(
    users: dict[str, Config],
) -> None:
    outcomes: list[str] = []
    durations: list[float] = []
    async with connect(users["reader"], query_timeout=3) as client:

        async def run() -> None:
            start = time.perf_counter()
            result = await query(client, "SELECT SLEEP(2) AS slept")
            durations.append(time.perf_counter() - start)
            # Which calls get a slot just before their deadline depends on timing.
            if not result.is_error:
                outcomes.append("ran")
            elif "The server is busy" in error_text(result):
                outcomes.append("busy")
            elif " s for other calls to finish" in error_text(result):
                outcomes.append("waited")

        async with anyio.create_task_group() as group:
            for _ in range(3 * CONCURRENT_CALLS):
                group.start_soon(run)

    assert len(outcomes) == 3 * CONCURRENT_CALLS
    assert outcomes.count("ran") == CONCURRENT_CALLS
    assert len(set(outcomes)) > 1
    assert set(outcomes) - {"ran"} <= {"busy", "waited"}
    assert max(durations) < 3.5
    assert running_statements(users["reader"].user) == 0


class FreezableProxy:
    """A TCP proxy to MySQL that can stop forwarding, like a server that stops responding.

    It counts the client connections that are still open, so a test can check that the
    server let go of them.
    """

    def __init__(self, target: tuple[str, int]) -> None:
        self._target = target
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port: int = self._listener.getsockname()[1]
        self.frozen = threading.Event()
        self._lock = threading.Condition()
        self._sockets: list[socket.socket] = []
        self.open_clients = 0
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            upstream = None if self.frozen.is_set() else socket.create_connection(self._target)
            with self._lock:
                self.open_clients += 1
                self._sockets += [client] if upstream is None else [client, upstream]
            if upstream is not None:
                threading.Thread(target=self._pump, args=(upstream, client), daemon=True).start()
            threading.Thread(
                target=self._pump,
                args=(client, upstream),
                kwargs={"from_client": True},
                daemon=True,
            ).start()

    def _pump(
        self, source: socket.socket, sink: socket.socket | None, *, from_client: bool = False
    ) -> None:
        """Forward until the source closes; while frozen, swallow everything."""
        with contextlib.suppress(OSError):
            while chunk := source.recv(65536):
                if sink is not None and not self.frozen.is_set():
                    sink.sendall(chunk)
        if from_client:
            with self._lock:
                self.open_clients -= 1
                self._lock.notify_all()

    def wait_closed(self, timeout: float) -> bool:
        """Wait until every client connection is closed."""
        with self._lock:
            return self._lock.wait_for(lambda: self.open_clients == 0, timeout)

    def close(self) -> None:
        self._listener.close()
        for sock in self._sockets:
            sock.close()


@contextmanager
def freezable_proxy() -> Generator[FreezableProxy, None, None]:
    proxy = FreezableProxy((ADMIN.host, ADMIN.port))
    try:
        yield proxy
    finally:
        proxy.close()


async def test_server_that_stops_responding_is_reported_and_let_go(
    users: dict[str, Config],
) -> None:
    reader = users["reader"]
    with freezable_proxy() as proxy:
        config = replace(reader, host="127.0.0.1", port=proxy.port, query_timeout=2)
        async with connect(config) as client:

            async def freeze_soon() -> None:
                await anyio.sleep(1)
                proxy.frozen.set()

            start = time.perf_counter()
            message = ""
            async with anyio.create_task_group() as group:
                group.start_soon(freeze_soon)
                message = error_text(await query(client, "SELECT SLEEP(20)"))
            elapsed = time.perf_counter() - start
        # The statement's connection is cut at once; the one that tried to kill it times out.
        all_closed = await anyio.to_thread.run_sync(proxy.wait_closed, 10)
    for (thread_id,) in admin_rows(
        "SELECT id FROM performance_schema.processlist WHERE user = %s", (reader.user,)
    ):
        admin_rows(f"KILL {thread_id}")

    assert "MySQL did not respond to the request to stop it, so it may still be running" in message
    assert elapsed < 10
    assert all_closed


@pytest.mark.skipif(
    not os.environ.get("MYSQL_TEST_SSL_CA"),
    reason="needs MYSQL_TEST_SSL_CA, a CA that signed the server's certificate for 127.0.0.1",
)
@pytest.mark.parametrize(
    ("ssl_mode", "host", "fragment"),
    [
        ("VERIFY_IDENTITY", "127.0.0.1", None),
        ("VERIFY_CA", "127.0.0.2", None),
        ("VERIFY_IDENTITY", "127.0.0.2", "IP address mismatch"),
    ],
)
async def test_certificates_from_the_given_ca_are_verified(
    ssl_mode: str, host: str, fragment: str | None
) -> None:
    ca = os.environ["MYSQL_TEST_SSL_CA"]
    async with connect(ssl_mode=ssl_mode, ssl_ca=ca, host=host) as client:
        result = await query(client, "SHOW SESSION STATUS LIKE 'Ssl_version'")

    if fragment is None:
        assert data(result)["rows"][0][1].startswith("TLSv1")
    else:
        assert fragment in error_text(result)


def test_kill_only_acts_on_the_server_the_session_is_on(users: dict[str, Config]) -> None:
    config = users["reader"]
    session = connect_mysql(config)
    try:
        thread_id, server_uuid = session.identity()

        elsewhere = kill(config, thread_id, "00000000-0000-0000-0000-000000000000")
        alive = session.rows("SELECT 1")
        here = kill(config, thread_id, server_uuid)
        gone = admin_rows(
            "SELECT COUNT(*) FROM performance_schema.processlist WHERE id = %s", (thread_id,)
        )
    finally:
        session.shutdown()

    assert (elsewhere, alive) == (False, [(1,)])
    assert (here, gone) == (True, [(0,)])
