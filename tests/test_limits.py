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
from mcp import Client
from mcp.client.stdio import StdioServerParameters
from mcp.types import CallToolResult
from mysql.connector.connection import MySQLConnection
from mysql.connector.errors import Error as MySQLError
from support import (
    ADMIN,
    BIG_ROWS,
    HEAVY_TAIL,
    SCHEMA,
    USERS,
    admin_rows,
    connect,
    data,
    error_text,
    query,
    running_statements,
    server_command,
    server_env,
)

from mysqldb_mcp_server.config import Config
from mysqldb_mcp_server.connection import KILL_TIMEOUT, ConnectGate, kill
from mysqldb_mcp_server.connection import connect as connect_mysql
from mysqldb_mcp_server.database import CONCURRENT_CALLS, STOP_SECONDS
from mysqldb_mcp_server.results import (
    EXECUTE_ROW_LIMIT,
    MAX_RESULT_BYTES,
    METADATA_READ_LIMIT,
    ROWS_READ_LIMIT,
)

# What mysql_query may read from MySQL per call.
QUERY_READ_LIMIT = METADATA_READ_LIMIT + ROWS_READ_LIMIT

pytestmark = pytest.mark.anyio

TLS_STRESS_CALLS = int(os.environ.get("MYSQL_TEST_TLS_STRESS_CALLS", "320"))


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


@pytest.mark.parametrize("user", USERS)
async def test_statement_that_goes_on_computing_after_a_full_result_is_stopped(
    users: dict[str, Config], user: str
) -> None:
    async with connect(users[user], max_rows=5) as client:
        start = time.perf_counter()
        result = data(await query(client, HEAVY_TAIL))
        elapsed = time.perf_counter() - start

    assert (result["row_count"], result["truncated"]) == (5, True)
    assert elapsed < 1
    assert running_statements(users[user].user) == 0


async def test_statements_being_stopped_count_toward_the_concurrency_limit(
    users: dict[str, Config],
) -> None:
    reader = users["reader"]
    most = 0
    done = threading.Event()

    def watch() -> None:
        nonlocal most
        sql = "SELECT COUNT(*) FROM performance_schema.processlist WHERE user = %s"
        while not done.is_set():
            # Statements other than the KILLs that stop them.
            statements = sql + " AND command = 'Query' AND info NOT LIKE 'KILL %%'"
            most = max(most, admin_rows(statements, (reader.user,))[0][0])
            time.sleep(0.05)

    watcher = threading.Thread(target=watch)
    watcher.start()
    try:
        async with connect(reader, max_rows=5) as client:
            results: list[CallToolResult] = []

            async def run() -> None:
                results.append(await query(client, HEAVY_TAIL))

            async with anyio.create_task_group() as group:
                for _ in range(3 * CONCURRENT_CALLS):
                    group.start_soon(run)
    finally:
        done.set()
        watcher.join()

    assert [data(r)["truncated"] for r in results] == [True] * (3 * CONCURRENT_CALLS)
    assert 0 < most <= CONCURRENT_CALLS
    assert running_statements(reader.user) == 0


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
    assert peak < 4 * QUERY_READ_LIMIT


async def test_concurrent_wide_rows_stay_within_the_read_limit(users: dict[str, Config]) -> None:
    """Calls that refuse a wide row hold only their read limit, even all at once.

    Reading the 4 MB row each call is offered would take over 200 MB here.
    """
    async with connect(users["reader"]) as client:
        messages: list[str] = []

        async def run() -> None:
            result = await query(client, "SELECT REPEAT('x', 4 * 1024 * 1024) AS x")
            messages.append(error_text(result))

        tracemalloc.start()
        async with anyio.create_task_group() as group:
            for _ in range(CONCURRENT_CALLS * 2):
                group.start_soon(run)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

    assert all("The first row is larger" in message for message in messages)
    assert peak < CONCURRENT_CALLS * 4 * QUERY_READ_LIMIT


async def test_execute_refuses_to_read_a_wide_row(users: dict[str, Config]) -> None:
    async with connect(users["admin"], allow_write=True) as client:
        tracemalloc.start()
        result = await client.call_tool("mysql_execute", {"sql": "SELECT REPEAT('a', 20000000)"})
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

    assert "returned a row larger than 1 MiB, which mysql_execute does not read" in error_text(
        result
    )
    assert peak < 4 * EXECUTE_ROW_LIMIT


@pytest.mark.parametrize("count", [150, 600, 634, 635, 636, 1100, 1200, 2000])
async def test_column_names_count_toward_the_size_cap(users: dict[str, Config], count: int) -> None:
    # Around 1,100 such columns their definitions fill the read limit for them.
    columns = ", ".join(f"{i} AS `{'c' * 200}{i}`" for i in range(count))
    async with connect(users["reader"]) as client:
        result = await query(client, f"SELECT {columns} FROM items")
        after = data(await query(client, "SELECT 1 AS one"))

    assert error_text(result).endswith(
        "The result has too many columns, or column names too long, to return; select fewer."
    )
    assert after["rows"] == [[1]]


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
            elif "other calls to finish" in error_text(result):
                outcomes.append("waited")

        async with anyio.create_task_group() as group:
            for _ in range(3 * CONCURRENT_CALLS):
                group.start_soon(run)

    assert len(outcomes) == 3 * CONCURRENT_CALLS
    assert outcomes.count("ran") == CONCURRENT_CALLS
    assert len(set(outcomes)) > 1
    assert set(outcomes) - {"ran"} <= {"busy", "waited"}
    # A call stopped at its deadline also waits a moment before its session is killed.
    assert max(durations) < 4.5
    assert running_statements(users["reader"].user) == 0


class FreezableProxy:
    """A TCP proxy to MySQL that can stop forwarding, like a server that stops responding.

    It counts the client connections that are still open, so a test can check that the
    server let go of them.
    """

    def __init__(self, target: tuple[str, int], *, connect_delay: float = 0) -> None:
        self._target = target
        self._connect_delay = connect_delay
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port: int = self._listener.getsockname()[1]
        self.frozen = threading.Event()
        self._lock = threading.Condition()
        self._sockets: list[socket.socket] = []
        self.open_clients = 0
        self.most_open = 0
        self.accepted = 0
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            with self._lock:
                self.open_clients += 1
                self.most_open = max(self.most_open, self.open_clients)
                self.accepted += 1
                self._sockets.append(client)
            threading.Thread(target=self._serve, args=(client,), daemon=True).start()

    def _serve(self, client: socket.socket) -> None:
        """Connect to MySQL, after the delay, and forward both ways."""
        time.sleep(self._connect_delay)
        upstream = None if self.frozen.is_set() else socket.create_connection(self._target)
        if upstream is not None:
            with self._lock:
                self._sockets.append(upstream)
            threading.Thread(target=self._pump, args=(upstream, client), daemon=True).start()
        self._pump(client, upstream, from_client=True)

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
def freezable_proxy(connect_delay: float = 0) -> Generator[FreezableProxy, None, None]:
    proxy = FreezableProxy((ADMIN.host, ADMIN.port), connect_delay=connect_delay)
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

    assert "It could not be stopped (MySQL did not respond), so it may still be running" in message
    # The timeout, then at most STOP_SECONDS to try stopping the statement.
    assert elapsed < 2 + STOP_SECONDS + 0.5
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
    gate = ConnectGate()
    session = connect_mysql(config, gate)
    try:
        thread_id, server_uuid = session.identity()

        elsewhere = kill(config, gate, thread_id, "00000000-0000-0000-0000-000000000000")
        alive = session.rows("SELECT 1")
        here = kill(config, gate, thread_id, server_uuid)
        gone = admin_rows(
            "SELECT COUNT(*) FROM performance_schema.processlist WHERE id = %s", (thread_id,)
        )
    finally:
        session.shutdown()

    assert (elsewhere, alive) == ("a new connection reached another MySQL server", [(1,)])
    assert (here, gone) == (None, [(0,)])


@pytest.mark.parametrize(
    ("sql", "query_timeout", "calls", "expected"),
    [
        # Rows too large to read: the call stops reading while MySQL is still sending.
        ("SELECT REPEAT('x', 5 * 1024 * 1024) AS x", 300, TLS_STRESS_CALLS, "The first row"),
        # Rows streaming slowly past the deadline: the call stops the statement.
        (
            "SELECT id, REPEAT('x', 100) AS x, SLEEP(0.05) FROM big LIMIT 200",
            2,
            3 * CONCURRENT_CALLS,
            "limit",
        ),
    ],
)
async def test_stopping_reads_over_tls_leaves_other_connections_intact(
    users: dict[str, Config], sql: str, query_timeout: int, calls: int, expected: str
) -> None:
    """Stopping statements must not corrupt other clients' TLS connections.

    Killing a session while MySQL is blocked writing TLS data to it can make MySQL write that
    data into other, newly opened connections, so a session is only killed after its socket
    was closed. MYSQL_TEST_TLS_STRESS_CALLS raises the number of calls for a longer run.
    """
    reader = users["reader"]
    stop = threading.Event()
    failures: list[str] = []
    opened = 0

    def other_client() -> None:
        nonlocal opened
        while not stop.is_set():
            try:
                connection = MySQLConnection(
                    host=reader.host, port=reader.port, user=reader.user, password=reader.password
                )
                connection.cmd_query("SELECT 1")
                connection.get_rows()
                connection.close()
                opened += 1
            except (MySQLError, OSError) as exc:
                failures.append(str(exc))

    thread = threading.Thread(target=other_client)
    thread.start()
    try:
        async with connect(reader, query_timeout=query_timeout) as client:
            messages: list[str] = []

            async def run() -> None:
                messages.append(error_text(await query(client, sql)))

            async with anyio.create_task_group() as group:
                for _ in range(calls):
                    group.start_soon(run)
    finally:
        stop.set()
        thread.join()

    # Calls that queued behind others may run out of time before they run.
    allowed = (expected, "The server is busy", "for other calls to finish")
    unexpected = [m for m in messages if not any(part in m for part in allowed)]
    assert (unexpected, failures) == ([], [])
    assert opened > 0
    assert running_statements(reader.user) == 0


def handshake_without_tls() -> bytes:
    """A MySQL server greeting that does not offer TLS, as a stripping attacker would send."""
    # CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION and CLIENT_PLUGIN_AUTH, but not CLIENT_SSL.
    capabilities = 0x0200 | 0x8000 | 0x80000
    scramble = b"abcdefghijklmnopqrst"
    payload = (
        b"\x0a8.4.0-fake\x00"
        + (1).to_bytes(4, "little")
        + scramble[:8]
        + b"\x00"
        + (capabilities & 0xFFFF).to_bytes(2, "little")
        + b"\xff"
        + (2).to_bytes(2, "little")
        + (capabilities >> 16).to_bytes(2, "little")
        + bytes([len(scramble) + 1])
        + bytes(10)
        + scramble[8:]
        + b"\x00mysql_native_password\x00"
    )
    return len(payload).to_bytes(3, "little") + b"\x00" + payload


@pytest.mark.parametrize(
    ("ssl_mode", "sends_credentials"), [("REQUIRED", False), ("PREFERRED", True)]
)
async def test_required_refuses_a_server_without_tls_before_authenticating(
    ssl_mode: str, sends_credentials: bool
) -> None:
    listener = socket.create_server(("127.0.0.1", 0))
    received: list[bytes] = []

    def serve() -> None:
        client, _ = listener.accept()
        with client:
            client.sendall(handshake_without_tls())
            client.settimeout(2)
            with contextlib.suppress(OSError):
                while chunk := client.recv(4096):
                    received.append(chunk)

    thread = threading.Thread(target=serve)
    thread.start()
    config = replace(ADMIN, port=listener.getsockname()[1], ssl_mode=ssl_mode, query_timeout=3)
    try:
        async with connect(config) as client:
            message = error_text(await query(client, "SELECT 1"))
    finally:
        thread.join()
        listener.close()

    assert bool(received) is sends_credentials
    if not sends_credentials:
        assert "The server does not offer TLS, which REQUIRED needs." in message


async def test_no_connection_is_opened_for_a_while_after_one_failed(
    users: dict[str, Config],
) -> None:
    with freezable_proxy() as proxy:
        proxy.frozen.set()
        config = replace(users["reader"], host="127.0.0.1", port=proxy.port, query_timeout=1)
        async with connect(config) as client:
            first = error_text(await query(client, "SELECT 1"))
            # The attempt itself fails at its own timeout, a little after the call's deadline.
            await anyio.sleep(KILL_TIMEOUT + 0.5)
            start = time.perf_counter()
            second = error_text(await query(client, "SELECT 1"))
            elapsed = time.perf_counter() - start
        accepted = proxy.accepted

    assert "Timed out connecting to MySQL" in first
    assert "did not accept a recent connection, so none is opened for a while" in second
    assert "max_connect_errors" in second
    assert elapsed < 0.2
    # No connection to kill anything was opened either, as the first never got that far.
    assert accepted == 1


@pytest.mark.parametrize(
    ("account", "sql", "connections"),
    [
        # Read to the end: nothing to stop.
        ("reader", "SELECT name FROM items", 1),
        # Refused before the statement is sent: nothing to stop.
        ("admin", "SELECT 1", 1),
        # Cut short: the session is killed from a second connection.
        ("reader", "SELECT id FROM big", 2),
    ],
)
async def test_a_kill_connection_is_only_opened_for_a_statement_that_may_be_running(
    users: dict[str, Config], account: str, sql: str, connections: int
) -> None:
    with freezable_proxy() as proxy:
        # The admin account is not read-only; with writes disallowed, mysql_query refuses it.
        config = replace(users[account], port=proxy.port, allow_write=False, max_rows=5)
        async with connect(config) as client:
            await query(client, sql)
        accepted = proxy.accepted

    assert accepted == connections


async def test_shutting_down_stops_cut_short_statements_first(users: dict[str, Config]) -> None:
    """A client that closes the server right after a cut-short result must not leave it running."""
    command = server_command()
    env = {**server_env(users["reader"]), "MYSQL_MAX_ROWS": "5"}
    params = StdioServerParameters(command=command[0], args=command[1:], env=env)
    async with Client(params) as client:
        result = data(await query(client, HEAVY_TAIL))

    assert result["truncated"] is True
    assert running_statements(users["reader"].user) == 0


async def test_cancelled_calls_count_toward_the_concurrency_limit(
    users: dict[str, Config],
) -> None:
    """A call the client cancels holds its slot until its session is over.

    MySQL answers each connection only after a second here, so every cancelled call would
    otherwise leave a connection behind while new calls open more.
    """
    with freezable_proxy(connect_delay=1) as proxy:
        config = replace(users["reader"], port=proxy.port)
        async with connect(config) as client:
            # One after the other, each cancelled long before MySQL answers.
            for _ in range(4 * CONCURRENT_CALLS):
                with anyio.move_on_after(0.02):
                    await query(client, "SELECT 1")
        most_open = proxy.most_open
        all_closed = await anyio.to_thread.run_sync(proxy.wait_closed, 10)

    # The proxy notices a closed connection a moment after the slot is free again; without the
    # limit, this opens about three times as many.
    assert 0 < most_open <= CONCURRENT_CALLS + 2
    assert all_closed
