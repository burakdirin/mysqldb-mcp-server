"""Shared helpers for the end-to-end tests.

Connection details come from the MYSQL_* environment variables (host 127.0.0.1 and user root
unless set), so CI can point them at a service container. That account must be fully
privileged, as root is: the tests create a schema, a routine and users.
"""

import contextlib
import os
import secrets
import shlex
import socket
import threading
import time
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from typing import Any

from mcp import Client
from mcp.types import CallToolResult
from mysql.connector.connection import MySQLConnection

from mysqldb_mcp_server import build_server
from mysqldb_mcp_server.config import Config

# A privileged account may only be used with writes allowed, as the server checks on every
# mysql_query call; its mysql_query still runs in a read-only transaction.
ADMIN = replace(
    Config.from_env({"MYSQL_HOST": "127.0.0.1", "MYSQL_USER": "root", **os.environ}),
    allow_write=True,
)
SCHEMA = f"mcp_test_{secrets.token_hex(4)}"
BIG_ROWS = 100_000
USERS = ["reader", "admin"]
# The first branch sends more than a 5-row result can hold (80 KB, enough for MySQL to flush its
# network buffer); the second then scans without sending anything, with no time limit.
HEAVY_TAIL = (
    "SELECT /*+ SET_VAR(max_execution_time = 0) */ REPEAT('x', 4000) AS x FROM big"
    " WHERE id <= 20 UNION ALL SELECT MAX(a.id + b.id) FROM big a, big b"
)


def admin_connection() -> MySQLConnection:
    return MySQLConnection(
        host=ADMIN.host, port=ADMIN.port, user=ADMIN.user, password=ADMIN.password
    )


def admin_rows(sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
    connection = admin_connection()
    try:
        cursor = connection.cursor()
        cursor.execute(sql, params)
        return cursor.fetchall() if cursor.description else []
    finally:
        connection.close()


@asynccontextmanager
async def connect(config: Config = ADMIN, **overrides: Any) -> AsyncGenerator[Client, None]:
    async with Client(build_server(replace(config, **overrides)), raise_exceptions=True) as client:
        yield client


async def query(client: Client, sql: str) -> CallToolResult:
    return await client.call_tool("mysql_query", {"sql": sql})


def data(result: CallToolResult) -> dict[str, Any]:
    assert not result.is_error, result.content
    assert result.structured_content is not None
    return result.structured_content


def error_text(result: CallToolResult) -> str:
    assert result.is_error
    return "".join(block.text for block in result.content if block.type == "text")


def item_count() -> int:
    return admin_rows(f"SELECT COUNT(*) FROM {SCHEMA}.items")[0][0]


def running_statements(user: str) -> int:
    """Statements of this account still running on the server, after a moment to wind down."""
    sql = (
        "SELECT COUNT(*) FROM performance_schema.processlist"
        " WHERE user = %s AND command = 'Query' AND id <> CONNECTION_ID()"
    )
    count = admin_rows(sql, (user,))[0][0]
    for _ in range(20):
        if count == 0:
            break
        time.sleep(0.1)
        count = admin_rows(sql, (user,))[0][0]
    return count


def server_command() -> list[str]:
    """How to start the server. CI points MYSQL_MCP_COMMAND at the wheel and the image."""
    return shlex.split(os.environ.get("MYSQL_MCP_COMMAND", "mysqldb-mcp-server"))


def server_env(config: Config) -> dict[str, str]:
    return {
        **os.environ,
        "MYSQL_HOST": config.host,
        "MYSQL_PORT": str(config.port),
        "MYSQL_USER": config.user,
        "MYSQL_PASSWORD": config.password,
        "MYSQL_DATABASE": config.database or "",
        "MYSQL_ALLOW_WRITE": "false",
    }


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
