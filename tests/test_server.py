"""End-to-end tests: an MCP client talking to the server and a real MySQL.

Connection details come from the MYSQL_* environment variables (host 127.0.0.1 and user root
unless set), so CI can point them at a service container. That account must be fully
privileged, as root is: the tests create a schema and a least-privilege user, and check that
mysql_query stays read-only for both accounts.
"""

import json
import os
import secrets
import shlex
import time
import tracemalloc
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

import anyio
import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters
from mcp.types import CallToolResult
from mysql.connector.connection import MySQLConnection

from mysqldb_mcp_server import build_server
from mysqldb_mcp_server.config import Config
from mysqldb_mcp_server.database import MAX_RESULT_BYTES

pytestmark = pytest.mark.anyio

ADMIN = Config.from_env({"MYSQL_HOST": "127.0.0.1", "MYSQL_USER": "root", **os.environ})
SCHEMA = f"mcp_test_{secrets.token_hex(4)}"
BIG_ROWS = 100_000
USERS = ["reader", "admin"]


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def admin_connection() -> MySQLConnection:
    return MySQLConnection(
        host=ADMIN.host, port=ADMIN.port, user=ADMIN.user, password=ADMIN.password
    )


def admin_rows(sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
    connection = admin_connection()
    try:
        cursor = connection.cursor()
        cursor.execute(sql, params)
        return cursor.fetchall()
    finally:
        connection.close()


SETUP = [
    f"CREATE DATABASE {SCHEMA}",
    f"CREATE TABLE {SCHEMA}.items (id INT PRIMARY KEY, name VARCHAR(20))",
    f"INSERT INTO {SCHEMA}.items VALUES (1, 'apple'), (2, 'pear'), (3, 'plum')",
    f"""CREATE FUNCTION {SCHEMA}.add_item() RETURNS INT DETERMINISTIC MODIFIES SQL DATA
        BEGIN INSERT INTO {SCHEMA}.items VALUES (99, 'injected'); RETURN 1; END""",
    f"CREATE TABLE {SCHEMA}.big (id INT PRIMARY KEY, payload VARCHAR(1000))",
    "SET SESSION cte_max_recursion_depth = 1000000",
    f"""INSERT INTO {SCHEMA}.big WITH RECURSIVE seq (n) AS
        (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < {BIG_ROWS})
        SELECT n, REPEAT('x', 1000) FROM seq""",
    # Zero dates need a lenient sql_mode to be stored.
    "SET SESSION sql_mode = ''",
    f"""CREATE TABLE {SCHEMA}.typed (
        dec_col DECIMAL(30, 10), big_unsigned BIGINT UNSIGNED, small INT, year_col YEAR,
        float_col FLOAT, double_col DOUBLE, date_col DATE, zero_date DATE,
        datetime_col DATETIME(3), timestamp_col TIMESTAMP(6) NULL, time_col TIME,
        long_time TIME(1), json_col JSON, bit_col BIT(64), small_bit BIT(3),
        set_col SET('a', 'b', 'c'), enum_col ENUM('x', 'y'), text_col TEXT,
        binary_col BINARY(4), blob_col BLOB, geometry_col GEOMETRY, null_col INT)""",
    f"""INSERT INTO {SCHEMA}.typed VALUES (
        '12345678901234567890.0123456789', 18446744073709551615, -42, 2024,
        1.5, 0.1, '2024-02-29', '0000-00-00',
        '2024-02-29 13:14:15.123', '2024-02-29 13:14:15.123456', '-01:30:00',
        '838:59:59.5', '{{"big": 12345678901234567890, "f": 0.5, "list": [1, null]}}',
        b'1111111111111111111111111111111111111111111111111111111111111111', b'101',
        'a,c', 'y', 'ğ', 'ab', x'00ff', ST_GeomFromText('POINT(1 2)'), NULL)""",
]

TYPED_COLUMNS = [
    "DECIMAL", "BIGINT UNSIGNED", "INT", "YEAR", "FLOAT", "DOUBLE", "DATE", "DATE",
    "DATETIME", "TIMESTAMP", "TIME", "TIME", "JSON", "BIT", "BIT", "SET", "ENUM", "TEXT",
    "BINARY", "BLOB", "GEOMETRY", "INT",
]  # fmt: skip
TYPED_ROW = [
    "12345678901234567890.0123456789",
    "18446744073709551615",
    -42,
    2024,
    1.5,
    0.1,
    "2024-02-29",
    "0000-00-00",
    "2024-02-29T13:14:15.123",
    "2024-02-29T13:14:15.123456",
    "-01:30:00",
    "838:59:59.0",
    {"big": "12345678901234567890", "f": 0.5, "list": [1, None]},
    "18446744073709551615",
    5,
    "a,c",
    "y",
    "ğ",
    "0x61620000",
    "0x00ff",
    "0x000000000101000000000000000000f03f0000000000000040",
    None,
]


@pytest.fixture(scope="module")
def users() -> Generator[dict[str, Config], None, None]:
    """The schema under test, and Configs for a least-privilege and a privileged account."""
    reader = f"mcp_test_reader_{secrets.token_hex(4)}"
    password = secrets.token_hex(16)
    connection = admin_connection()
    cursor = connection.cursor()
    try:
        for statement in SETUP:
            cursor.execute(statement)
        connection.commit()
        cursor.execute(f"CREATE USER '{reader}'@'%' IDENTIFIED BY '{password}'")
        # The grants the README recommends.
        cursor.execute(f"GRANT SELECT, SHOW VIEW ON {SCHEMA}.* TO '{reader}'@'%'")
        yield {
            "reader": replace(ADMIN, user=reader, password=password, database=SCHEMA),
            "admin": replace(ADMIN, database=SCHEMA),
        }
    finally:
        cursor.execute(f"DROP USER IF EXISTS '{reader}'@'%'")
        cursor.execute(f"DROP DATABASE IF EXISTS {SCHEMA}")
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


async def test_only_query_tool_is_listed_by_default() -> None:
    async with connect() as client:
        tools = (await client.list_tools()).tools

    assert [t.name for t in tools] == ["mysql_query"]
    annotations = tools[0].annotations
    assert annotations is not None
    assert (annotations.read_only_hint, annotations.open_world_hint) == (True, False)
    assert tools[0].output_schema is not None


async def test_execute_tool_is_listed_when_writes_are_allowed() -> None:
    async with connect(allow_write=True) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}

    assert set(tools) == {"mysql_query", "mysql_execute"}
    annotations = tools["mysql_execute"].annotations
    assert annotations is not None
    assert (annotations.read_only_hint, annotations.destructive_hint) == (False, True)


@pytest.mark.parametrize("user", USERS)
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT name FROM items ORDER BY id",
        f"SELECT name FROM {SCHEMA}.items ORDER BY id",
        "-- note\n(WITH x AS (SELECT name, id FROM items) SELECT name FROM x ORDER BY id)",
    ],
)
async def test_reading_statements_return_rows(
    users: dict[str, Config], user: str, sql: str
) -> None:
    async with connect(users[user]) as client:
        result = data(await query(client, sql))

    assert result["columns"] == [{"name": "name", "type": "VARCHAR"}]
    assert result["rows"] == [["apple"], ["pear"], ["plum"]]
    assert (result["row_count"], result["truncated"]) == (3, False)


@pytest.mark.parametrize("user", USERS)
@pytest.mark.parametrize(
    "sql",
    [
        f"SHOW TABLES FROM {SCHEMA}",
        "DESCRIBE items",
        "EXPLAIN SELECT * FROM items",
        "EXPLAIN ANALYZE SELECT * FROM items",
        "VALUES ROW(1, 2)",
        "TABLE items",
        "SELECT /*+ MAX_EXECUTION_TIME(1000) */ COUNT(*) FROM items",
    ],
)
async def test_metadata_and_other_reads_work(users: dict[str, Config], user: str, sql: str) -> None:
    async with connect(users[user]) as client:
        result = data(await query(client, sql))

    assert result["row_count"] > 0


@pytest.mark.parametrize("user", USERS)
@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("DELETE FROM items", "mysql_query only runs one statement that starts with SELECT"),
        ("SET SESSION transaction_read_only = OFF", "need mysql_execute"),
        ("/* SELECT */ DELETE FROM items", "need mysql_execute"),
        ("SELECT 1 /*!, (SELECT add_item()) */", "executable comments"),
        ("SELECT * FROM items INTO OUTFILE '/var/lib/mysql-files/x.txt'", "OUTFILE"),
        ("SELECT 1; DELETE FROM items", "MySQL error 1064"),
    ],
)
async def test_query_tool_refuses_writes_before_they_reach_mysql(
    users: dict[str, Config], user: str, sql: str, message: str
) -> None:
    async with connect(users[user]) as client:
        result = await query(client, sql)

    assert message in error_text(result)
    assert item_count() == 3


@pytest.mark.parametrize(
    "sql",
    [
        "WITH x AS (SELECT 1) DELETE FROM items WHERE id IN (SELECT * FROM x)",
        "EXPLAIN ANALYZE DELETE FROM items",
        "SELECT * FROM items FOR UPDATE",
        "SELECT add_item()",
        "SELECT /*+ SET_VAR(transaction_read_only = OFF) */ add_item()",
        "SELECT * FROM items WHERE add_item() = 1",
    ],
)
async def test_read_only_transaction_stops_writes_of_a_privileged_account(
    users: dict[str, Config], sql: str
) -> None:
    async with connect(users["admin"]) as client:
        result = await query(client, sql)

    message = error_text(result)
    assert "MySQL error 1792: Cannot execute statement in a READ ONLY transaction" in message
    assert item_count() == 3


@pytest.mark.parametrize("user", USERS)
async def test_session_state_does_not_survive_a_call(users: dict[str, Config], user: str) -> None:
    lock = f"mcp_test_{secrets.token_hex(4)}"
    async with connect(users[user]) as client:
        taken = data(await query(client, f"SELECT GET_LOCK('{lock}', 0) AS taken"))
        free = data(await query(client, f"SELECT IS_FREE_LOCK('{lock}') AS free"))
        await query(client, "SELECT 42 INTO @answer")
        variable = data(await query(client, "SELECT @answer AS answer"))

    assert (taken["rows"], free["rows"], variable["rows"]) == ([[1]], [[1]], [[None]])


async def test_values_have_the_documented_representation(users: dict[str, Config]) -> None:
    async with connect(users["reader"]) as client:
        result = data(await query(client, "SELECT * FROM typed"))

    assert [c["type"] for c in result["columns"]] == TYPED_COLUMNS
    assert result["rows"] == [TYPED_ROW]


async def test_vector_values_are_hex(users: dict[str, Config]) -> None:
    if not admin_rows("SELECT VERSION()")[0][0].startswith("9."):
        pytest.skip("VECTOR needs MySQL 9")
    async with connect(users["reader"]) as client:
        result = data(await query(client, "SELECT STRING_TO_VECTOR('[1, 2]') AS v"))

    assert result["columns"] == [{"name": "v", "type": "VECTOR"}]
    assert result["rows"] == [["0x0000803f00000040"]]


async def test_text_content_is_compact_json_of_the_structured_result() -> None:
    async with connect() as client:
        result = await query(client, "SELECT 'ğ;' AS letter, 1 AS one")

    assert [block.type for block in result.content] == ["text"]
    text = "".join(block.text for block in result.content if block.type == "text")
    assert text == json.dumps(result.structured_content, ensure_ascii=False, separators=(",", ":"))
    assert data(result)["rows"] == [["ğ;", 1]]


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
        huge = data(await query(client, "SELECT REPEAT('a', 1000000) AS s"))

    size = len(json.dumps(result["rows"], ensure_ascii=False).encode())
    assert result["truncated"] is True
    assert MAX_RESULT_BYTES * 0.9 < size <= MAX_RESULT_BYTES
    # The table holds about 100 MB; only about the result itself is held in memory.
    assert peak < 10 * MAX_RESULT_BYTES
    assert (huge["rows"], huge["truncated"]) == ([], True)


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


async def test_sql_error_is_short_and_actionable() -> None:
    async with connect() as client:
        syntax = error_text(await query(client, "SELECT (1"))
        missing = error_text(await query(client, "SELECT * FROM mysql.no_such_table"))

    assert syntax.endswith(
        "MySQL error 1064: You have an error in your SQL syntax; check the manual that "
        "corresponds to your MySQL server version for the right syntax to use near '' at line 1"
    )
    assert missing.endswith("MySQL error 1146: Table 'mysql.no_such_table' doesn't exist")
    for message in (syntax, missing):
        assert "\n" not in message
        assert "Traceback" not in message


async def test_unreachable_server_names_host_and_port() -> None:
    async with connect(port=1, password="s3cret") as client:
        message = error_text(await query(client, "SELECT 1"))

    assert f"Cannot connect to MySQL at {ADMIN.host}:1: " in message
    assert "s3cret" not in message


async def test_wrong_password_is_reported_without_the_password() -> None:
    async with connect(password="wrong-password") as client:
        message = error_text(await query(client, "SELECT 1"))

    assert "MySQL error 1045: Access denied" in message
    assert "wrong-password" not in message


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


async def test_execute_writes_when_allowed(users: dict[str, Config]) -> None:
    table = f"{SCHEMA}.t_{secrets.token_hex(4)}"
    async with connect(users["admin"], allow_write=True) as client:
        create = data(
            await client.call_tool(
                "mysql_execute",
                {"sql": f"CREATE TABLE {table} (id INT AUTO_INCREMENT PRIMARY KEY, a INT)"},
            )
        )
        insert = data(
            await client.call_tool(
                "mysql_execute", {"sql": f"INSERT INTO {table} (a) VALUES (1), (2), (3)"}
            )
        )
        rows = data(await query(client, f"SELECT SUM(a) AS total FROM {table}"))
        several = await client.call_tool(
            "mysql_execute", {"sql": f"INSERT INTO {table} (a) VALUES (4); DROP TABLE {table}"}
        )
        select = data(await client.call_tool("mysql_execute", {"sql": "SELECT * FROM big"}))
        drop = data(await client.call_tool("mysql_execute", {"sql": f"DROP TABLE {table}"}))

    assert create == {"rows_affected": 0, "last_insert_id": 0}
    assert insert == {"rows_affected": 3, "last_insert_id": 1}
    assert rows["rows"] == [["6"]]
    assert "MySQL error 1064" in error_text(several)
    assert select == {"rows_affected": 0, "last_insert_id": 0}
    assert drop["rows_affected"] == 0


async def test_execute_is_stopped_on_the_server_at_the_deadline(users: dict[str, Config]) -> None:
    async with connect(users["admin"], allow_write=True, query_timeout=1) as client:
        result = await client.call_tool(
            "mysql_execute", {"sql": f"UPDATE {SCHEMA}.items SET name = 'x' WHERE SLEEP(5)"}
        )

    assert "ran longer than the 1-second limit and was stopped" in error_text(result)
    assert running_statements(ADMIN.user) == 0
    assert admin_rows(f"SELECT name FROM {SCHEMA}.items WHERE id = 1") == [("apple",)]


async def test_server_runs_over_stdio() -> None:
    """Start the server as a client would. CI points MYSQL_MCP_COMMAND at the image and wheel."""
    command = shlex.split(os.environ.get("MYSQL_MCP_COMMAND", "mysqldb-mcp-server"))
    env = {
        **os.environ,
        "MYSQL_HOST": ADMIN.host,
        "MYSQL_PORT": str(ADMIN.port),
        "MYSQL_USER": ADMIN.user,
        "MYSQL_PASSWORD": ADMIN.password,
        "MYSQL_ALLOW_WRITE": "false",
    }
    params = StdioServerParameters(command=command[0], args=command[1:], env=env)
    async with Client(params) as client:
        tools = (await client.list_tools()).tools
        result = data(await query(client, "SELECT 1 AS one"))

    assert [tool.name for tool in tools] == ["mysql_query"]
    assert result["rows"] == [[1]]
