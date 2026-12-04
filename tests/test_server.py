"""End-to-end tests of the tools: an MCP client talking to the server and a real MySQL.

build_server does not run the startup check of the account, so these tests also show that
mysql_query's own layers hold for a privileged account.
"""

import json
import secrets
import signal
import subprocess
import sys

import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters
from support import (
    ADMIN,
    HEAVY_TAIL,
    SCHEMA,
    USERS,
    admin_rows,
    connect,
    data,
    error_text,
    item_count,
    query,
    running_statements,
    server_command,
    server_env,
)

from mysqldb_mcp_server.config import Config

pytestmark = pytest.mark.anyio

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


async def test_only_query_tool_is_listed_by_default() -> None:
    async with connect(allow_write=False) as client:
        tools = (await client.list_tools()).tools

    assert [t.name for t in tools] == ["mysql_query"]
    annotations = tools[0].annotations
    assert annotations is not None
    assert (annotations.read_only_hint, annotations.open_world_hint) == (True, False)
    assert tools[0].output_schema is not None
    assert "an account that may only read" in (tools[0].description or "")


async def test_execute_tool_is_listed_when_writes_are_allowed() -> None:
    async with connect(allow_write=True) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}

    assert set(tools) == {"mysql_query", "mysql_execute"}
    annotations = tools["mysql_execute"].annotations
    assert annotations is not None
    assert (annotations.read_only_hint, annotations.destructive_hint) == (False, True)
    # With an account that may write, functions can change the server through mysql_query.
    query_tool = tools["mysql_query"]
    assert query_tool.annotations is not None
    assert query_tool.annotations.read_only_hint is False
    assert "can still change the server's state" in (query_tool.description or "")
    assert "may only read" not in (query_tool.description or "")


async def test_descriptions_state_the_limits() -> None:
    async with connect(allow_write=True, query_timeout=12, max_rows=345) as client:
        tools = {t.name: t.description or "" for t in (await client.list_tools()).tools}

    assert "stopped after 12 seconds" in tools["mysql_query"]
    assert "capped at 345 rows and 24 KB of JSON" in tools["mysql_query"]
    assert "stopped after 12 seconds" in tools["mysql_execute"]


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
async def test_query_tool_stays_read_only_when_writes_are_allowed(
    users: dict[str, Config], sql: str
) -> None:
    # A privileged account is only accepted with writes allowed; mysql_query still may not write.
    async with connect(users["admin"], allow_write=True) as client:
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
        duplicate = data(
            await client.call_tool(
                "mysql_execute", {"sql": f"INSERT IGNORE INTO {table} (id, a) VALUES (1, 9)"}
            )
        )
        drop = data(await client.call_tool("mysql_execute", {"sql": f"DROP TABLE {table}"}))

    assert create == {"rows_affected": 0, "last_insert_id": 0, "warnings": []}
    assert insert == {"rows_affected": 3, "last_insert_id": 1, "warnings": []}
    assert rows["rows"] == [["6"]]
    assert "MySQL error 1064" in error_text(several)
    assert select == {"rows_affected": 0, "last_insert_id": 0, "warnings": []}
    assert duplicate["rows_affected"] == 0
    assert duplicate["warnings"][0].startswith("Warning 1062: Duplicate entry '1'")
    assert drop["rows_affected"] == 0


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("SELECT CAST('not json' AS JSON)", "MySQL error 3141: Invalid JSON text"),
        (
            "SELECT /*+ MAX_EXECUTION_TIME(100) */ MAX(a.id + b.id) FROM big a, big b",
            "MySQL error 3024: Query execution was interrupted, maximum statement execution",
        ),
    ],
)
async def test_server_errors_above_3000_are_reported_as_mysql_errors(
    users: dict[str, Config], sql: str, message: str
) -> None:
    async with connect(users["reader"]) as client:
        result = await query(client, sql)

    assert message in error_text(result)


@pytest.mark.parametrize("sql", ["", "  \n "])
async def test_empty_statement_gets_a_one_line_error(sql: str) -> None:
    async with connect() as client:
        message = error_text(await query(client, sql))

    assert message.endswith("The sql argument is empty; send one SQL statement.")


async def test_server_runs_over_stdio(users: dict[str, Config]) -> None:
    command = server_command()
    params = StdioServerParameters(
        command=command[0], args=command[1:], env=server_env(users["reader"])
    )
    async with Client(params) as client:
        tools = (await client.list_tools()).tools
        result = data(await query(client, "SELECT name FROM items WHERE id = 1"))

    assert [tool.name for tool in tools] == ["mysql_query"]
    assert result["rows"] == [["apple"]]


def test_server_refuses_to_start_read_only_with_a_privileged_account(
    users: dict[str, Config],
) -> None:
    started = subprocess.run(  # noqa: S603 - the command is the server under test
        server_command(),
        env=server_env(users["admin"]),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert started.returncode == 1
    assert "has privileges beyond reading" in started.stderr
    assert "MYSQL_ALLOW_WRITE=true" in started.stderr
    assert started.stdout == ""


async def test_warnings_are_returned() -> None:
    async with connect() as client:
        result = data(await query(client, "SELECT 1 / 0 AS ratio"))

    assert result["rows"] == [[None]]
    assert result["warnings"] == ["Warning 1365: Division by 0"]


async def test_misspelled_statement_is_not_pointed_to_writes() -> None:
    async with connect() as client:
        message = error_text(await query(client, "SELEC 1"))

    assert message.endswith("DESCRIBE or EXPLAIN. Check the start of the statement.")
    assert "MYSQL_ALLOW_WRITE" not in message


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
@pytest.mark.parametrize("signal_number", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_shuts_down_like_closing_stdin(
    users: dict[str, Config], signal_number: int
) -> None:
    """SIGTERM and SIGINT exit cleanly, after stopping a statement still running."""
    reader = users["reader"]
    process = subprocess.Popen(  # noqa: S603 - the command is the server under test
        server_command(),
        env={**server_env(reader), "MYSQL_MAX_ROWS": "5"},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert process.stdin is not None
    assert process.stdout is not None

    def request(message: dict[str, object]) -> None:
        assert process.stdin is not None
        process.stdin.write(json.dumps({"jsonrpc": "2.0", **message}) + "\n")
        process.stdin.flush()

    try:
        request(
            {
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "test", "version": "1"},
                },
            }
        )
        process.stdout.readline()
        request({"method": "notifications/initialized"})
        arguments = {"name": "mysql_query", "arguments": {"sql": HEAVY_TAIL}}
        request({"id": 2, "method": "tools/call", "params": arguments})
        response = json.loads(process.stdout.readline())
        process.send_signal(signal_number)
        # Stdin stays open: the signal alone must end the process.
        returncode = process.wait(timeout=10)
    finally:
        if process.poll() is None:
            process.kill()
        _, stderr = process.communicate()

    assert response["result"]["structuredContent"]["truncated"] is True
    assert returncode == 0
    assert "Traceback" not in stderr
    assert running_statements(reader.user) == 0
