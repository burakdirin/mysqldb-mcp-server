"""MCP server exposing MySQL through a read-only query tool and an opt-in write tool."""

import json
import logging
import os
import signal
import sys
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from importlib.metadata import version
from typing import Annotated

import anyio
from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import BaseModel, Field

from .config import Config, ConfigError
from .database import Database
from .privileges import AccountError, check_read_only_account
from .results import MAX_RESULT_BYTES, ExecuteResult, QueryResult

INSTRUCTIONS = (
    "Tables can be large, so look at the schema first, then prefer aggregations, filters on "
    "indexed columns and LIMIT over fetching raw rows. When writing is enabled, read changes "
    "back with mysql_query to confirm them."
)

# Emptiness is checked by the tool, which answers in one line; schema violations do not.
Sql = Annotated[str, Field(description="A single MySQL SQL statement.")]


def query_description(config: Config) -> str:
    if config.allow_write:
        safety = (
            "The statement runs in a read-only transaction, so MySQL refuses writes to tables, "
            "but this server's account may change more: functions it may run, such as stored "
            "functions or built-in replication and InnoDB functions, can still change the "
            "server's state. Use this tool only to read."
        )
    else:
        safety = (
            "The statement runs in a read-only transaction, and the server only runs with an "
            "account that may only read, so it does not change data, schema or server state "
            "itself. Views and routines owned by a more privileged account run with their "
            "owner's rights."
        )
    return f"""Run one read-only SQL statement on MySQL and return the resulting rows.

Use this for everything that reads data or metadata. The statement must start with SELECT, \
WITH, TABLE, VALUES, SHOW, DESCRIBE or EXPLAIN. {safety} Executable comments (/*! ... */) and \
the words OUTFILE and DUMPFILE are refused.

Send exactly one statement per call. Prefer `schema.table` names; unqualified names refer to \
the server's configured default schema, if any. Every call is independent: user variables, \
temporary tables and locks do not carry over to the next call.

To discover the schema, run SHOW DATABASES, then SHOW TABLES FROM <schema>, then \
DESCRIBE <schema>.<table>. information_schema.TABLES and information_schema.COLUMNS have more \
detail, including comments.

A call is stopped after {config.query_timeout} seconds. Results are capped at \
{config.max_rows} rows and {MAX_RESULT_BYTES // 1000} KB of JSON; when more rows match than \
were returned, `truncated` is true, so add filters, aggregations or a LIMIT instead of \
expecting the rest. `warnings` lists MySQL's warnings, such as division by zero. Values are \
JSON: DECIMAL and integers beyond 2^53 come back as strings, DATE as "2024-02-29", DATETIME \
and TIMESTAMP as "2024-02-29T13:14:15" (with fractional seconds if the column has them, and \
without a time zone: TIMESTAMP values are in the server's time zone, SELECT @@time_zone), TIME \
as MySQL writes it (for example "-01:30:00" or "100:00:00"), JSON columns as JSON, BIT as \
integers, ENUM and SET as their text ("a,b"), and binary strings (BINARY, VARBINARY, BLOB, \
GEOMETRY, VECTOR) as "0x"-prefixed hex; select ST_AsText(column) or VECTOR_TO_STRING(column) \
for a readable form."""


def execute_description(config: Config) -> str:
    return f"""Run one SQL statement that changes data or schema on MySQL.

Use this only for INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, TRUNCATE, CALL and similar \
statements, and only when the user asked for the change. Use mysql_query for reading, \
including to verify the outcome. Each statement commits as it runs (autocommit) and cannot \
be undone; when a call fails or is stopped, earlier statements of a procedure may have \
committed, so check with mysql_query.

Send exactly one statement per call and use `schema.table` names. Every call runs in its own \
session, so USE, SET, transactions, locks and temporary tables have no effect on later calls. \
Rows the statement returns are discarded. A call is stopped after {config.query_timeout} \
seconds. The result has `rows_affected` (for a CALL, that of the procedure's last \
statement), `last_insert_id` and MySQL's `warnings`."""


def build_server(
    config: Config, on_start: Callable[[Database], None] = lambda _: None
) -> MCPServer[Database]:
    @asynccontextmanager
    async def lifespan(_: MCPServer[Database]) -> AsyncGenerator[Database, None]:
        async with anyio.create_task_group() as tasks:
            database = Database(config, tasks)
            on_start(database)
            try:
                yield database
            finally:
                # Stops statements still running, waiting at most SHUTDOWN_SECONDS.
                with anyio.CancelScope(shield=True):
                    await database.shut_down()
                tasks.cancel_scope.cancel()

    mcp = MCPServer(
        "mysql",
        title="MySQL",
        instructions=INSTRUCTIONS,
        version=version("mysqldb-mcp-server"),
        lifespan=lifespan,
        # The tool list never changes, so there is nothing to subscribe to.
        subscriptions=False,
    )

    @mcp.tool(
        title="Query MySQL",
        description=query_description(config),
        # Only a read-only account makes the tool read-only; with writes allowed, functions
        # can still change the server's state.
        annotations=ToolAnnotations(read_only_hint=not config.allow_write, open_world_hint=False),
    )
    async def mysql_query(
        sql: Sql, ctx: Context[Database]
    ) -> Annotated[CallToolResult, QueryResult]:
        return _structured(await ctx.request_context.lifespan_context.query(sql))

    if config.allow_write:

        @mcp.tool(
            title="Execute MySQL write statement",
            description=execute_description(config),
            annotations=ToolAnnotations(
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=False,
                open_world_hint=False,
            ),
        )
        async def mysql_execute(
            sql: Sql, ctx: Context[Database]
        ) -> Annotated[CallToolResult, ExecuteResult]:
            return _structured(await ctx.request_context.lifespan_context.execute(sql))

    return mcp


def _structured(result: BaseModel) -> CallToolResult:
    """Return the result as structured content plus the same data as compact JSON text."""
    data = result.model_dump(mode="json")
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return CallToolResult(content=[TextContent(type="text", text=text)], structured_content=data)


def main() -> None:
    # Connector/Python logs every authentication at INFO, which MCPServer would print.
    logging.getLogger("mysql.connector").setLevel(logging.WARNING)
    try:
        config = Config.from_env(os.environ)
        if not config.allow_write:
            check_read_only_account(config)
    except (ConfigError, AccountError) as exc:
        sys.exit(f"mysqldb-mcp-server: {exc}")
    anyio.run(_serve, config)
    # Worker threads left waiting on a server that stopped answering must not hold the exit.
    sys.stderr.flush()
    os._exit(0)


async def _serve(config: Config) -> None:
    """Serve over stdio until stdin closes, or until SIGTERM, SIGINT or SIGHUP.

    Either way, statements still running are stopped first, waiting at most SHUTDOWN_SECONDS.
    A second signal exits at once, which may leave a statement running.
    """
    databases: list[Database] = []
    async with anyio.create_task_group() as group:
        listening = anyio.CancelScope(shield=True)
        if sys.platform != "win32":  # anyio has no signal receivers on Windows.
            group.start_soon(_handle_signals, listening, databases)
        await build_server(config, databases.append).run_stdio_async()
        listening.cancel()


async def _handle_signals(listening: anyio.CancelScope, databases: list[Database]) -> None:
    """On a first signal, shut down as when stdin closes; on a second, exit at once.

    The calls are ended through the databases rather than by cancelling the MCP server: its
    stdio transport reads stdin in a thread that cancellation cannot interrupt, and cancelling
    it could also cut short the writing of responses that are already complete.
    """
    shutting_down = False
    signals = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
    with listening, anyio.open_signal_receiver(*signals) as received:
        async with anyio.create_task_group() as group:
            async for _ in received:
                if shutting_down:
                    os._exit(1)  # A second signal: do not wait any longer.
                shutting_down = True
                group.start_soon(_shut_down_and_exit, databases)


async def _shut_down_and_exit(databases: list[Database]) -> None:
    for database in databases:
        await database.shut_down()
    # Requests already sent are answered, refused as the server is shutting down, and the MCP
    # server's own task writes the responses; give that a moment, within a bound.
    with anyio.move_on_after(_ANSWER_SECONDS):
        for database in databases:
            await database.wait_quiet(_QUIET_SECONDS)
    await anyio.sleep(_QUIET_SECONDS)
    os._exit(0)


_ANSWER_SECONDS = 1
_QUIET_SECONDS = 0.2
