"""Running statements: one connection per call, a hard deadline and bounded results."""

import threading
from collections.abc import Callable, Iterator
from functools import partial
from typing import Any, TypeVar, cast

import anyio
from mcp.server.mcpserver.exceptions import ToolError
from mysql.connector.errors import Error as MySQLError
from mysql.connector.types import DescriptionType, ResultType
from pydantic import BaseModel, Field

from .config import Config
from .connection import (
    KILL_TIMEOUT,
    Connection,
    ReadLimitError,
    connect,
    describe,
    first_line,
    kill,
)
from .privileges import extra_privileges, name_privileges
from .statements import read_only_violation
from .values import json_size, to_json, type_name

T = TypeVar("T")

# Upper bound on the UTF-8 size of the rows mysql_query returns. A response carries them twice,
# as structured content and as text, and clients such as Claude Code cap tool output at about
# 25,000 tokens.
MAX_RESULT_BYTES = 24_000
# Longest statement either tool accepts, in characters.
MAX_SQL_LENGTH = 1_000_000
# Most bytes a call reads from MySQL: mysql_query in total, mysql_execute per row. The
# connector holds whole rows in memory, several times over while parsing them.
READ_LIMIT = 4 * 1024 * 1024
# Most MySQL warnings a result carries.
MAX_WARNINGS = 10
# Calls that run at once. Each takes a worker thread, and stopping it another, from anyio's
# default pool of 40.
CONCURRENT_CALLS = 16

_TOO_MANY_COLUMNS = (
    "The result has too many columns, or column names too long, to return; select fewer."
)
_ROW_TOO_LARGE = (
    f"The first row is larger than the {MAX_RESULT_BYTES // 1000} KB result limit. Select fewer "
    "columns or shorten long values, for example with SUBSTRING(column, 1, 200), or check "
    "their size with LENGTH(column)."
)


class Column(BaseModel):
    name: str
    type: str = Field(description="MySQL type, for example BIGINT UNSIGNED, VARCHAR or BLOB.")


class QueryResult(BaseModel):
    columns: list[Column]
    rows: list[list[Any]] = Field(description="One list of values per row, in column order.")
    row_count: int = Field(description="Number of rows returned.")
    truncated: bool = Field(
        description="True when more rows exist than were returned; narrow the query."
    )
    warnings: list[str] = Field(
        default_factory=list,
        description=f"MySQL's warnings, such as division by zero; at most {MAX_WARNINGS}.",
    )


class ExecuteResult(BaseModel):
    rows_affected: int = Field(description="Rows the statement changed, as MySQL counts them.")
    last_insert_id: int = Field(
        description="First AUTO_INCREMENT value the statement generated, or 0 if none."
    )
    warnings: list[str] = Field(
        default_factory=list,
        description=f"MySQL's warnings, such as truncated values; at most {MAX_WARNINGS}.",
    )


# Reads the results of a statement. Returns what it read and whether it read everything; if
# not, the statement may still be running on the server.
_Reader = Callable[[Connection, Iterator[ResultType]], tuple[T, bool]]


class Database:
    def __init__(self, config: Config) -> None:
        self._config = config
        self._slots: anyio.CapacityLimiter | None = None

    async def query(self, sql: str) -> QueryResult:
        """Run one reading statement in a read-only transaction; return at most max_rows rows."""
        reader = partial(_read_rows, max_rows=self._config.max_rows)
        return await self._run(sql, reader, read_only=True)

    async def execute(self, sql: str) -> ExecuteResult:
        """Run one statement with autocommit, discarding any rows it returns."""
        return await self._run(sql, _drain, read_only=False)

    async def _run(self, sql: str, reader: _Reader[T], *, read_only: bool) -> T:
        """Run one statement in a worker thread; the whole call takes at most the query timeout.

        At the deadline, or when the client cancels the call, the thread is abandoned: its
        socket is cut and its session killed, which also stops the statement on the server.
        """
        if not sql.strip():
            raise ToolError("The sql argument is empty; send one SQL statement.")
        if len(sql) > MAX_SQL_LENGTH:
            raise ToolError(f"The statement is longer than {MAX_SQL_LENGTH:,} characters.")
        if self._slots is None:
            self._slots = anyio.CapacityLimiter(CONCURRENT_CALLS)
        cfg = self._config
        address = f"{cfg.host}:{cfg.port}"
        session = _Session(cfg, read_only=read_only)
        start = anyio.current_time()
        waited: float | None = None
        try:
            with anyio.fail_after(cfg.query_timeout):
                async with self._slots:
                    waited = anyio.current_time() - start
                    run = partial(session.run, sql, reader)
                    return await anyio.to_thread.run_sync(run, abandon_on_cancel=True)
        except TimeoutError:
            if waited is None:
                raise ToolError(
                    f"The server is busy: {CONCURRENT_CALLS} calls kept running for the whole "
                    f"{cfg.query_timeout}-second limit of this one. Retry shortly."
                ) from None
            if not session.connected:
                after = (
                    f" after waiting {waited:.0f} s for other calls to finish"
                    if waited >= 1
                    else ""
                )
                raise ToolError(f"Timed out connecting to MySQL at {address}{after}.") from None
            stopped = await _stop(session)
            raise ToolError(
                _timeout_message(cfg.query_timeout, waited, stopped, read_only)
            ) from None
        except MySQLError as exc:
            if exc.sqlstate:  # Only errors the server sends carry an SQLSTATE.
                message = first_line(exc.msg or str(exc))
                raise ToolError(f"MySQL error {exc.errno}: {message}") from exc
            raise _connection_error(exc, address, connected=session.connected) from exc
        # The connector passes some socket and TLS errors through as they are.
        except OSError as exc:
            raise _connection_error(exc, address, connected=session.connected) from exc
        finally:
            if not session.finished:  # The client cancelled the call.
                await _stop(session)


async def _stop(session: "_Session") -> bool:
    """Stop the session's statement, shielded from cancellation and bounded in time."""
    with anyio.CancelScope(shield=True), anyio.move_on_after(3 * KILL_TIMEOUT):
        return await anyio.to_thread.run_sync(session.stop, abandon_on_cancel=True)
    return False


def _timeout_message(timeout: int, waited: float, stopped: bool, read_only: bool) -> str:
    message = f"The statement ran longer than the {timeout}-second limit"
    if waited >= 1:
        message += (
            f" after waiting {waited:.0f} s for other calls to finish; the server was busy, so "
            "retrying may help"
        )
    if not stopped:
        return (
            f"{message}. MySQL did not respond to the request to stop it, so it may still be "
            "running on the server."
        )
    if read_only:
        return (
            f"{message} and was stopped. Narrow it down, for example with a WHERE clause, a "
            "LIMIT or an index."
        )
    return (
        f"{message} and was stopped. Changes it made before that may have been kept, for "
        "example by earlier statements of a procedure; check with mysql_query."
    )


def _connection_error(exc: Exception, address: str, *, connected: bool) -> ToolError:
    if not connected:
        return ToolError(f"Cannot connect to MySQL at {address}: {describe(exc)}")
    return ToolError(f"Lost the connection to MySQL at {address}: {describe(exc)}")


class _Session:
    """One statement on its own connection, run in a worker thread.

    A new connection per call means nothing a statement leaves in its session (variables,
    temporary tables, named locks, an open transaction) reaches the next call.
    """

    def __init__(self, config: Config, *, read_only: bool) -> None:
        self._config = config
        self._read_only = read_only
        self._lock = threading.Lock()
        self._connection: Connection | None = None
        self._identity: tuple[int, str] | None = None
        self.connected = False
        self.finished = False

    def run(self, sql: str, reader: _Reader[T]) -> T:
        if self._read_only and (reason := read_only_violation(sql)):
            raise ToolError(reason)
        connection = connect(self._config)
        with self._lock:
            if self.finished:  # The caller gave up while this thread was connecting.
                connection.shutdown()
                raise TimeoutError
            self._connection, self.connected = connection, True
        complete = False
        try:
            identity = connection.identity()
            with self._lock:
                self._identity = identity
            timeout = self._config.query_timeout
            # max_execution_time covers only SELECT and hints can lift it, so the deadline is
            # what bounds a call; these limits are a courtesy to the server.
            limits = f"max_execution_time = {timeout * 1000}, lock_wait_timeout = {timeout}"
            if self._read_only:
                # A read-only server checks on every call: roles can become active and grants
                # can change after it started.
                if not self._config.allow_write and (extra := extra_privileges(connection)):
                    complete = True
                    raise ToolError(
                        f"The MySQL account has privileges beyond reading "
                        f"({name_privileges(extra)}), so mysql_query does not run. Limit the "
                        "account to SELECT and SHOW VIEW, or start the server with "
                        "MYSQL_ALLOW_WRITE=true."
                    )
                connection.cmd_query(f"SET SESSION transaction_read_only = ON, {limits}")
                connection.cmd_query("START TRANSACTION READ ONLY")
            else:
                connection.cmd_query(f"SET SESSION {limits}")
            connection.broker.budget = READ_LIMIT
            # Sends the statement as is (a cursor would rewrite DELIMITER commands) and yields
            # each result in turn, as a CALL can return several.
            result, complete = reader(connection, connection.cmd_query_iter(sql))
            return result
        except MySQLError as exc:
            complete = bool(exc.sqlstate)  # MySQL reported an error: the statement is over.
            raise
        finally:
            if complete:
                with self._lock:
                    self._connection, self.finished = None, True
                try:
                    connection.close()
                except (MySQLError, OSError):
                    connection.shutdown()
            else:
                # Closing normally would first read every row the statement has left.
                self.stop()
                connection.shutdown()

    def stop(self) -> bool:
        """Cut the connection and kill its session; return whether the statement is stopped.

        Cutting the socket alone would leave a statement running until the server next writes
        to it.
        """
        with self._lock:
            connection, self._connection = self._connection, None
            identity, self.finished = self._identity, True
        if connection is None:
            return True
        connection.abort()
        # Without an identity the statement was not sent yet, and now it cannot be.
        return identity is None or kill(self._config, *identity)


def _read_rows(
    connection: Connection, results: Iterator[ResultType], *, max_rows: int
) -> tuple[QueryResult, bool]:
    """Read rows until the end, max_rows or MAX_RESULT_BYTES, whichever comes first."""
    try:
        first = next(results)
    except ReadLimitError:
        raise ToolError(_TOO_MANY_COLUMNS) from None
    descriptions = cast("list[DescriptionType]", first.get("columns") or [])
    columns = [Column(name=d[0], type=type_name(d)) for d in descriptions]
    size = json_size([column.model_dump() for column in columns])
    if size > MAX_RESULT_BYTES:
        raise ToolError(_TOO_MANY_COLUMNS)
    rows: list[list[Any]] = []
    end: Any = first
    complete = not descriptions
    while not complete:
        try:
            row_data, end = connection.get_row(raw=True)
        except ReadLimitError:
            break
        raw = cast("tuple[bytes | None, ...] | None", row_data)
        if raw is None:
            complete = True
        # A row whose raw bytes cannot fit is not converted.
        elif len(rows) == max_rows or sum(len(v) for v in raw if v is not None) > (
            MAX_RESULT_BYTES - size
        ):
            break
        else:
            row = [to_json(v, d) for v, d in zip(raw, descriptions, strict=True)]
            size += json_size(row)
            if size > MAX_RESULT_BYTES:
                break
            rows.append(row)
    if not complete and not rows:
        raise ToolError(_ROW_TOO_LARGE)
    # Only a CALL, which mysql_query refuses, could return further results.
    complete = complete and not connection.have_next_result
    warnings = _warnings(connection, end) if complete else []
    result = QueryResult(
        columns=columns, rows=rows, row_count=len(rows), truncated=not complete, warnings=warnings
    )
    return result, complete


def _drain(connection: Connection, results: Iterator[ResultType]) -> tuple[ExecuteResult, bool]:
    """Read and discard every result, keeping the counts of the last one."""
    end: Any = {}
    try:
        for result in results:
            end = result
            while "columns" in result:
                connection.broker.budget = READ_LIMIT
                row, end = connection.get_row(raw=True)
                if row is None:
                    break
            connection.broker.budget = READ_LIMIT
    except ReadLimitError:
        raise ToolError(
            f"The statement returned a row larger than {READ_LIMIT // 1024 // 1024} MiB, which "
            "mysql_execute does not read, so it was stopped. Changes it made before that may "
            "have been kept; check with mysql_query, and read rows with mysql_query."
        ) from None
    counts = {
        "rows_affected": _count(end, "affected_rows"),
        "last_insert_id": _count(end, "insert_id"),
        "warnings": _warnings(connection, end),
    }
    return ExecuteResult.model_validate(counts), True


def _warnings(connection: Connection, end: Any) -> list[str]:
    """MySQL's warnings about the statement, read once its result is complete."""
    if not _count(end, "warning_count"):
        return []
    rows = connection.rows(f"SHOW WARNINGS LIMIT {MAX_WARNINGS}")
    return [f"{level} {code}: {first_line(str(message))}" for level, code, message in rows]


def _count(packet: Any, key: str) -> int:
    """A count from an OK or EOF packet, which the connector gives as a dict."""
    value = packet.get(key) if isinstance(packet, dict) else None
    return value if isinstance(value, int) else 0
