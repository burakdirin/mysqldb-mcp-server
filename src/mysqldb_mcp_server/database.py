"""Running statements: one connection per call, a hard deadline and bounded results."""

import threading
import time
from collections.abc import Callable, Iterator
from functools import partial
from typing import Any, TypeVar, cast

import anyio
from mcp.server.mcpserver.exceptions import ToolError
from mysql.connector.errors import Error as MySQLError
from mysql.connector.types import DescriptionType, ResultType
from pydantic import BaseModel, Field

from .config import Config
from .connection import Connection, ReadLimitError, connect, describe, first_line, kill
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
# Most bytes mysql_query reads from MySQL per call: room for the rows it can return and for
# wide column definitions. The connector holds what it reads several times over while parsing.
QUERY_READ_LIMIT = 256 * 1024
# Most bytes mysql_execute reads per row it discards.
EXECUTE_ROW_LIMIT = 1024 * 1024
# Most MySQL warnings a result carries.
MAX_WARNINGS = 10
# Calls that run at once. Each takes a worker thread, and stopping it another, from anyio's
# default pool of 40.
CONCURRENT_CALLS = 16
# Most seconds stopping a statement adds to a call: a moment for MySQL to notice its client is
# gone, then killing the session from a new connection.
STOP_SECONDS = 5
_STOP_GRACE = 0.5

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
    rows_affected: int = Field(
        description=(
            "Rows the statement changed, as MySQL counts them; for a CALL, the count of the "
            "procedure's last statement."
        )
    )
    last_insert_id: int = Field(
        description="First AUTO_INCREMENT value the statement generated, or 0 if none."
    )
    warnings: list[str] = Field(
        default_factory=list,
        description=f"MySQL's warnings, such as truncated values; at most {MAX_WARNINGS}.",
    )


# Reads the results of a statement. Returns what it read and whether it read everything; if
# not, MySQL may still be sending.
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
        """Run one statement in a worker thread within the query timeout.

        At the deadline, or when the client cancels the call, the thread is abandoned and its
        statement stopped, which may take up to STOP_SECONDS more.
        """
        if not sql.strip():
            raise ToolError("The sql argument is empty; send one SQL statement.")
        if len(sql) > MAX_SQL_LENGTH:
            raise ToolError(f"The statement is longer than {MAX_SQL_LENGTH:,} characters.")
        if self._slots is None:
            self._slots = anyio.CapacityLimiter(CONCURRENT_CALLS)
        session = _Session(self._config, read_only=read_only)
        start = anyio.current_time()
        waited: float | None = None
        try:
            with anyio.fail_after(self._config.query_timeout):
                async with self._slots:
                    waited = anyio.current_time() - start
                    run = partial(session.run, sql, reader)
                    return await anyio.to_thread.run_sync(run, abandon_on_cancel=True)
        except TimeoutError:
            stopped = await _stop(session)
            raise _timeout_error(self._config, session, waited, stopped=stopped) from None
        except anyio.get_cancelled_exc_class():
            await _stop(session)
            raise
        except (MySQLError, OSError) as exc:
            raise _error(self._config, exc, connected=session.connected) from exc


async def _stop(session: "_Session") -> bool:
    """Stop the session's statement, shielded from cancellation and bounded in time."""
    with anyio.CancelScope(shield=True), anyio.move_on_after(STOP_SECONDS):
        return await anyio.to_thread.run_sync(session.stop, abandon_on_cancel=True)
    return False


def _timeout_error(
    config: Config, session: "_Session", waited: float | None, *, stopped: bool
) -> ToolError:
    timeout = config.query_timeout
    waited_long = waited is not None and waited >= 1
    after = f" after waiting {waited:.0f} s for other calls to finish" if waited_long else ""
    if waited is None:
        return ToolError(
            f"The server is busy: {CONCURRENT_CALLS} calls kept running for the whole "
            f"{timeout}-second limit of this one. Retry shortly."
        )
    if not session.connected:
        return ToolError(f"Timed out connecting to MySQL at {config.host}:{config.port}{after}.")
    message = f"The statement ran longer than the {timeout}-second limit{after}"
    if after:
        message += "; the server was busy, so retrying may help"
    if not stopped:
        return ToolError(
            f"{message}. MySQL did not respond to the request to stop it, so it may still be "
            "running on the server."
        )
    if session.read_only:
        return ToolError(
            f"{message} and was stopped. Narrow it down, for example with a WHERE clause, a "
            "LIMIT or an index."
        )
    return ToolError(
        f"{message} and was stopped. Changes it made before that may have been kept, for "
        "example by earlier statements of a procedure; check with mysql_query."
    )


def _error(config: Config, exc: Exception, *, connected: bool) -> ToolError:
    if isinstance(exc, MySQLError) and exc.sqlstate:  # Only errors from the server have one.
        return ToolError(f"MySQL error {exc.errno}: {first_line(exc.msg or str(exc))}")
    # The connector passes some socket and TLS errors through as OSError.
    address = f"{config.host}:{config.port}"
    if not connected:
        return ToolError(f"Cannot connect to MySQL at {address}: {describe(exc)}")
    return ToolError(f"Lost the connection to MySQL at {address}: {describe(exc)}")


class _Session:
    """One statement on its own connection, run in a worker thread.

    A new connection per call means nothing a statement leaves in its session (variables,
    temporary tables, named locks, an open transaction) reaches the next call. The worker
    thread owns the connection; stop() may be called from another thread at any time.
    """

    def __init__(self, config: Config, *, read_only: bool) -> None:
        self.read_only = read_only
        self.connected = False
        self._config = config
        self._lock = threading.Lock()
        self._connection: Connection | None = None
        self._identity: tuple[int, str] | None = None
        self._stopped = False

    def run(self, sql: str, reader: _Reader[T]) -> T:
        if self.read_only and (reason := read_only_violation(sql)):
            raise ToolError(reason)
        connection = connect(self._config)
        with self._lock:
            if self._stopped:  # The caller gave up while this thread was connecting.
                connection.discard()
                raise TimeoutError
            self._connection, self.connected = connection, True
        finished = False  # Whether MySQL has nothing more to send.
        try:
            self._prepare(connection)
            result, finished = reader(connection, connection.cmd_query_iter(sql))
            return result
        except MySQLError as exc:
            finished = bool(exc.sqlstate)  # MySQL reported an error: the statement is over.
            raise
        finally:
            with self._lock:
                self._connection = None
                identity = None if self._stopped else self._identity
            if finished:
                try:
                    connection.close()
                except (MySQLError, OSError):
                    connection.discard()
            else:
                # Cut short, as when the result is full: MySQL may still be sending, or may go on
                # computing without sending anything, so the session is ended like at a
                # deadline. The kill waits for its grace in the background; the result need not.
                connection.discard()
                if identity is not None:
                    threading.Thread(target=self._kill, args=(identity,), daemon=True).start()

    def _prepare(self, connection: Connection) -> None:
        identity = connection.identity()
        with self._lock:
            self._identity = identity
        timeout = self._config.query_timeout
        # max_execution_time covers only SELECT and hints can lift it, so the deadline is what
        # bounds a call; these limits are a courtesy to the server.
        limits = f"max_execution_time = {timeout * 1000}, lock_wait_timeout = {timeout}"
        if not self.read_only:
            connection.cmd_query(f"SET SESSION {limits}")
            return
        # A read-only server checks on every call: roles can become active and grants can
        # change after it started.
        if not self._config.allow_write and (extra := extra_privileges(connection)):
            raise ToolError(
                f"The MySQL account has privileges beyond reading ({name_privileges(extra)}), "
                "so mysql_query does not run. Limit the account to SELECT and SHOW VIEW, or "
                "start the server with MYSQL_ALLOW_WRITE=true."
            )
        connection.cmd_query(f"SET SESSION transaction_read_only = ON, {limits}")
        connection.cmd_query("START TRANSACTION READ ONLY")

    def stop(self) -> bool:
        """Stop the statement after the caller gave up; return whether it is known to be stopped.

        The socket is shut down here and closed by the worker thread, then the session is
        killed. The worker ends its session itself when it finishes first.
        """
        with self._lock:
            self._stopped = True
            connection, identity = self._connection, self._identity
        if connection is None:  # The worker has finished, or not connected yet.
            return True
        connection.abort()
        if identity is None:  # The statement was not sent yet, and now it cannot be.
            return True
        return self._kill(identity)

    def _kill(self, identity: tuple[int, str]) -> bool:
        """Kill the session once our side of its connection is closed.

        Killing a session MySQL is blocked writing to can corrupt other connections (see
        connection.kill). With our side closed, such a write fails; the grace gives MySQL time
        to notice, after which the session is either gone or busy without writing.
        """
        time.sleep(_STOP_GRACE)
        return kill(self._config, *identity)


def _read_rows(
    connection: Connection, results: Iterator[ResultType], *, max_rows: int
) -> tuple[QueryResult, bool]:
    """Read rows until the end, max_rows or MAX_RESULT_BYTES, whichever comes first."""
    connection.broker.budget = QUERY_READ_LIMIT
    try:
        first = next(results)
    except ReadLimitError:
        raise ToolError(_TOO_MANY_COLUMNS) from None
    descriptions = cast("list[DescriptionType]", first.get("columns") or [])
    columns = [Column(name=d[0], type=type_name(d)) for d in descriptions]
    if not columns:  # A statement without rows, such as SELECT ... INTO @variable.
        return QueryResult(
            columns=[], rows=[], row_count=0, truncated=False, warnings=_warnings(connection, first)
        ), True
    size = json_size([column.model_dump() for column in columns])
    if size > MAX_RESULT_BYTES:
        raise ToolError(_TOO_MANY_COLUMNS)
    rows, end = _read_until_full(connection, descriptions, max_rows, MAX_RESULT_BYTES - size)
    if end is None:  # Stopped while MySQL still has rows to send.
        if not rows:
            raise ToolError(_ROW_TOO_LARGE)
        return QueryResult(columns=columns, rows=rows, row_count=len(rows), truncated=True), False
    # Only a CALL, which mysql_query refuses, could return further results.
    finished = not connection.have_next_result
    result = QueryResult(
        columns=columns,
        rows=rows,
        row_count=len(rows),
        truncated=not finished,
        warnings=_warnings(connection, end) if finished else [],
    )
    return result, finished


def _read_until_full(
    connection: Connection, descriptions: list[DescriptionType], max_rows: int, budget: int
) -> tuple[list[list[Any]], Any]:
    """Rows that fit max_rows and `budget` bytes of JSON, and the end packet if all were read."""
    rows: list[list[Any]] = []
    while True:
        try:
            row_data, end = connection.get_row(raw=True)
        except ReadLimitError:
            return rows, None
        raw = cast("tuple[bytes | None, ...] | None", row_data)
        if raw is None:
            return rows, end
        # A row whose raw bytes cannot fit is not converted.
        if len(rows) == max_rows or sum(len(v) for v in raw if v is not None) > budget:
            return rows, None
        row = [to_json(v, d) for v, d in zip(raw, descriptions, strict=True)]
        budget -= json_size(row)
        if budget < 0:
            return rows, None
        rows.append(row)


def _drain(connection: Connection, results: Iterator[ResultType]) -> tuple[ExecuteResult, bool]:
    """Read and discard every result, keeping the counts of the last one."""
    end: Any = {}
    try:
        for result in results:
            end = result
            while "columns" in result:
                connection.broker.budget = EXECUTE_ROW_LIMIT
                row, end = connection.get_row(raw=True)
                if row is None:
                    break
            connection.broker.budget = EXECUTE_ROW_LIMIT
    except ReadLimitError:
        raise ToolError(
            f"The statement returned a row larger than {EXECUTE_ROW_LIMIT // 1024 // 1024} MiB, "
            "which mysql_execute does not read, so the connection was closed; MySQL stops the "
            "statement when it next sends a row. Changes it made may have been kept; check "
            "with mysql_query, and read rows with mysql_query."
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
