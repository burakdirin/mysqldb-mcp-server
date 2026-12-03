"""MySQL access: one connection per call, a hard deadline, streamed rows and clear errors.

Connector/Python's pure-Python blocking connection is used, in worker threads: its asyncio
connection does not check the server's host name under VERIFY_IDENTITY (26.10.0).
"""

import json
import logging
import threading
from collections.abc import Callable, Iterator
from decimal import Decimal
from functools import partial
from typing import Any, TypeVar, cast

import anyio
from mcp.server.mcpserver.exceptions import ToolError
from mysql.connector import errorcode
from mysql.connector.connection import MySQLConnection
from mysql.connector.constants import ClientFlag, FieldFlag, FieldType
from mysql.connector.errors import Error as MySQLError
from mysql.connector.types import DescriptionType, ResultType
from pydantic import BaseModel, Field

from .config import Config
from .statements import read_only_violation

logger = logging.getLogger(__name__)
T = TypeVar("T")

# Upper bound on the UTF-8 size of the rows handed back to the model.
MAX_RESULT_BYTES = 256_000
# Seconds the separate connection that stops a statement may take to connect.
_KILL_TIMEOUT = 5
# Integers beyond this lose precision in common JSON parsers.
_MAX_SAFE_INT = 2**53 - 1
# Error numbers from here on are raised by the client; lower ones are sent by the server.
_FIRST_CLIENT_ERROR = 2000
# Collation id MySQL reports for binary strings and non-string types.
_BINARY = 63

_INTEGERS = {FieldType.TINY, FieldType.SHORT, FieldType.INT24, FieldType.LONG,
             FieldType.LONGLONG, FieldType.YEAR}  # fmt: skip
_TYPE_NAMES = {
    FieldType.DECIMAL: "DECIMAL",
    FieldType.NEWDECIMAL: "DECIMAL",
    FieldType.TINY: "TINYINT",
    FieldType.SHORT: "SMALLINT",
    FieldType.INT24: "MEDIUMINT",
    FieldType.LONG: "INT",
    FieldType.LONGLONG: "BIGINT",
    FieldType.FLOAT: "FLOAT",
    FieldType.DOUBLE: "DOUBLE",
    FieldType.NULL: "NULL",
    FieldType.TIMESTAMP: "TIMESTAMP",
    FieldType.DATE: "DATE",
    FieldType.NEWDATE: "DATE",
    FieldType.TIME: "TIME",
    FieldType.DATETIME: "DATETIME",
    FieldType.YEAR: "YEAR",
    FieldType.BIT: "BIT",
    FieldType.VECTOR: "VECTOR",
    FieldType.JSON: "JSON",
    FieldType.GEOMETRY: "GEOMETRY",
}
# String types, named by whether they hold text or bytes.
_STRING_NAMES = {
    FieldType.STRING: ("CHAR", "BINARY"),
    FieldType.VAR_STRING: ("VARCHAR", "VARBINARY"),
    FieldType.VARCHAR: ("VARCHAR", "VARBINARY"),
    FieldType.TINY_BLOB: ("TEXT", "BLOB"),
    FieldType.MEDIUM_BLOB: ("TEXT", "BLOB"),
    FieldType.LONG_BLOB: ("TEXT", "BLOB"),
    FieldType.BLOB: ("TEXT", "BLOB"),
}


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


class ExecuteResult(BaseModel):
    rows_affected: int = Field(description="Rows the statement changed, as MySQL counts them.")
    last_insert_id: int = Field(
        description="First AUTO_INCREMENT value the statement generated, or 0 if none."
    )


# Reads the results of a statement. Returns what it read and whether it read everything; if
# not, the statement may still be running on the server.
_Reader = Callable[[MySQLConnection, Iterator[ResultType]], tuple[T, bool]]


class Database:
    def __init__(self, config: Config) -> None:
        self._config = config

    async def query(self, sql: str) -> QueryResult:
        """Run one reading statement in a read-only transaction; return at most max_rows rows."""
        if reason := read_only_violation(sql):
            raise ToolError(reason)
        max_rows = self._config.max_rows
        return await self._run(sql, partial(_read_rows, max_rows=max_rows), read_only=True)

    async def execute(self, sql: str) -> ExecuteResult:
        """Run one statement with autocommit, discarding any rows it returns."""
        return await self._run(sql, _drain, read_only=False)

    async def _run(self, sql: str, reader: _Reader[T], *, read_only: bool) -> T:
        """Run one statement in a worker thread, bounded by the query timeout.

        At the deadline, or when the client cancels the call, the thread is abandoned and its
        connection killed, which also stops the statement on the server.
        """
        session = _Session(self._config)
        address = f"{self._config.host}:{self._config.port}"
        timeout = self._config.query_timeout
        run = partial(session.run, sql, reader, read_only=read_only)
        try:
            with anyio.fail_after(timeout):
                return await anyio.to_thread.run_sync(run, abandon_on_cancel=True)
        except TimeoutError:
            if not session.connected:
                raise ToolError(f"Timed out connecting to MySQL at {address}") from None
            raise ToolError(
                f"The statement ran longer than the {timeout}-second limit and was stopped. "
                "Narrow it down, for example with a WHERE clause, a LIMIT or an index."
            ) from None
        except MySQLError as exc:
            if _is_server_error(exc):
                message = _first_line(exc.msg or str(exc))
                raise ToolError(f"MySQL error {exc.errno}: {message}") from exc
            raise _connection_error(exc, address, connected=session.connected) from exc
        # The connector passes some socket and TLS errors through as they are.
        except OSError as exc:
            raise _connection_error(exc, address, connected=session.connected) from exc
        finally:
            if not session.finished:
                with anyio.CancelScope(shield=True):
                    await anyio.to_thread.run_sync(session.stop)


class _Session:
    """One statement on its own connection, run in a worker thread.

    A new connection per call means nothing a statement leaves in its session (variables,
    temporary tables, named locks, an open transaction) reaches the next call.
    """

    def __init__(self, config: Config) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._thread_id: int | None = None
        self.connected = False
        self.finished = False

    def run(self, sql: str, reader: _Reader[T], *, read_only: bool) -> T:
        connection = _connect(self._config)
        with self._lock:
            if self.finished:  # The caller gave up while this thread was connecting.
                connection.shutdown()
                raise TimeoutError
            self._thread_id = connection.connection_id
            self.connected = True
        complete = False
        try:
            timeout = self._config.query_timeout
            # max_execution_time covers only SELECT and hints can lift it, so the deadline is
            # what bounds a call; these limits are a courtesy to the server.
            limits = f"max_execution_time = {timeout * 1000}, lock_wait_timeout = {timeout}"
            if read_only:
                connection.cmd_query(f"SET SESSION transaction_read_only = ON, {limits}")
                connection.cmd_query("START TRANSACTION READ ONLY")
            else:
                connection.cmd_query(f"SET SESSION {limits}")
            # Sends the statement as is (a cursor would rewrite DELIMITER commands) and yields
            # each result in turn, as a CALL can return several.
            result, complete = reader(connection, connection.cmd_query_iter(sql))
            return result
        except MySQLError as exc:
            complete = _is_server_error(exc)  # MySQL reported an error: the statement is over.
            raise
        finally:
            if complete:
                with self._lock:
                    self._thread_id, self.finished = None, True
                try:
                    connection.close()
                except (MySQLError, OSError):
                    connection.shutdown()
            else:
                # Closing normally would first read every row the statement has left.
                self.stop()
                connection.shutdown()

    def stop(self) -> None:
        """Kill the connection from a second one, which stops its statement at once.

        Every account may kill its own connections. Dropping the socket instead would leave
        the statement running until the server next writes to it.
        """
        with self._lock:
            thread_id, self._thread_id = self._thread_id, None
            self.finished = True
        if thread_id is None:
            return
        try:
            killer = _connect(self._config, timeout=_KILL_TIMEOUT)
            try:
                killer.cmd_query(f"KILL {thread_id}")
            finally:
                killer.close()
        except MySQLError as exc:
            if exc.errno != errorcode.ER_NO_SUCH_THREAD:  # Already gone.
                logger.warning("Could not stop MySQL connection %s: %s", thread_id, exc)
        except OSError as exc:
            logger.warning("Could not stop MySQL connection %s: %s", thread_id, exc)


def _connect(config: Config, timeout: int | None = None) -> MySQLConnection:
    connection = MySQLConnection(
        host=config.host,
        port=config.port,
        user=config.user,
        password=config.password,
        database=config.database,
        # Without multi-statements, MySQL rejects "SELECT 1; DROP TABLE t" as a syntax error.
        client_flags=[-ClientFlag.MULTI_STATEMENTS],
        allow_local_infile=False,
        autocommit=True,
        # Bounds connecting and every socket read, so that a worker thread whose call was
        # abandoned cannot block for long even if its connection could not be killed.
        connection_timeout=timeout or config.query_timeout + _KILL_TIMEOUT,
        ssl_disabled=config.ssl_mode == "DISABLED",
        ssl_ca=config.ssl_ca,
        ssl_verify_cert=config.ssl_mode in ("VERIFY_CA", "VERIFY_IDENTITY"),
        ssl_verify_identity=config.ssl_mode == "VERIFY_IDENTITY",
    )
    # PREFERRED and REQUIRED both use TLS when the server offers it; only REQUIRED insists.
    if config.ssl_mode == "REQUIRED" and not connection.is_secure:
        connection.shutdown()
        raise ToolError(
            f"MySQL at {config.host}:{config.port} does not offer TLS, "
            "which MYSQL_SSL_MODE=REQUIRED needs."
        )
    return connection


def _read_rows(
    connection: MySQLConnection, results: Iterator[ResultType], *, max_rows: int
) -> tuple[QueryResult, bool]:
    """Read rows until the end, max_rows or MAX_RESULT_BYTES, whichever comes first."""
    descriptions = cast("list[DescriptionType]", next(results).get("columns") or [])
    columns = [Column(name=d[0], type=_type_name(d)) for d in descriptions]
    rows: list[list[Any]] = []
    size = 0
    complete = not descriptions
    while not complete:
        raw = cast("tuple[bytes | None, ...] | None", connection.get_row(raw=True)[0])
        if raw is None:
            complete = True
        # The connector holds a whole row in memory (at most the server's
        # max_allowed_packet); a row whose raw bytes cannot fit is not converted.
        elif len(rows) == max_rows or sum(len(v) for v in raw if v is not None) > (
            MAX_RESULT_BYTES - size
        ):
            break
        else:
            row = [_to_json(v, d) for v, d in zip(raw, descriptions, strict=True)]
            size += _json_size(row)
            if size > MAX_RESULT_BYTES:
                break
            rows.append(row)
    # Only a CALL, which mysql_query refuses, could return further results.
    complete = complete and not connection.have_next_result
    result = QueryResult(columns=columns, rows=rows, row_count=len(rows), truncated=not complete)
    return result, complete


def _drain(
    connection: MySQLConnection, results: Iterator[ResultType]
) -> tuple[ExecuteResult, bool]:
    """Read and discard every result, keeping the counts of the last one."""
    last: ResultType = {}
    for result in results:
        if "columns" in result:
            while connection.get_row(raw=True)[0] is not None:
                pass
        last = result
    counts = {
        "rows_affected": last.get("affected_rows", 0),
        "last_insert_id": last.get("insert_id", 0),
    }
    return ExecuteResult.model_validate(counts), True


def _is_server_error(exc: MySQLError) -> bool:
    return bool(exc.errno) and exc.errno < _FIRST_CLIENT_ERROR


def _connection_error(exc: Exception, address: str, *, connected: bool) -> ToolError:
    text = exc.msg if isinstance(exc, MySQLError) and exc.msg else str(exc)
    message = _first_line(text) or type(exc).__name__
    if not connected:
        return ToolError(f"Cannot connect to MySQL at {address}: {message}")
    return ToolError(f"Lost the connection to MySQL at {address}: {message}")


def _type_name(description: DescriptionType) -> str:
    type_code, flags, charset = description[1], description[7], description[8]
    if flags & FieldFlag.ENUM:
        return "ENUM"
    if flags & FieldFlag.SET:
        return "SET"
    if type_code in _STRING_NAMES:
        text, binary = _STRING_NAMES[type_code]
        return binary if charset == _BINARY else text
    name = _TYPE_NAMES.get(type_code, "UNKNOWN")
    unsigned = type_code in _INTEGERS - {FieldType.YEAR} and flags & FieldFlag.UNSIGNED
    return f"{name} UNSIGNED" if unsigned else name


def _to_json(value: bytes | None, description: DescriptionType) -> Any:
    """Convert one value as MySQL's text protocol sends it to JSON, by column type."""
    if value is None:
        return None
    if convert := _CONVERTERS.get(description[1]):
        return convert(value)
    if description[8] == _BINARY:  # BINARY, VARBINARY, BLOB, GEOMETRY, VECTOR
        return "0x" + value.hex()
    return value.decode(errors="replace")


def _first_line(text: str) -> str:
    """Error messages are kept to one line: MySQL's are, and the model needs no more."""
    lines = text.strip().splitlines()
    return lines[0][:500] if lines else ""


def _safe_int(value: int) -> int | str:
    """Keep integers that JSON consumers cannot hold exactly as strings."""
    return value if abs(value) <= _MAX_SAFE_INT else str(value)


def _parse_int(text: str | bytes) -> int | str:
    return _safe_int(int(text))


def _parse_float(text: str) -> float | str:
    """Keep numbers a float cannot represent exactly as strings."""
    value = float(text)
    return value if Decimal(repr(value)) == Decimal(text) else text


def _parse_json(value: bytes) -> Any:
    return json.loads(value, parse_int=_parse_int, parse_float=_parse_float)


# The text protocol sends values as MySQL formats them, so exact values (DECIMAL, TIME, zero
# dates) keep their exact form as strings. Types not listed are text, or hex if binary.
_CONVERTERS: dict[int, Callable[[bytes], Any]] = {
    **dict.fromkeys(_INTEGERS, _parse_int),
    FieldType.FLOAT: float,
    FieldType.DOUBLE: float,
    FieldType.BIT: lambda value: _safe_int(int.from_bytes(value)),
    FieldType.DECIMAL: bytes.decode,
    FieldType.NEWDECIMAL: bytes.decode,
    FieldType.DATE: bytes.decode,
    FieldType.NEWDATE: bytes.decode,
    FieldType.TIME: bytes.decode,
    # ISO 8601 needs a T between date and time; MySQL accepts both forms back.
    FieldType.DATETIME: lambda value: value.decode().replace(" ", "T", 1),
    FieldType.TIMESTAMP: lambda value: value.decode().replace(" ", "T", 1),
    FieldType.JSON: _parse_json,
}


def _json_size(row: list[Any]) -> int:
    return len(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()) + 1
