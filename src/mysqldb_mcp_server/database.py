"""MySQL access: one connection per call, a hard deadline, bounded reads and clear errors.

Connector/Python's pure-Python blocking connection runs in worker threads. Its asyncio
connection does not check the server's host name under VERIFY_IDENTITY (26.10.0).
"""

import contextlib
import json
import logging
import socket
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
from mysql.connector.errors import InterfaceError, OperationalError, ReadTimeoutError
from mysql.connector.network import MySQLSocket, MySQLTCPSocket, NetworkBrokerPlain
from mysql.connector.types import DescriptionType, ResultType
from pydantic import BaseModel, Field

from .config import Config
from .privileges import write_privileges
from .statements import read_only_violation

logger = logging.getLogger(__name__)
T = TypeVar("T")

# Upper bound on the UTF-8 size of what mysql_query hands back to the model.
MAX_RESULT_BYTES = 256_000
# Longest statement either tool accepts, in characters.
MAX_SQL_LENGTH = 1_000_000
# Most bytes a call reads from MySQL: mysql_query in total, mysql_execute per row. The
# connector holds whole rows in memory, several times over while parsing them.
READ_LIMIT = 4 * 1024 * 1024
# Calls that run at once; further calls wait for a free slot before their deadline starts.
_CONCURRENT_CALLS = 32
# Seconds the separate connection that stops a statement may take for each step.
_KILL_TIMEOUT = 5
# Integers beyond this lose precision in common JSON parsers.
_MAX_SAFE_INT = 2**53 - 1
# Collation id MySQL reports for binary strings and non-string types.
_BINARY = 63
_PACKET_HEADER_LENGTH = 4

# How many offending privileges the startup error names.
_PRIVILEGES_SHOWN = 5
READ_ONLY_PRIVILEGES = {"USAGE", "SELECT", "SHOW VIEW", "SHOW DATABASES", "PROCESS"}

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


class AccountError(Exception):
    """The MySQL account may change data or the server, or its privileges are unknown."""


# Reads the results of a statement. Returns what it read and whether it read everything; if
# not, the statement may still be running on the server.
_Reader = Callable[["_Connection", Iterator[ResultType]], tuple[T, bool]]


class Database:
    def __init__(self, config: Config) -> None:
        self._config = config
        self._limiters: tuple[anyio.CapacityLimiter, anyio.CapacityLimiter] | None = None

    async def query(self, sql: str) -> QueryResult:
        """Run one reading statement in a read-only transaction; return at most max_rows rows."""
        reader = partial(_read_rows, max_rows=self._config.max_rows)
        return await self._run(sql, reader, read_only=True)

    async def execute(self, sql: str) -> ExecuteResult:
        """Run one statement with autocommit, discarding any rows it returns."""
        return await self._run(sql, _drain, read_only=False)

    async def _run(self, sql: str, reader: _Reader[T], *, read_only: bool) -> T:
        """Run one statement in a worker thread, bounded by the query timeout.

        At the deadline, or when the client cancels the call, the thread is abandoned: its
        socket is cut and its connection killed, which also stops the statement on the server.
        """
        if not sql.strip():
            raise ToolError("The sql argument is empty; send one SQL statement.")
        if len(sql) > MAX_SQL_LENGTH:
            raise ToolError(f"The statement is longer than {MAX_SQL_LENGTH:,} characters.")
        if self._limiters is None:
            self._limiters = (
                anyio.CapacityLimiter(_CONCURRENT_CALLS),
                # Room for the threads that stop statements and for abandoned ones.
                anyio.CapacityLimiter(3 * _CONCURRENT_CALLS),
            )
        slots, threads = self._limiters
        cfg = self._config
        address = f"{cfg.host}:{cfg.port}"
        session = _Session(cfg)
        run = partial(session.run, sql, reader, read_only=read_only)
        async with slots:
            try:
                with anyio.fail_after(cfg.query_timeout):
                    return await anyio.to_thread.run_sync(
                        run, abandon_on_cancel=True, limiter=threads
                    )
            except TimeoutError:
                if not session.connected:
                    raise ToolError(f"Timed out connecting to MySQL at {address}.") from None
                stopped = await _stop(session, threads)
                raise ToolError(_timeout_message(cfg.query_timeout, stopped, read_only)) from None
            except MySQLError as exc:
                if exc.sqlstate:  # Only errors the server sends carry an SQLSTATE.
                    message = _first_line(exc.msg or str(exc))
                    raise ToolError(f"MySQL error {exc.errno}: {message}") from exc
                raise _connection_error(exc, address, connected=session.connected) from exc
            # The connector passes some socket and TLS errors through as they are.
            except OSError as exc:
                raise _connection_error(exc, address, connected=session.connected) from exc
            finally:
                if not session.finished:  # The client cancelled the call.
                    await _stop(session, threads)


async def _stop(session: "_Session", threads: anyio.CapacityLimiter) -> bool:
    """Stop the session's statement, shielded from cancellation and bounded in time."""
    with anyio.CancelScope(shield=True), anyio.move_on_after(3 * _KILL_TIMEOUT):
        return await anyio.to_thread.run_sync(session.stop, abandon_on_cancel=True, limiter=threads)
    return False


def _timeout_message(timeout: int, stopped: bool, read_only: bool) -> str:
    message = f"The statement ran longer than the {timeout}-second limit"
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


class _ReadLimitError(Exception):
    """MySQL sent more than the call may read."""


class _Broker(NetworkBrokerPlain):
    """Reads packets like Connector/Python's own broker, within an optional byte budget.

    The budget is checked against a packet's length before its payload is read, so a huge row
    is refused without being allocated.
    """

    def __init__(self) -> None:
        super().__init__()
        self.budget: int | None = None

    def recv(self, sock: socket.socket, address: str) -> bytearray:
        try:
            header = self._recv_chunk(sock, size=_PACKET_HEADER_LENGTH)
            length = int.from_bytes(header[:3], "little")
            self._pktnr = header[3]
            if self.budget is not None:
                if length > self.budget:
                    raise _ReadLimitError
                self.budget -= length
            return header + self._recv_chunk(sock, size=length)
        except TimeoutError as err:
            raise ReadTimeoutError(errno=3024, msg="Timed out reading from MySQL") from err
        except OSError as err:
            raise OperationalError(errno=2055, values=(address, str(err))) from err


class _TCPSocket(MySQLTCPSocket):
    def __init__(self, host: str, port: int, *, force_ipv6: bool, broker: _Broker) -> None:
        super().__init__(host=host, port=port, force_ipv6=force_ipv6)
        self._netbroker = broker


class _Connection(MySQLConnection):
    """A connection whose reads can be capped and whose socket can be cut from another thread.

    Both rely on overriding protected parts of Connector/Python 26.
    """

    def __init__(self, *, require_tls: bool, **kwargs: Any) -> None:
        self.broker = _Broker()
        self._require_tls = require_tls
        super().__init__(**kwargs)

    def _get_connection(self) -> MySQLSocket:
        connection = _TCPSocket(
            self.server_host, self.server_port, force_ipv6=self._force_ipv6, broker=self.broker
        )
        connection.set_connection_timeout(self._connection_timeout)
        return connection

    def _do_handshake(self) -> None:
        super()._do_handshake()
        # PREFERRED and REQUIRED both use TLS when the server offers it; REQUIRED refuses
        # before authenticating when it does not.
        if self._require_tls and not self._client_flags & ClientFlag.SSL:
            raise InterfaceError("The server does not offer TLS, which REQUIRED needs.", 2026)

    def abort(self) -> None:
        """Cut the socket, so that a read blocked in another thread returns at once."""
        if self._socket is not None and self._socket.sock is not None:
            with contextlib.suppress(OSError):
                self._socket.sock.shutdown(socket.SHUT_RDWR)


def _connect(config: Config, *, timeout: int | None = None) -> _Connection:
    """Open a connection; `timeout` bounds connecting and every later read and write."""
    io_timeout = timeout or config.query_timeout + _KILL_TIMEOUT
    return _Connection(
        require_tls=config.ssl_mode == "REQUIRED",
        host=config.host,
        port=config.port,
        user=config.user,
        password=config.password,
        database=config.database,
        # Without multi-statements, MySQL rejects "SELECT 1; DROP TABLE t" as a syntax error.
        client_flags=[-ClientFlag.MULTI_STATEMENTS],
        allow_local_infile=False,
        autocommit=True,
        connection_timeout=timeout or config.query_timeout,
        # A safety net: the deadline cuts the socket long before these expire.
        read_timeout=io_timeout,
        write_timeout=io_timeout,
        ssl_disabled=config.ssl_mode == "DISABLED",
        ssl_ca=config.ssl_ca,
        ssl_verify_cert=config.ssl_mode in ("VERIFY_CA", "VERIFY_IDENTITY"),
        ssl_verify_identity=config.ssl_mode == "VERIFY_IDENTITY",
    )


class _Session:
    """One statement on its own connection, run in a worker thread.

    A new connection per call means nothing a statement leaves in its session (variables,
    temporary tables, named locks, an open transaction) reaches the next call.
    """

    def __init__(self, config: Config) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._connection: _Connection | None = None
        self.connected = False
        self.finished = False

    def run(self, sql: str, reader: _Reader[T], *, read_only: bool) -> T:
        if read_only and (reason := read_only_violation(sql)):
            raise ToolError(reason)
        connection = _connect(self._config)
        with self._lock:
            if self.finished:  # The caller gave up while this thread was connecting.
                connection.shutdown()
                raise TimeoutError
            self._connection, self.connected = connection, True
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
        """Cut the connection and kill it from a second one, which stops its statement.

        Every account may kill its own connections; cutting the socket alone would leave the
        statement running until the server next writes to it. Returns whether the statement is
        known to be stopped.
        """
        with self._lock:
            connection, self._connection = self._connection, None
            self.finished = True
        if connection is None:
            return True
        connection.abort()
        thread_id = connection.connection_id
        try:
            killer = _connect(self._config, timeout=_KILL_TIMEOUT)
            try:
                killer.cmd_query(f"KILL {thread_id}")
            finally:
                with contextlib.suppress(MySQLError, OSError):
                    killer.close()
        except MySQLError as exc:
            if exc.errno == errorcode.ER_NO_SUCH_THREAD:  # Already gone.
                return True
            logger.warning("Could not stop MySQL connection %s: %s", thread_id, _describe(exc))
            return False
        except OSError as exc:
            logger.warning("Could not stop MySQL connection %s: %s", thread_id, _describe(exc))
            return False
        return True


def check_read_only_account(config: Config) -> None:
    """Refuse an account whose active privileges go beyond reading.

    mysql_query's own checks cannot stop everything a privileged account can do through a
    SELECT, such as built-in functions and stored functions that change the server.
    """
    try:
        connection = _connect(config)
        try:
            cursor = connection.cursor()
            # Without FOR, SHOW GRANTS includes the privileges of the session's active roles,
            # which are the roles every call of this server runs with.
            cursor.execute("SHOW GRANTS")
            grants = [str(row[0]) for row in cursor.fetchall()]
        finally:
            connection.close()
    except (MySQLError, OSError) as exc:
        raise AccountError(
            f"Could not check the privileges of MySQL user {config.user!r} at "
            f"{config.host}:{config.port}: {_describe(exc)}"
        ) from exc
    if extra := write_privileges(grants, allowed=READ_ONLY_PRIVILEGES):
        shown = extra[:_PRIVILEGES_SHOWN]
        named = ", ".join(shown) + (
            f" and {len(extra) - len(shown)} more" if extra[len(shown) :] else ""
        )
        raise AccountError(
            f"MySQL user {config.user!r} has privileges beyond reading ({named}), "
            "so the server will not start read-only. Use an account with only SELECT and "
            "SHOW VIEW, as the README shows, or set MYSQL_ALLOW_WRITE=true to allow changes."
        )


def _read_rows(
    connection: _Connection, results: Iterator[ResultType], *, max_rows: int
) -> tuple[QueryResult, bool]:
    """Read rows until the end, max_rows or MAX_RESULT_BYTES, whichever comes first."""
    try:
        first = next(results)
    except _ReadLimitError:
        raise ToolError(_TOO_MANY_COLUMNS) from None
    descriptions = cast("list[DescriptionType]", first.get("columns") or [])
    columns = [Column(name=d[0], type=_type_name(d)) for d in descriptions]
    size = _json_size([c.model_dump() for c in columns])
    if size > MAX_RESULT_BYTES:
        raise ToolError(_TOO_MANY_COLUMNS)
    rows: list[list[Any]] = []
    complete = not descriptions
    while not complete:
        try:
            raw = cast("tuple[bytes | None, ...] | None", connection.get_row(raw=True)[0])
        except _ReadLimitError:
            break
        if raw is None:
            complete = True
        # A row whose raw bytes cannot fit is not converted.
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


_TOO_MANY_COLUMNS = (
    "The result has too many columns, or column names too long, to return; select fewer."
)


def _drain(connection: _Connection, results: Iterator[ResultType]) -> tuple[ExecuteResult, bool]:
    """Read and discard every result, keeping the counts of the last one."""
    last: ResultType = {}
    try:
        for result in results:
            if "columns" in result:
                connection.broker.budget = READ_LIMIT
                while connection.get_row(raw=True)[0] is not None:
                    connection.broker.budget = READ_LIMIT
            last = result
            connection.broker.budget = READ_LIMIT
    except _ReadLimitError:
        raise ToolError(
            f"The statement returned a row larger than {READ_LIMIT // 1024 // 1024} MiB, which "
            "mysql_execute does not read, so it was stopped. Changes it made before that may "
            "have been kept; check with mysql_query, and read rows with mysql_query."
        ) from None
    counts = {
        "rows_affected": last.get("affected_rows", 0),
        "last_insert_id": last.get("insert_id", 0),
    }
    return ExecuteResult.model_validate(counts), True


def _describe(exc: Exception) -> str:
    """One line about a connector or socket error."""
    text = exc.msg if isinstance(exc, MySQLError) and exc.msg else str(exc)
    return _first_line(text) or type(exc).__name__


def _connection_error(exc: Exception, address: str, *, connected: bool) -> ToolError:
    message = _describe(exc)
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
