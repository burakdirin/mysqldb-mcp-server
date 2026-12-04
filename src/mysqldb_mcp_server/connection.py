"""Connections to MySQL: bounded reads, a socket that can be cut, and killing a session.

Connector/Python's pure-Python blocking connection is used, from worker threads. Its asyncio
connection does not check the server's host name under VERIFY_IDENTITY (26.10.0).
"""

import contextlib
import socket
import threading
import time
from collections.abc import Callable, Generator
from typing import Any

from mysql.connector import errorcode
from mysql.connector.connection import MySQLConnection
from mysql.connector.constants import ClientFlag
from mysql.connector.errors import Error as MySQLError
from mysql.connector.errors import InterfaceError, OperationalError, ReadTimeoutError
from mysql.connector.network import MySQLSocket, MySQLTCPSocket, NetworkBrokerPlain

from .config import Config

# Seconds the separate connection that kills a session may take for each step, and in all.
KILL_TIMEOUT = 2
KILL_SECONDS = 3
# Seconds no new connection is opened after one could not be made.
CONNECT_COOLDOWN = 10
_PACKET_HEADER_LENGTH = 4


class ReadLimitError(Exception):
    """MySQL sent more than the call may read."""

    def __init__(self) -> None:
        super().__init__("MySQL sent more than this call may read")


class ConnectGate:
    """Stops opening connections for a while after one could not be made.

    Every connection that MySQL accepts but that does not complete counts toward the server's
    max_connect_errors, after which MySQL refuses every connection from this host until
    FLUSH HOSTS. So after a failed attempt no connection is opened for CONNECT_COOLDOWN
    seconds, and then one at a time until one succeeds.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._failed_at: float | None = None
        self._trying = False

    @contextlib.contextmanager
    def attempt(self, address: str) -> Generator[None, None, None]:
        """Allow one connection attempt; it fails if it raises anything but a server error."""
        with self._lock:
            if self._failed_at is not None:
                remaining = self._failed_at + CONNECT_COOLDOWN - time.monotonic()
                if remaining > 0 or self._trying:
                    raise ConnectRefusedError(address, max(remaining, 1))
                self._trying = True
        try:
            yield
        except MySQLError as exc:
            self._record(failed=not exc.sqlstate)  # An error sent by MySQL means it answered.
            raise
        except OSError:
            self._record(failed=True)
            raise
        except BaseException:
            self._record(failed=None)  # Given up on by the caller: says nothing about MySQL.
            raise
        self._record(failed=False)

    def _record(self, *, failed: bool | None) -> None:
        with self._lock:
            self._trying = False
            if failed is not None:
                self._failed_at = time.monotonic() if failed else None


class ConnectRefusedError(Exception):
    """No connection was attempted because a recent one failed."""

    def __init__(self, address: str, remaining: float) -> None:
        super().__init__(
            f"MySQL at {address} did not accept a recent connection, so none is opened for a "
            f"while (each failed attempt counts toward its max_connect_errors). Retry in "
            f"{remaining:.0f} s."
        )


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
                    raise ReadLimitError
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


class Connection(MySQLConnection):
    """A connection whose reads can be capped and whose socket can be cut from another thread.

    Both rely on overriding protected parts of Connector/Python 26.
    """

    def __init__(
        self, *, require_tls: bool, on_open: Callable[["Connection"], None], **kwargs: Any
    ) -> None:
        self.broker = _Broker()
        self._require_tls = require_tls
        self._on_open = on_open
        super().__init__(**kwargs)

    def _get_connection(self) -> MySQLSocket:
        connection = _TCPSocket(
            self.server_host, self.server_port, force_ipv6=self._force_ipv6, broker=self.broker
        )
        connection.set_connection_timeout(self._connection_timeout)
        self._on_open(self)
        return connection

    def _do_handshake(self) -> None:
        super()._do_handshake()
        # PREFERRED and REQUIRED both use TLS when the server offers it; REQUIRED refuses
        # before authenticating when it does not.
        if self._require_tls and not self._client_flags & ClientFlag.SSL:
            raise InterfaceError("The server does not offer TLS, which REQUIRED needs.", 2026)

    def abort(self) -> None:
        """Shut the socket down, so that a read blocked in another thread returns at once.

        May be called from another thread at any time, so the socket is read once. Only the
        raw socket is shut down, not the TLS layer, whose shutdown would let a concurrent write
        go out unencrypted. The socket is not closed here: the thread using it closes it, as
        closing it under that thread could hand its number to another connection.
        """
        mysql_socket = self._socket
        raw = mysql_socket.sock if mysql_socket is not None else None
        if raw is not None:
            with contextlib.suppress(OSError):
                socket.socket.shutdown(raw, socket.SHUT_RDWR)

    def discard(self) -> None:
        """Close the socket without telling MySQL, as when a statement may still be sending.

        Closing normally would first read everything the statement has left. With the socket
        closed, MySQL ends the session the next time it writes to it.
        """
        self.abort()
        if self._socket is not None:
            self._socket.close_connection()
        self._release()

    def close(self) -> None:
        try:
            super().close()
        finally:
            self._release()

    def _release(self) -> None:
        """Drop the socket, and with it the TLS state and certificates it holds (about 0.5 MB).

        Tracebacks of failed calls keep connections alive in reference cycles until Python's
        garbage collector runs, which it does not do for memory it does not track.
        """
        self._socket = None

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        """All rows of a statement of the server's own, such as SHOW GRANTS."""
        cursor = self.cursor()
        try:
            cursor.execute(sql)
            return [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def identity(self) -> tuple[int, str]:
        """This session's thread id and the server's UUID, which tell the session apart.

        The id from the handshake would be a proxy's own behind a proxy or router.
        """
        thread_id, server_uuid = self.rows("SELECT CONNECTION_ID(), @@server_uuid")[0]
        return int(thread_id), str(server_uuid)


def connect(
    config: Config,
    gate: ConnectGate,
    *,
    timeout: int | None = None,
    on_open: Callable[[Connection], None] = lambda _: None,
) -> Connection:
    """Open a connection; `timeout` bounds connecting and every later read and write.

    By default the timeout is a little longer than the call's, as a safety net: the call's
    deadline gives up on the connection before it expires. `on_open` is called with the
    connection before it connects; whatever it raises ends the attempt.
    """
    with gate.attempt(f"{config.host}:{config.port}"):
        return _open(config, timeout or config.query_timeout + KILL_TIMEOUT, on_open)


def _open(config: Config, timeout: int, on_open: Callable[[Connection], None]) -> Connection:
    return Connection(
        require_tls=config.ssl_mode == "REQUIRED",
        on_open=on_open,
        host=config.host,
        port=config.port,
        user=config.user,
        password=config.password,
        database=config.database,
        # Without multi-statements, MySQL rejects "SELECT 1; DROP TABLE t" as a syntax error.
        client_flags=[-ClientFlag.MULTI_STATEMENTS],
        allow_local_infile=False,
        autocommit=True,
        connection_timeout=timeout,
        read_timeout=timeout,
        write_timeout=timeout,
        ssl_disabled=config.ssl_mode == "DISABLED",
        ssl_ca=config.ssl_ca,
        ssl_verify_cert=config.ssl_mode in ("VERIFY_CA", "VERIFY_IDENTITY"),
        ssl_verify_identity=config.ssl_mode == "VERIFY_IDENTITY",
    )


def kill(config: Config, gate: ConnectGate, thread_id: int, server_uuid: str) -> str | None:
    """Kill a session from a new connection; return why it could not be, or None if it was.

    Every account may kill its own sessions. Behind a proxy or load balancer the new connection
    may reach another server, where the same id is someone else's session, so the kill only
    happens on the server with the given UUID.

    Never kill a session MySQL may be blocked writing to: with TLS, MySQL 8.4 and 9.7 can then
    write the session's data into other, newly opened connections. Close the session's socket
    first, so that such a write fails, and give MySQL a moment to notice.

    KILL only marks the session, whose statement goes on until it next checks (a scan in the
    tests ran up to 10 ms longer). So this returns once the session is gone, and the call's
    slot is held until then. Every account sees its own sessions in
    performance_schema.processlist, which is empty, and the wait skipped, when the Performance
    Schema is off.
    """
    # Each step has its own timeout; this bounds them together, even against a server that
    # answers one byte at a time.
    opened: list[Connection] = []
    deadline = threading.Timer(KILL_SECONDS, lambda: [c.abort() for c in opened])
    deadline.start()
    killed = False
    try:
        killer = connect(config, gate, timeout=KILL_TIMEOUT, on_open=opened.append)
        try:
            _, reached = killer.identity()
            if reached != server_uuid:
                return "a new connection reached another MySQL server"
            killer.cmd_query(f"KILL {thread_id}")
            killed = True
            sql = f"SELECT 1 FROM performance_schema.processlist WHERE id = {thread_id:d}"  # noqa: S608
            while killer.rows(sql):
                time.sleep(0.01)
        finally:
            with contextlib.suppress(MySQLError, OSError):
                killer.close()
    except ConnectRefusedError:
        return "no connection is opened for a while after a failed one"
    except (MySQLError, OSError) as exc:
        return _kill_failure(exc, killed=killed)
    finally:
        deadline.cancel()
    return None


def _kill_failure(exc: MySQLError | OSError, *, killed: bool) -> str | None:
    """Why the statement may still run, from the error that ended a kill, or None if it won't."""
    if isinstance(exc, MySQLError) and exc.errno == errorcode.ER_NO_SUCH_THREAD:  # Already gone.
        return None
    # Errors MySQL sends name the problem; the connector's own are about not reaching it.
    from_mysql = isinstance(exc, MySQLError) and bool(exc.sqlstate)
    if killed:  # Only watching the session end failed.
        return None if from_mysql else "MySQL was still ending it"
    return describe(exc) if from_mysql else "MySQL did not respond"


def describe(exc: Exception) -> str:
    """One line about a connector or socket error."""
    text = exc.msg if isinstance(exc, MySQLError) and exc.msg else str(exc)
    return first_line(text) or type(exc).__name__


def first_line(text: str) -> str:
    """Error messages are kept to one line: MySQL's are, and the model needs no more."""
    lines = text.strip().splitlines()
    return lines[0][:500] if lines else ""
