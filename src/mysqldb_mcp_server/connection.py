"""Connections to MySQL: bounded reads, a socket that can be cut, and killing a session.

Connector/Python's pure-Python blocking connection is used, from worker threads. Its asyncio
connection does not check the server's host name under VERIFY_IDENTITY (26.10.0).
"""

import contextlib
import logging
import socket
from typing import Any

from mysql.connector import errorcode
from mysql.connector.connection import MySQLConnection
from mysql.connector.constants import ClientFlag
from mysql.connector.errors import Error as MySQLError
from mysql.connector.errors import InterfaceError, OperationalError, ReadTimeoutError
from mysql.connector.network import MySQLSocket, MySQLTCPSocket, NetworkBrokerPlain

from .config import Config

logger = logging.getLogger(__name__)

# Seconds the separate connection that kills a session may take for each step.
KILL_TIMEOUT = 2
_PACKET_HEADER_LENGTH = 4


class ReadLimitError(Exception):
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
        """Shut the socket down, so that a read blocked in another thread returns at once.

        The socket is not closed here: the thread using it closes it, as closing it under
        that thread could hand its number to another connection.
        """
        if self._socket is not None and self._socket.sock is not None:
            with contextlib.suppress(OSError):
                self._socket.sock.shutdown(socket.SHUT_RDWR)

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


def connect(config: Config, *, timeout: int | None = None) -> Connection:
    """Open a connection; `timeout` bounds connecting and every later read and write."""
    io_timeout = timeout or config.query_timeout + KILL_TIMEOUT
    return Connection(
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


def kill(config: Config, thread_id: int, server_uuid: str) -> bool:
    """Kill a session from a new connection; return whether it is known to be stopped.

    Every account may kill its own sessions. Behind a proxy or load balancer the new connection
    may reach another server, where the same id is someone else's session, so the kill only
    happens on the server with the given UUID.

    Never kill a session MySQL may be blocked writing to: with TLS, MySQL 8.4 and 9.7 can then
    write the session's data into other, newly opened connections. Close the session's socket
    first, so that such a write fails, and give MySQL a moment to notice.
    """
    try:
        killer = connect(config, timeout=KILL_TIMEOUT)
        try:
            _, reached = killer.identity()
            if reached != server_uuid:
                logger.warning(
                    "Did not stop MySQL session %s: a new connection reached another server",
                    thread_id,
                )
                return False
            killer.cmd_query(f"KILL {thread_id}")
        finally:
            with contextlib.suppress(MySQLError, OSError):
                killer.close()
    except MySQLError as exc:
        if exc.errno == errorcode.ER_NO_SUCH_THREAD:  # Already gone.
            return True
        logger.warning("Could not stop MySQL session %s: %s", thread_id, describe(exc))
        return False
    except OSError as exc:
        logger.warning("Could not stop MySQL session %s: %s", thread_id, describe(exc))
        return False
    return True


def describe(exc: Exception) -> str:
    """One line about a connector or socket error."""
    text = exc.msg if isinstance(exc, MySQLError) and exc.msg else str(exc)
    return first_line(text) or type(exc).__name__


def first_line(text: str) -> str:
    """Error messages are kept to one line: MySQL's are, and the model needs no more."""
    lines = text.strip().splitlines()
    return lines[0][:500] if lines else ""
