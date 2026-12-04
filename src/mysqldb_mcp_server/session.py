"""One call's MySQL session, from connecting to stopping its statement.

The rules, in order:

1. Connect, through the gate that stops connecting while MySQL does not accept connections,
   and read the session's identity: CONNECTION_ID() and @@server_uuid.
2. On a read-only server, check the account's privileges again; then set the session limits.
3. Send the statement and read its result with the reader, which says whether MySQL has
   nothing more to send for it ("done"). An error MySQL reports also means done.
4. Close the connection: politely when done or never sent; otherwise at once, as MySQL may
   still be sending, or computing.
5. stop(): if the statement was sent and is not done, wait a moment and kill the session, on
   the same server only. MySQL must never be killed while it may be blocked writing to us
   (see connection.kill), which is why our side is closed first.

run() executes in a worker thread. stop() runs in another thread: after run() returned, when a
result was cut short, or at the deadline while run() is still blocked, in which case it shuts
the socket down so that run() returns and closes the connection (step 4).
"""

import threading
import time

from mcp.server.mcpserver.exceptions import ToolError
from mysql.connector.errors import Error as MySQLError

from .config import Config
from .connection import ConnectGate, Connection, connect, kill
from .privileges import extra_privileges, name_privileges
from .results import Reader, T
from .statements import read_only_violation

# Seconds MySQL is given to notice that the client of a session is gone before it is killed.
STOP_GRACE = 0.5


class AbandonedError(Exception):
    """The caller gave up on the call before the statement was sent."""


class Session:
    def __init__(self, config: Config, gate: ConnectGate, *, read_only: bool) -> None:
        self.read_only = read_only
        self.connected = False
        self._config = config
        self._gate = gate
        self._lock = threading.Lock()
        self._connection: Connection | None = None  # While run() has it open.
        self._identity: tuple[int, str] | None = None
        self._sent = False
        self._done = False
        self._abandoned = False

    @property
    def needs_stop(self) -> bool:
        """Whether the statement was sent and MySQL may still be working on it."""
        with self._lock:
            return self._sent and not self._done

    def run(self, sql: str, reader: Reader[T]) -> T:
        if self.read_only and (reason := read_only_violation(sql)):
            raise ToolError(reason)
        connection = connect(self._config, self._gate)
        try:
            with self._lock:
                if self._abandoned:
                    raise AbandonedError
                self._connection, self.connected = connection, True
            identity = connection.identity()
            with self._lock:
                self._identity = identity
            self._prepare(connection)
            with self._lock:
                if self._abandoned:
                    raise AbandonedError
                self._sent = True
            # Sends the statement as is (a cursor would rewrite DELIMITER commands) and yields
            # each result in turn, as a CALL can return several.
            result, done = reader(connection, connection.cmd_query_iter(sql))
            with self._lock:
                self._done = done
            return result
        except MySQLError as exc:
            if exc.sqlstate:  # Sent by MySQL, which ends whatever the statement was doing.
                with self._lock:
                    self._done = True
            raise
        finally:
            with self._lock:
                self._connection = None
                polite = self._done or not self._sent
            if polite:
                try:
                    connection.close()
                except (MySQLError, OSError):
                    connection.discard()
            else:
                connection.discard()

    def _prepare(self, connection: Connection) -> None:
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

    def abandon(self) -> None:
        """Make run() stop as soon as possible, without waiting: nothing new is started."""
        with self._lock:
            self._abandoned = True
            connection = self._connection
        if connection is not None:
            connection.abort()

    def stop(self) -> bool:
        """Abandon the call and kill its statement if needed; return whether it is stopped."""
        self.abandon()
        with self._lock:
            identity = self._identity if self._sent and not self._done else None
        if identity is None:
            return True
        time.sleep(STOP_GRACE)
        return kill(self._config, self._gate, *identity)
