"""Running statements: one session per call, a bounded number at once, within a deadline."""

from functools import partial

import anyio
from anyio.abc import TaskGroup
from mcp.server.mcpserver.exceptions import ToolError
from mysql.connector.errors import Error as MySQLError

from .config import Config
from .connection import ConnectGate, ConnectRefusedError, describe, first_line
from .results import ExecuteResult, QueryResult, Reader, T, drain, read_rows
from .session import Session

# Longest statement either tool accepts, in characters.
MAX_SQL_LENGTH = 1_000_000
# Calls that run at once, counting those whose statement is still being stopped. Each takes a
# worker thread, and stopping it another, from anyio's default pool of 40.
CONCURRENT_CALLS = 16
# Most seconds stopping a statement adds to a call: a moment for MySQL to notice its client is
# gone, then killing the session from a new connection.
STOP_SECONDS = 5


class Database:
    """Runs the tools' statements. Statements still being stopped are tracked in `tasks`,
    which the server waits for when it shuts down."""

    def __init__(self, config: Config, tasks: TaskGroup) -> None:
        self._config = config
        self._tasks = tasks
        self._slots = anyio.CapacityLimiter(CONCURRENT_CALLS)
        self._gate = ConnectGate()

    async def query(self, sql: str) -> QueryResult:
        """Run one reading statement in a read-only transaction; return at most max_rows rows."""
        reader = partial(read_rows, max_rows=self._config.max_rows)
        return await self._run(sql, reader, read_only=True)

    async def execute(self, sql: str) -> ExecuteResult:
        """Run one statement with autocommit, discarding any rows it returns."""
        return await self._run(sql, drain, read_only=False)

    async def _run(self, sql: str, reader: Reader[T], *, read_only: bool) -> T:
        """Run one statement in a worker thread within the query timeout.

        A call holds one of CONCURRENT_CALLS slots until its statement is over. When a result
        is cut short the statement is stopped in the background, still holding the slot, so
        the result is returned at once. At the deadline it is stopped before the call returns,
        which takes up to STOP_SECONDS more, so the error can say whether that worked.
        """
        if not sql.strip():
            raise ToolError("The sql argument is empty; send one SQL statement.")
        if len(sql) > MAX_SQL_LENGTH:
            raise ToolError(f"The statement is longer than {MAX_SQL_LENGTH:,} characters.")
        cfg = self._config
        session = Session(cfg, self._gate, read_only=read_only)
        start = anyio.current_time()
        holding = False  # Whether this call holds a slot.
        waited = 0.0
        try:
            with anyio.fail_after(cfg.query_timeout):
                await self._slots.acquire_on_behalf_of(session)
                holding = True
                waited = anyio.current_time() - start
                run = partial(session.run, sql, reader)
                return await anyio.to_thread.run_sync(run, abandon_on_cancel=True)
        except TimeoutError:
            if not holding:
                raise _busy_error(cfg.query_timeout) from None
            if not session.connected:
                self._gate.fail()  # The connection did not complete in time.
            holding = False
            stopped = await self._finish(session)
            raise _timeout_error(cfg, session, waited, stopped=stopped) from None
        except anyio.get_cancelled_exc_class():
            session.abandon()
            raise
        except (MySQLError, OSError, ConnectRefusedError) as exc:
            raise _error(cfg, exc, connected=session.connected) from exc
        finally:
            if holding:
                if session.needs_stop:
                    self._tasks.start_soon(self._finish, session)
                else:
                    self._slots.release_on_behalf_of(session)

    async def _finish(self, session: Session) -> bool:
        """Stop the session's statement, bounded and shielded, then free its slot."""
        try:
            with anyio.CancelScope(shield=True), anyio.move_on_after(STOP_SECONDS):
                return await anyio.to_thread.run_sync(session.stop, abandon_on_cancel=True)
            return False
        finally:
            self._slots.release_on_behalf_of(session)


def _busy_error(timeout: int) -> ToolError:
    return ToolError(
        f"The server is busy: {CONCURRENT_CALLS} calls kept running for the whole "
        f"{timeout}-second limit of this one. Retry shortly."
    )


def _timeout_error(config: Config, session: Session, waited: float, *, stopped: bool) -> ToolError:
    after = f" after waiting {waited:.0f} s for other calls to finish" if waited >= 1 else ""
    if not session.connected:
        return ToolError(f"Timed out connecting to MySQL at {config.host}:{config.port}{after}.")
    message = f"The statement ran longer than the {config.query_timeout}-second limit{after}"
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
    if isinstance(exc, ConnectRefusedError):
        return ToolError(str(exc))
    if isinstance(exc, MySQLError) and exc.sqlstate:  # Only errors from the server have one.
        return ToolError(f"MySQL error {exc.errno}: {first_line(exc.msg or str(exc))}")
    # The connector passes some socket and TLS errors through as OSError.
    address = f"{config.host}:{config.port}"
    if not connected:
        return ToolError(f"Cannot connect to MySQL at {address}: {describe(exc)}")
    return ToolError(f"Lost the connection to MySQL at {address}: {describe(exc)}")
