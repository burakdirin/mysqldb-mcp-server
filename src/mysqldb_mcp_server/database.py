"""Running statements: one session per call, a bounded number at once, within a deadline."""

from dataclasses import dataclass, field
from functools import partial
from typing import Any, Generic, cast

import anyio
from anyio.abc import TaskGroup
from mcp.server.mcpserver.exceptions import ToolError
from mysql.connector import errorcode
from mysql.connector.errors import Error as MySQLError

from .config import Config
from .connection import ConnectGate, ConnectRefusedError, describe, first_line
from .results import ExecuteResult, QueryResult, Reader, T, drain, read_rows
from .session import STOP_SECONDS, Session

# Most seconds shutting down waits for sessions to end.
SHUTDOWN_SECONDS = STOP_SECONDS + 2
# A call that gets a slot with less than this share of its time left gives up as busy.
_MIN_TIME_LEFT = 0.25
# Longest statement either tool accepts, in characters.
MAX_SQL_LENGTH = 1_000_000
# Calls that run at once, from the start of their session until it is over, including any
# stopping of their statement. Each takes one worker thread from anyio's pool of 40.
CONCURRENT_CALLS = 16


@dataclass
class _Outcome(Generic[T]):
    """What a call's session did, filled in by its runner task."""

    returned: anyio.Event = field(default_factory=anyio.Event)
    finished: anyio.Event = field(default_factory=anyio.Event)
    result: T | None = None
    error: Exception | None = None
    stop_failure: str | None = None


class Database:
    """Runs the tools' statements.

    Each call's session runs in a runner task in `tasks`, which holds the call's slot until
    the session is over: run() has returned and any statement still running was stopped. So a
    call given up on, or returned early, still counts toward CONCURRENT_CALLS. shut_down()
    ends the sessions, waiting at most SHUTDOWN_SECONDS.
    """

    def __init__(self, config: Config, tasks: TaskGroup) -> None:
        self._config = config
        self._tasks = tasks
        self._slots = anyio.CapacityLimiter(CONCURRENT_CALLS)
        self._gate = ConnectGate()
        self._sessions: set[Session] = set()  # Sessions not over yet.
        self._calls = 0  # Calls not answered yet.
        self._started = 0  # Calls ever started.
        self._idle = anyio.Event()
        self._idle.set()
        self._closing = False

    async def shut_down(self) -> None:
        """Refuse new calls, cut the current ones short and wait for their sessions to end.

        Statements are stopped as at a deadline, which takes at most STOP_SECONDS. A connection
        whose handshake MySQL does not finish is not waited for beyond SHUTDOWN_SECONDS.
        """
        self._closing = True
        for session in self._sessions:
            session.abandon()
        with anyio.move_on_after(SHUTDOWN_SECONDS):
            await self._idle.wait()

    async def wait_quiet(self, seconds: float) -> None:
        """Wait until no call has run for `seconds`, as when the last requests are answered."""
        while True:
            await self._idle.wait()
            started = self._started
            await anyio.sleep(seconds)
            if self._idle.is_set() and started == self._started:
                return

    async def query(self, sql: str) -> QueryResult:
        """Run one reading statement in a read-only transaction; return at most max_rows rows."""
        reader = partial(read_rows, max_rows=self._config.max_rows)
        return await self._run(sql, reader, read_only=True)

    async def execute(self, sql: str) -> ExecuteResult:
        """Run one statement with autocommit, discarding any rows it returns."""
        return await self._run(sql, drain, read_only=False)

    async def _run(self, sql: str, reader: Reader[T], *, read_only: bool) -> T:
        """Run one statement within the query timeout; at the deadline, stop it first."""
        if not sql.strip():
            raise ToolError("The sql argument is empty; send one SQL statement.")
        if len(sql) > MAX_SQL_LENGTH:
            raise ToolError(f"The statement is longer than {MAX_SQL_LENGTH:,} characters.")
        if self._closing:
            raise ToolError("The server is shutting down.")
        if self._idle.is_set():
            self._idle = anyio.Event()
        self._calls += 1
        self._started += 1
        try:
            return await self._call(sql, reader, read_only=read_only)
        finally:
            self._calls -= 1
            self._check_idle()

    async def _call(self, sql: str, reader: Reader[T], *, read_only: bool) -> T:
        cfg = self._config
        session = Session(cfg, self._gate, read_only=read_only)
        outcome: _Outcome[T] = _Outcome()
        start = anyio.current_time()
        waited: float | None = None
        try:
            with anyio.fail_after(cfg.query_timeout):
                await self._slots.acquire_on_behalf_of(session)
                waited = anyio.current_time() - start
                if self._closing or cfg.query_timeout - waited < _MIN_TIME_LEFT * cfg.query_timeout:
                    # Too little time left to be worth starting.
                    self._slots.release_on_behalf_of(session)
                    waited = None
                    raise TimeoutError
                self._sessions.add(session)
                self._tasks.start_soon(
                    self._runner, session, partial(session.run, sql, reader), outcome
                )
                await outcome.returned.wait()
        except TimeoutError:
            if waited is None:
                if self._closing:
                    raise ToolError("The server is shutting down.") from None
                raise _busy_error(cfg.query_timeout) from None
            session.abandon()
            raise ToolError((await self._timed_out(session, outcome, waited)).message()) from None
        except anyio.get_cancelled_exc_class():
            session.abandon()
            raise
        if outcome.error is not None:
            if self._closing:  # Cut short by shut_down(), whatever the error says.
                raise ToolError("The server is shutting down.") from outcome.error
            raise _error(cfg, outcome.error, connected=session.connected) from outcome.error
        return cast("T", outcome.result)

    async def _timed_out(
        self, session: Session, outcome: "_Outcome[Any]", waited: float
    ) -> "TimedOut":
        """Wait for a sent statement to be stopped, then describe the timeout."""
        stop_failure: str | None = None
        if session.sent:
            with anyio.move_on_after(STOP_SECONDS + 1) as scope:
                await outcome.finished.wait()
            stop_failure = "stopping it took too long" if scope.cancelled_caught else None
            stop_failure = stop_failure or outcome.stop_failure
        cfg = self._config
        return TimedOut(
            timeout=cfg.query_timeout,
            address=f"{cfg.host}:{cfg.port}",
            waited=waited,
            connected=session.connected,
            sent=session.sent,
            read_only=session.read_only,
            stop_failure=stop_failure,
        )

    async def _runner(self, session: Session, run: Any, outcome: _Outcome[Any]) -> None:
        """Run the session to its end and free its slot.

        Only shutting down cancels a runner, after shut_down() waited for it, leaving its
        threads behind; the process exits right after.
        """
        try:
            try:
                outcome.result = await anyio.to_thread.run_sync(run, abandon_on_cancel=True)
            except Exception as exc:  # noqa: BLE001 - handed to the caller
                outcome.error = exc
            outcome.returned.set()
            stop = session.stop
            outcome.stop_failure = await anyio.to_thread.run_sync(stop, abandon_on_cancel=True)
        finally:
            outcome.returned.set()
            outcome.finished.set()
            self._slots.release_on_behalf_of(session)
            self._sessions.discard(session)
            self._check_idle()

    def _check_idle(self) -> None:
        if not self._calls and not self._sessions:
            self._idle.set()


@dataclass(frozen=True)
class TimedOut:
    """A call that ran out of time, and what to tell the model about it."""

    timeout: int
    address: str
    waited: float  # Seconds spent waiting for a free slot.
    connected: bool
    sent: bool
    read_only: bool
    stop_failure: str | None  # Why the statement could not be stopped, if it could not.

    def message(self) -> str:
        busy = self.waited >= 1
        waiting = f" after waiting {self.waited:.0f} s for other calls to finish" if busy else ""
        if not self.connected:
            return f"Timed out connecting to MySQL at {self.address}{waiting}."
        if not self.sent:
            return (
                f"The call ran out of its {self.timeout}-second limit{waiting} before the "
                "statement was sent. Retry shortly."
            )
        message = f"The statement ran longer than the {self.timeout}-second limit"
        if busy:
            message += f", of which {self.waited:.0f} s went to waiting for other calls to finish"
        if self.stop_failure is not None:
            return (
                f"{message}. It could not be stopped ({self.stop_failure}), so it may still be "
                "running on the server."
            )
        advice = (
            "Narrow it down, for example with a WHERE clause, a LIMIT or an index."
            if self.read_only
            else "Changes it made before that may have been kept, for example by earlier "
            "statements of a procedure; check with mysql_query."
        )
        retry = " The server was busy, so retrying may also help." if busy else ""
        joined = ", and" if busy else " and"
        return f"{message}{joined} was stopped. {advice}{retry}"


def _busy_error(timeout: int) -> ToolError:
    return ToolError(
        f"The server is busy: {CONCURRENT_CALLS} calls kept running for the whole "
        f"{timeout}-second limit of this one. Retry shortly."
    )


def _error(config: Config, exc: Exception, *, connected: bool) -> ToolError:
    if isinstance(exc, ToolError):
        return exc
    if isinstance(exc, ConnectRefusedError):
        return ToolError(str(exc))
    if isinstance(exc, MySQLError) and exc.sqlstate:  # Only errors from the server have one.
        message = f"MySQL error {exc.errno}: {first_line(exc.msg or str(exc))}"
        if exc.errno == errorcode.ER_ACCESS_DENIED_ERROR and config.ssl_mode == "DISABLED":
            message += (
                ". With MYSQL_SSL_MODE=DISABLED, an account using caching_sha2_password, "
                "MySQL's default, can only log in after a TLS login cached its password."
            )
        return ToolError(message)
    # The connector passes some socket and TLS errors through as OSError.
    address = f"{config.host}:{config.port}"
    if not connected:
        return ToolError(f"Cannot connect to MySQL at {address}: {describe(exc)}")
    return ToolError(f"Lost the connection to MySQL at {address}: {describe(exc)}")
