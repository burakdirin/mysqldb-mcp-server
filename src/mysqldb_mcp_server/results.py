"""Reading what a statement returns, within bounds on size and memory."""

from collections.abc import Callable, Iterator
from typing import Any, TypeVar, cast

from mcp.server.mcpserver.exceptions import ToolError
from mysql.connector.types import DescriptionType, ResultType
from pydantic import BaseModel, Field

from .connection import Connection, ReadLimitError, first_line
from .values import json_size, to_json, type_name

T = TypeVar("T")

# Upper bound on the UTF-8 size of the rows mysql_query returns. A response carries them twice,
# as structured content and as text, and clients such as Claude Code cap tool output at about
# 25,000 tokens.
MAX_RESULT_BYTES = 24_000
# Most bytes mysql_query reads from MySQL per call: for column definitions, which a result may
# have many of, and for rows, of which it returns at most MAX_RESULT_BYTES. The connector holds
# what it reads several times over while parsing.
METADATA_READ_LIMIT = 256 * 1024
ROWS_READ_LIMIT = 4 * MAX_RESULT_BYTES
# Most bytes mysql_execute reads per row it discards.
EXECUTE_ROW_LIMIT = 1024 * 1024
# Most MySQL warnings a result carries.
MAX_WARNINGS = 10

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


# Reads the results of a statement. Returns what it read and whether MySQL has nothing more to
# send for it ("done").
Reader = Callable[[Connection, Iterator[ResultType]], tuple[T, bool]]


def read_rows(
    connection: Connection, results: Iterator[ResultType], *, max_rows: int
) -> tuple[QueryResult, bool]:
    """Read rows until the end, max_rows or MAX_RESULT_BYTES, whichever comes first."""
    connection.broker.budget = METADATA_READ_LIMIT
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
    connection.broker.budget = ROWS_READ_LIMIT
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


def drain(connection: Connection, results: Iterator[ResultType]) -> tuple[ExecuteResult, bool]:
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
            "which mysql_execute does not read, so the statement was stopped. Changes it made "
            "before that may have been kept; check with mysql_query, and read rows with "
            "mysql_query."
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
    connection.broker.budget = None  # At most MAX_WARNINGS short rows.
    rows = connection.rows(f"SHOW WARNINGS LIMIT {MAX_WARNINGS}")
    return [f"{level} {code}: {first_line(str(message))}" for level, code, message in rows]


def _count(packet: Any, key: str) -> int:
    """A count from an OK or EOF packet, which the connector gives as a dict."""
    value = packet.get(key) if isinstance(packet, dict) else None
    return value if isinstance(value, int) else 0
