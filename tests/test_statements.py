"""The statement check mysql_query applies before anything reaches MySQL.

These statements are never sent to a server: refusing them must not depend on one.
"""

import pytest

from mysqldb_mcp_server.statements import (
    EXECUTABLE_COMMENT,
    FILE_OUTPUT,
    NOT_A_READ,
    WRITE,
    read_only_violation,
)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "select 1",
        "  -- note\n/* note */ ((SELECT 1))",
        "# note\nSELECT 1",
        "--\tnote\nSELECT 1",
        "/*+ SET_VAR(sort_buffer_size = 16M) */ SELECT 1",
        "SELECT /*+ MAX_EXECUTION_TIME(1000) */ 1",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "TABLE mysql.user",
        "VALUES ROW(1, 2)",
        "SHOW DATABASES",
        "DESC mysql.user",
        "DESCRIBE mysql.user",
        "EXPLAIN ANALYZE SELECT 1",
        "SELECT 'a;b', `odd;name` FROM t",
        "SELECT * FROM files WHERE name = 'file'",
    ],
)
def test_reading_statements_are_accepted(sql: str) -> None:
    assert read_only_violation(sql) is None


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET a = 1",
        "DROP TABLE t",
        "CALL p()",
        "SET SESSION transaction_read_only = OFF",
        "SET GLOBAL max_connections = 1",
        "SHUTDOWN",
        "KILL 1",
        "FLUSH TABLES",
        "LOCK TABLES t READ",
        "HANDLER t OPEN",
        "DO GET_LOCK('x', 0)",
        "COMMIT",
        "START TRANSACTION",
        "LOAD DATA INFILE '/etc/passwd' INTO TABLE t",
        # Comments that hide the real first keyword.
        "/* SELECT */ DROP TABLE t",
        "-- SELECT\nDROP TABLE t",
        "# SELECT\nDROP TABLE t",
        # MySQL ends a # comment only at a line feed, so this is DROP TABLE.
        "# note\rSELECT 1\nDROP TABLE t",
        # Not a comment: MySQL needs whitespace after the two dashes.
        "--SELECT\nDROP TABLE t",
        # MySQL does not nest comments, so this is DROP TABLE.
        "/* /* */ DROP TABLE t /* SELECT */",
        "/* unterminated SELECT 1",
        "",
        "   ",
        "SELECTX 1",
        "SELECT_ROW 1",
        # MySQL does not treat a no-break space as whitespace.
        "\u00a0SELECT 1",
    ],
)
def test_other_statements_are_refused(sql: str) -> None:
    reason = read_only_violation(sql)

    assert reason is not None
    assert reason.startswith(NOT_A_READ)


@pytest.mark.parametrize("sql", ["DELETE FROM t", "set global x = 1", "/* x */ CALL p()"])
def test_writes_are_pointed_to_mysql_execute(sql: str) -> None:
    assert read_only_violation(sql) == WRITE


@pytest.mark.parametrize("sql", ["SELEC 1", "SHOWW TABLES", "HELP 'x'"])
def test_unknown_statements_are_not_pointed_to_writes(sql: str) -> None:
    assert read_only_violation(sql) == f"{NOT_A_READ} Check the start of the statement."


@pytest.mark.parametrize(
    "sql",
    [
        "/*!50000 DROP TABLE t */",
        "SELECT 1 /*!, (SELECT 1) */",
        "SELECT '/*!' AS harmless_but_refused",
        "SELECT 1 /*!80000 INTO OUTFILE '/tmp/x' */",
    ],
)
def test_executable_comments_are_refused(sql: str) -> None:
    assert read_only_violation(sql) == EXECUTABLE_COMMENT


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM t INTO OUTFILE '/tmp/x'",
        "SELECT * FROM t INTO DUMPFILE '/tmp/x'",
        "select * from t into/**/outfile '/tmp/x'",
        "TABLE t INTO OUTFILE '/tmp/x'",
        "WITH x AS (SELECT 1) SELECT * FROM x INTO\nOUTFILE '/tmp/x'",
        # A quote MySQL reads differently under NO_BACKSLASH_ESCAPES cannot hide the word.
        "SELECT 'a\\' INTO OUTFILE '/tmp/x' -- '",
        "SELECT 'outfile' AS harmless_but_refused",
    ],
)
def test_file_output_is_refused(sql: str) -> None:
    assert read_only_violation(sql) == FILE_OUTPUT
