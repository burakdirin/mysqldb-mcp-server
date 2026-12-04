"""The check mysql_query applies before a statement reaches MySQL.

MySQL's read-only transactions block writes to tables, but statements such as SET GLOBAL,
KILL, FLUSH, LOCK TABLES, HANDLER, DO, SHUTDOWN and SELECT ... INTO OUTFILE or DUMPFILE still
run in one. So only statements that start with a reading keyword are let through, and the
check fails closed: whatever it cannot read with certainty is refused.
"""

import re

READ_KEYWORDS = ("SELECT", "WITH", "TABLE", "VALUES", "SHOW", "DESC", "DESCRIBE", "EXPLAIN")

NOT_A_READ = (
    "mysql_query only runs one statement that starts with SELECT, WITH, TABLE, VALUES, SHOW, "
    "DESCRIBE or EXPLAIN."
)
WRITE = (
    f"{NOT_A_READ} Statements that change data, schema or server state need mysql_execute, "
    "which is available only when the server runs with MYSQL_ALLOW_WRITE=true."
)
# First keywords of statements that change something, for pointing to mysql_execute.
_WRITE_KEYWORDS = frozenset({
    "ALTER", "ANALYZE", "BEGIN", "BINLOG", "CALL", "CHANGE", "CLONE", "COMMIT", "CREATE",
    "DEALLOCATE", "DELETE", "DO", "DROP", "EXECUTE", "FLUSH", "GRANT", "HANDLER", "IMPORT",
    "INSERT", "INSTALL", "KILL", "LOAD", "LOCK", "OPTIMIZE", "PREPARE", "PURGE", "RENAME",
    "REPAIR", "REPLACE", "RESET", "RESTART", "REVOKE", "ROLLBACK", "SAVEPOINT", "SET",
    "SHUTDOWN", "START", "STOP", "TRUNCATE", "UNINSTALL", "UNLOCK", "UPDATE", "XA",
})  # fmt: skip
EXECUTABLE_COMMENT = (
    "mysql_query does not run statements with executable comments (/*! ... */); "
    "write the SQL without them."
)
FILE_OUTPUT = (
    "mysql_query does not write files, so the words OUTFILE and DUMPFILE may not appear "
    "in the statement, even inside a string or comment."
)

# What may precede the first keyword: ASCII whitespace (all MySQL treats as such), # comments
# to the end of the line, -- comments (MySQL requires whitespace after the dashes), block
# comments and opening parentheses. Anything else, such as an unterminated comment, stops the
# scan and leaves no keyword to accept.
_LEADING = re.compile(r"\s+|#[^\n]*|--(?=\s|$)[^\n]*|/\*.*?\*/|\(", re.ASCII | re.DOTALL)
_WORD = re.compile(r"[A-Za-z0-9_$]+")
_FILE_OUTPUT = re.compile(r"\b(?:OUTFILE|DUMPFILE)\b", re.ASCII | re.IGNORECASE)


def read_only_violation(sql: str) -> str | None:
    """Why mysql_query refuses this statement, or None if it may run."""
    # MySQL runs the contents of /*! ... */ as SQL wherever it appears, which would let a
    # statement hide anything behind a harmless first keyword.
    if "/*!" in sql:
        return EXECUTABLE_COMMENT
    # Searched in the raw text: telling strings and comments apart depends on the server's
    # sql_mode (NO_BACKSLASH_ESCAPES, ANSI_QUOTES), and a false refusal is harmless.
    if _FILE_OUTPUT.search(sql):
        return FILE_OUTPUT
    keyword = first_keyword(sql)
    if keyword in _WRITE_KEYWORDS:
        return WRITE
    if keyword not in READ_KEYWORDS:
        return f"{NOT_A_READ} Check the start of the statement." if keyword else NOT_A_READ
    return None


def first_keyword(sql: str) -> str:
    """The statement's first word, upper-cased, after leading comments and parentheses."""
    position = 0
    while match := _LEADING.match(sql, position):
        if match.group().startswith("/*") and "/*" in match.group()[2:]:
            return ""  # A comment that looks nested; MySQL does not nest them, so refuse.
        position = match.end()
    word = _WORD.match(sql, position)
    return word.group().upper() if word else ""
