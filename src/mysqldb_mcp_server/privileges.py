"""The check that the account of a read-only server may only read.

mysql_query's own checks cannot stop everything a privileged account can do through a SELECT,
such as built-in and stored functions that change the server, so the account itself must be
limited to reading. SHOW GRANTS without FOR includes the privileges of the session's active
roles, which are exactly what a call of this server runs with.
"""

import re

from mysql.connector.errors import Error as MySQLError

from .config import Config
from .connection import ConnectGate, Connection, connect, describe

READ_ONLY_PRIVILEGES = frozenset({"USAGE", "SELECT", "SHOW VIEW", "SHOW DATABASES", "PROCESS"})
# How many offending privileges an error names.
_SHOWN = 5

# Tokens of a SHOW GRANTS line: quoted identifiers (`a``b`, or "a""b" under ANSI_QUOTES) and
# strings ('a''b') are single tokens, so nothing inside them is read as a keyword or parenthesis.
_TOKEN = re.compile(
    r"""\s+|(?P<token>`(?:[^`]|``)*`|"(?:[^"]|"")*"|'(?:[^'\\]|\\.|'')*'|[A-Za-z0-9_$]+|[(),@.*])""",
    re.DOTALL,
)
_WORD = re.compile(r"[A-Za-z0-9_$]+")
_WITH_OPTION = {"WITH GRANT OPTION": "GRANT OPTION", "WITH ADMIN OPTION": "ADMIN OPTION"}


class AccountError(Exception):
    """The MySQL account may change data or the server, or its privileges are unknown."""


def check_read_only_account(config: Config) -> None:
    """Refuse to start when the account may do more than read."""
    address = f"{config.host}:{config.port}"
    try:
        connection = connect(config, ConnectGate())
    except (MySQLError, OSError) as exc:
        raise AccountError(f"Cannot connect to MySQL at {address}: {describe(exc)}") from exc
    try:
        extra = extra_privileges(connection)
    except (MySQLError, OSError) as exc:
        raise AccountError(
            f"Could not read the privileges of MySQL user {config.user!r} at {address}: "
            f"{describe(exc)}"
        ) from exc
    finally:
        connection.close()
    if extra:
        raise AccountError(
            f"MySQL user {config.user!r} has privileges beyond reading ({name_privileges(extra)}), "
            "so the server will not start read-only. Use an account with only SELECT and "
            "SHOW VIEW, as the README shows, or set MYSQL_ALLOW_WRITE=true to allow changes."
        )


def extra_privileges(connection: Connection) -> list[str]:
    """The privileges the session holds beyond READ_ONLY_PRIVILEGES."""
    grants = [str(row[0]) for row in connection.rows("SHOW GRANTS")]
    return write_privileges(grants)


def name_privileges(privileges: list[str]) -> str:
    """The first few privileges, for an error message."""
    shown = privileges[:_SHOWN]
    rest = len(privileges) - len(shown)
    return ", ".join(shown) + (f" and {rest} more" if rest else "")


def write_privileges(grants: list[str]) -> list[str]:
    """The privileges in SHOW GRANTS output beyond READ_ONLY_PRIVILEGES, sorted.

    Lines that cannot be read are returned as they are, so that they are refused too.
    """
    extra: set[str] = set()
    for line in grants:
        granted = _granted(line)
        if granted is None:
            extra.add(line)
        else:
            extra.update(granted)
    return sorted(extra - READ_ONLY_PRIVILEGES)


def _granted(line: str) -> list[str] | None:
    """The privileges one SHOW GRANTS line gives, or None if it cannot be read.

    Lines are "GRANT <privilege>[ (<columns>)], ... ON <object> TO <account>", optionally
    followed by WITH GRANT OPTION, role grants "GRANT <role>, ... TO <account>", optionally
    followed by WITH ADMIN OPTION, and partial revokes "REVOKE ...", which only take away.
    """
    parts = _tokenize(line) or []
    if parts[:1] == ["REVOKE"]:
        return []
    if parts[:1] != ["GRANT"] or "TO" not in parts:
        return None
    granted: list[str] = []
    if option := _WITH_OPTION.get(" ".join(parts[-3:])):
        granted.append(option)
    body = parts[1 : parts.index("TO")]
    if body[:1] and body[0][0] in "`'\"":  # A role grant; SHOW GRANTS lists the role's privileges.
        return granted
    privileges = _privilege_list(body)
    return None if privileges is None else granted + privileges


def _privilege_list(parts: list[str]) -> list[str] | None:
    """The privilege names before ON, skipping column lists, or None if they cannot be read."""
    if "ON" not in parts:
        return None
    privileges: list[str] = []
    name: list[str] = []
    in_columns = False
    for part in parts[: parts.index("ON")]:
        if in_columns:
            in_columns = part != ")"
        elif part == "(" and name:
            in_columns = True
        elif part == "," and name:
            privileges.append(" ".join(name))
            name = []
        elif _WORD.fullmatch(part):
            name.append(part)
        else:
            return None
    if not name or in_columns:
        return None
    return [*privileges, " ".join(name)]


def _tokenize(line: str) -> list[str] | None:
    tokens: list[str] = []
    position = 0
    while position < len(line):
        match = _TOKEN.match(line, position)
        if match is None:
            return None
        if token := match["token"]:
            tokens.append(token)
        position = match.end()
    return tokens
