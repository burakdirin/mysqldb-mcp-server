"""The startup check that a read-only server's account may only read."""

import secrets
from collections.abc import Generator
from dataclasses import replace

import pytest
from support import ADMIN, SCHEMA, admin_connection, admin_rows

from mysqldb_mcp_server.config import Config
from mysqldb_mcp_server.database import AccountError, check_read_only_account

# Grants per account, run by the admin with {user} and {role} filled in. Each account also
# gets its own role, which only some of them use.
ACCOUNTS = {
    "global_read": ["GRANT SELECT, SHOW VIEW, SHOW DATABASES, PROCESS ON *.* TO {user}"],
    "role_read": [
        f"GRANT SELECT ON {SCHEMA}.* TO {{role}}",
        "GRANT {role} TO {user}",
        "SET DEFAULT ROLE {role} TO {user}",
    ],
    # A role that is granted but not active cannot be used: mysql_query refuses SET ROLE.
    "inactive_role": [
        f"GRANT SELECT ON {SCHEMA}.* TO {{user}}",
        f"GRANT INSERT ON {SCHEMA}.* TO {{role}}",
        "GRANT {role} TO {user}",
    ],
    "execute": [f"GRANT SELECT, EXECUTE ON {SCHEMA}.* TO {{user}}"],
    "role_execute": [
        f"GRANT SELECT, EXECUTE ON {SCHEMA}.* TO {{role}}",
        "GRANT {role} TO {user}",
        "SET DEFAULT ROLE {role} TO {user}",
    ],
    "grant_option": [f"GRANT SELECT ON {SCHEMA}.* TO {{user}} WITH GRANT OPTION"],
    "dynamic": ["GRANT SELECT ON *.* TO {user}", "GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO {user}"],
}


@pytest.fixture(scope="module")
def accounts(users: dict[str, Config]) -> Generator[dict[str, Config], None, None]:
    """One account per entry of ACCOUNTS, which exist once the users fixture made the schema."""
    suffix = secrets.token_hex(4)
    connection = admin_connection()
    cursor = connection.cursor()
    created: dict[str, Config] = {}
    try:
        for index, (name, grants) in enumerate(ACCOUNTS.items()):
            # User and role names may have at most 32 characters.
            username = f"mcp_test_u{index}_{suffix}"
            user, role = f"'{username}'@'%'", f"'mcp_test_r{index}_{suffix}'"
            password = secrets.token_hex(16)
            cursor.execute(f"CREATE USER {user} IDENTIFIED BY '{password}'")
            cursor.execute(f"CREATE ROLE {role}")
            created[name] = replace(ADMIN, user=username, password=password)
            for grant in grants:
                cursor.execute(grant.format(user=user, role=role))
        yield {**users, **created}
    finally:
        for index in range(len(ACCOUNTS)):
            cursor.execute(f"DROP USER IF EXISTS 'mcp_test_u{index}_{suffix}'@'%'")
            cursor.execute(f"DROP ROLE IF EXISTS 'mcp_test_r{index}_{suffix}'")
        connection.close()


@pytest.mark.parametrize("name", ["reader", "global_read", "role_read", "inactive_role"])
def test_accounts_that_may_only_read_are_accepted(accounts: dict[str, Config], name: str) -> None:
    check_read_only_account(accounts[name])


@pytest.mark.parametrize(
    ("name", "privilege"),
    [
        # Long lists are cut short after five names.
        ("admin", "(ALLOW_NONEXISTENT_DEFINER, ALTER, ALTER ROUTINE, "),
        ("admin", " more), so the server will not start read-only"),
        ("execute", "EXECUTE"),
        ("role_execute", "EXECUTE"),
        ("grant_option", "GRANT OPTION"),
        ("dynamic", "SYSTEM_VARIABLES_ADMIN"),
    ],
)
def test_accounts_that_may_change_anything_are_refused(
    accounts: dict[str, Config], name: str, privilege: str
) -> None:
    with pytest.raises(AccountError, match="has privileges beyond reading") as raised:
        check_read_only_account(accounts[name])

    assert privilege in str(raised.value)


def test_partial_revokes_are_accepted(users: dict[str, Config]) -> None:
    if admin_rows("SELECT @@partial_revokes")[0][0] != 1:
        pytest.skip("needs partial_revokes = ON on the server")
    user, password = f"mcp_test_p_{secrets.token_hex(4)}", secrets.token_hex(16)
    try:
        admin_rows(f"CREATE USER '{user}'@'%' IDENTIFIED BY '{password}'")
        admin_rows(f"GRANT SELECT ON *.* TO '{user}'@'%'")
        admin_rows(f"REVOKE SELECT ON mysql.* FROM '{user}'@'%'")
        check_read_only_account(replace(ADMIN, user=user, password=password))
    finally:
        admin_rows(f"DROP USER IF EXISTS '{user}'@'%'")


def test_unknown_privileges_are_refused() -> None:
    with pytest.raises(AccountError, match="Could not check the privileges"):
        check_read_only_account(replace(ADMIN, port=1))
