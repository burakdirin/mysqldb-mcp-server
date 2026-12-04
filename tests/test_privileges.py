"""Reading SHOW GRANTS output for the startup check of read-only accounts."""

import pytest

from mysqldb_mcp_server.database import READ_ONLY_PRIVILEGES
from mysqldb_mcp_server.privileges import write_privileges


@pytest.mark.parametrize(
    "grants",
    [
        ["GRANT USAGE ON *.* TO `mcp`@`%`", "GRANT SELECT, SHOW VIEW ON `shop`.* TO `mcp`@`%`"],
        ["GRANT SELECT (`id`, `name`) ON `shop`.`users` TO `mcp`@`%`"],
        ["GRANT SELECT, SHOW DATABASES, PROCESS ON *.* TO `mcp`@`%`"],
        # A partial revoke and a role grant, whose privileges SHOW GRANTS lists separately.
        ["GRANT SELECT ON *.* TO `mcp`@`%`", "REVOKE SELECT ON `mysql`.* FROM `mcp`@`%`"],
        ["GRANT USAGE ON *.* TO `mcp`@`%`", "GRANT `reader`@`%`,`other`@`%` TO `mcp`@`%`"],
        ["GRANT SELECT ON `we;ird db`.* TO `mcp`@`%`"],
    ],
)
def test_read_only_grants_pass(grants: list[str]) -> None:
    assert write_privileges(grants, allowed=READ_ONLY_PRIVILEGES) == []


@pytest.mark.parametrize(
    ("grants", "extra"),
    [
        (["GRANT SELECT, EXECUTE ON `shop`.* TO `mcp`@`%`"], ["EXECUTE"]),
        (["GRANT SELECT, INSERT (`a`) ON `shop`.`t` TO `mcp`@`%`"], ["INSERT"]),
        (["GRANT SELECT ON `shop`.* TO `mcp`@`%` WITH GRANT OPTION"], ["GRANT OPTION"]),
        (["GRANT `reader`@`%` TO `mcp`@`%` WITH ADMIN OPTION"], ["ADMIN OPTION"]),
        (
            ["GRANT SYSTEM_VARIABLES_ADMIN,REPLICATION_SLAVE_ADMIN ON *.* TO `mcp`@`%`"],
            ["REPLICATION_SLAVE_ADMIN", "SYSTEM_VARIABLES_ADMIN"],
        ),
        (["GRANT PROXY ON ``@`` TO `root`@`localhost`"], ["PROXY"]),
        (["GRANT EXECUTE ON PROCEDURE `shop`.`p` TO `mcp`@`%`"], ["EXECUTE"]),
        # A column name containing " ON " leaves a fragment that is refused.
        (["GRANT SELECT (`a ON b`) ON `shop`.`t` TO `mcp`@`%`"], ["SELECT (`A"]),
        (["something unexpected"], ["something unexpected"]),
    ],
)
def test_other_grants_are_reported(grants: list[str], extra: list[str]) -> None:
    assert write_privileges(grants, allowed=READ_ONLY_PRIVILEGES) == extra
