"""Reading SHOW GRANTS output for the startup check of read-only accounts."""

import pytest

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
        # Under ANSI_QUOTES, SHOW GRANTS quotes names with double quotes.
        ['GRANT SELECT, SHOW VIEW ON "shop".* TO "mcp"@"%"'],
        ['GRANT SELECT ("a) ON z", "b""c") ON "d"."t" TO "mcp"@"%"'],
        ['GRANT "reader"@"%" TO "mcp"@"%"'],
        ["GRANT SELECT (`a) ON z`, `b``c`) ON `d`.`t` TO `mcp`@`%`"],
    ],
)
def test_read_only_grants_pass(grants: list[str]) -> None:
    assert write_privileges(grants) == []


@pytest.mark.parametrize(
    ("grants", "extra"),
    [
        (["GRANT SELECT, EXECUTE ON `shop`.* TO `mcp`@`%`"], ["EXECUTE"]),
        (["GRANT SELECT, INSERT (`a`) ON `shop`.`t` TO `mcp`@`%`"], ["INSERT"]),
        (["GRANT `reader`@`%` TO `mcp`@`%` WITH ADMIN OPTION"], ["ADMIN OPTION"]),
        (
            ["GRANT SYSTEM_VARIABLES_ADMIN,REPLICATION_SLAVE_ADMIN ON *.* TO `mcp`@`%`"],
            ["REPLICATION_SLAVE_ADMIN", "SYSTEM_VARIABLES_ADMIN"],
        ),
        (["GRANT PROXY ON ``@`` TO `root`@`localhost`"], ["PROXY"]),
        (["GRANT EXECUTE ON PROCEDURE `shop`.`p` TO `mcp`@`%`"], ["EXECUTE"]),
        # Quoted names may contain anything; they must not hide the privileges after them.
        (
            ["GRANT SELECT (`a) ON z`), INSERT (`c`), DELETE ON `rv`.`t` TO `mcp`@`%`"],
            ["DELETE", "INSERT"],
        ),
        (["GRANT SELECT (`a``) ON z`), DROP ON `rv`.`t` TO `mcp`@`%`"], ["DROP"]),
        (["GRANT SELECT, ALTER ON `a TO b`.* TO `mcp`@`%`"], ["ALTER"]),
        (['GRANT SELECT ("a) ON z"), DELETE ON "d"."t" TO "mcp"@"%"'], ["DELETE"]),
        (["GRANT SELECT (`x`), UPDATE (`y, ON`) ON `d`.`t` TO 'mcp'@'%'"], ["UPDATE"]),
        (["GRANT SELECT ON `d`.* TO `mcp`@`%` WITH GRANT OPTION"], ["GRANT OPTION"]),
        (
            ["GRANT SELECT (`unterminated) ON `d`.`t` TO `mcp`@`%`"],
            ["GRANT SELECT (`unterminated) ON `d`.`t` TO `mcp`@`%`"],
        ),
        (["something unexpected"], ["something unexpected"]),
    ],
)
def test_other_grants_are_reported(grants: list[str], extra: list[str]) -> None:
    assert write_privileges(grants) == extra
