"""Reading the privileges an account holds from the output of SHOW GRANTS."""

import re

# "GRANT <privileges> ON <object> TO <grantee>[ WITH GRANT OPTION]". The privileges end at
# the first " ON "; a column name containing " ON " leaves a fragment that is not a known
# privilege, which is refused like any other.
_GRANT = re.compile(r"GRANT (?P<privileges>.+?) ON .+ TO .+")
# Column lists, as in "SELECT (`a`, `b`)".
_COLUMNS = re.compile(r"\s*\([^)]*\)")


def write_privileges(grants: list[str], *, allowed: set[str]) -> list[str]:
    """The privileges in SHOW GRANTS output that are not in `allowed`, sorted.

    Lines that cannot be read are returned as they are, so that they are refused too.
    """
    extra: set[str] = set()
    for line in grants:
        if line.startswith("REVOKE "):
            continue  # Partial revokes only take privileges away.
        if line.endswith((" WITH GRANT OPTION", " WITH ADMIN OPTION")):
            extra.add(line.rsplit(" WITH ", 1)[1])
        if match := _GRANT.fullmatch(line):
            names = _COLUMNS.sub("", match["privileges"]).split(",")
            extra.update(name.strip().upper() for name in names)
        elif not line.startswith("GRANT `"):
            # Not a privilege grant and not a role grant ("GRANT `role`@`host` TO ...").
            extra.add(line)
    return sorted(extra - allowed)
