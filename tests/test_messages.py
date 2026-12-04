"""What the model is told when a call runs out of time."""

import pytest

from mysqldb_mcp_server.database import TimedOut

ADDRESS = "db.example.com:3306"


def timed_out(**changes: object) -> TimedOut:
    values: dict[str, object] = {
        "timeout": 3,
        "address": ADDRESS,
        "waited": 0.0,
        "connected": True,
        "sent": True,
        "read_only": True,
        "stop_failure": None,
    }
    return TimedOut(**{**values, **changes})  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        (
            {},
            "The statement ran longer than the 3-second limit and was stopped. Narrow it down, "
            "for example with a WHERE clause, a LIMIT or an index.",
        ),
        (
            {"read_only": False},
            "The statement ran longer than the 3-second limit and was stopped. Changes it made "
            "before that may have been kept, for example by earlier statements of a procedure; "
            "check with mysql_query.",
        ),
        (
            {"waited": 2.0},
            "The statement ran longer than the 3-second limit, of which 2 s went to waiting for "
            "other calls to finish, and was stopped. Narrow it down, for example with a WHERE "
            "clause, a LIMIT or an index. The server was busy, so retrying may also help.",
        ),
        (
            {"stop_failure": "MySQL did not respond"},
            "The statement ran longer than the 3-second limit. It could not be stopped (MySQL "
            "did not respond), so it may still be running on the server.",
        ),
        (
            {"sent": False, "waited": 2.0},
            "The call ran out of its 3-second limit after waiting 2 s for other calls to finish "
            "before the statement was sent. Retry shortly.",
        ),
        ({"connected": False, "sent": False}, f"Timed out connecting to MySQL at {ADDRESS}."),
        (
            {"connected": False, "sent": False, "waited": 2.0},
            f"Timed out connecting to MySQL at {ADDRESS} after waiting 2 s for other calls to "
            "finish.",
        ),
    ],
)
def test_timeout_messages(changes: dict[str, object], message: str) -> None:
    assert timed_out(**changes).message() == message
