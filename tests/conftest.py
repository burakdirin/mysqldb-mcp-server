import secrets
from collections.abc import Generator
from dataclasses import replace

import pytest
from support import ADMIN, BIG_ROWS, SCHEMA, admin_connection

from mysqldb_mcp_server.config import Config


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


SETUP = [
    f"CREATE DATABASE {SCHEMA}",
    f"CREATE TABLE {SCHEMA}.items (id INT PRIMARY KEY, name VARCHAR(20))",
    f"INSERT INTO {SCHEMA}.items VALUES (1, 'apple'), (2, 'pear'), (3, 'plum')",
    f"""CREATE FUNCTION {SCHEMA}.add_item() RETURNS INT DETERMINISTIC MODIFIES SQL DATA
        BEGIN INSERT INTO {SCHEMA}.items VALUES (99, 'injected'); RETURN 1; END""",
    f"CREATE TABLE {SCHEMA}.big (id INT PRIMARY KEY, payload VARCHAR(1000))",
    "SET SESSION cte_max_recursion_depth = 1000000",
    f"""INSERT INTO {SCHEMA}.big WITH RECURSIVE seq (n) AS
        (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < {BIG_ROWS})
        SELECT n, REPEAT('x', 1000) FROM seq""",
    # Zero dates need a lenient sql_mode to be stored.
    "SET SESSION sql_mode = ''",
    f"""CREATE TABLE {SCHEMA}.typed (
        dec_col DECIMAL(30, 10), big_unsigned BIGINT UNSIGNED, small INT, year_col YEAR,
        float_col FLOAT, double_col DOUBLE, date_col DATE, zero_date DATE,
        datetime_col DATETIME(3), timestamp_col TIMESTAMP(6) NULL, time_col TIME,
        long_time TIME(1), json_col JSON, bit_col BIT(64), small_bit BIT(3),
        set_col SET('a', 'b', 'c'), enum_col ENUM('x', 'y'), text_col TEXT,
        binary_col BINARY(4), blob_col BLOB, geometry_col GEOMETRY, null_col INT)""",
    f"""INSERT INTO {SCHEMA}.typed VALUES (
        '12345678901234567890.0123456789', 18446744073709551615, -42, 2024,
        1.5, 0.1, '2024-02-29', '0000-00-00',
        '2024-02-29 13:14:15.123', '2024-02-29 13:14:15.123456', '-01:30:00',
        '838:59:59.5', '{{"big": 12345678901234567890, "f": 0.5, "list": [1, null]}}',
        b'1111111111111111111111111111111111111111111111111111111111111111', b'101',
        'a,c', 'y', 'ğ', 'ab', x'00ff', ST_GeomFromText('POINT(1 2)'), NULL)""",
]


@pytest.fixture(scope="session")
def users() -> Generator[dict[str, Config], None, None]:
    """The schema under test, and Configs for a least-privilege and a privileged account."""
    reader = f"mcp_test_reader_{secrets.token_hex(4)}"
    password = secrets.token_hex(16)
    connection = admin_connection()
    cursor = connection.cursor()
    try:
        for statement in SETUP:
            cursor.execute(statement)
        connection.commit()
        cursor.execute(f"CREATE USER '{reader}'@'%' IDENTIFIED BY '{password}'")
        # The grants the README recommends.
        cursor.execute(f"GRANT SELECT, SHOW VIEW ON {SCHEMA}.* TO '{reader}'@'%'")
        yield {
            "reader": replace(
                ADMIN, user=reader, password=password, database=SCHEMA, allow_write=False
            ),
            "admin": replace(ADMIN, database=SCHEMA),
        }
    finally:
        cursor.execute(f"DROP USER IF EXISTS '{reader}'@'%'")
        cursor.execute(f"DROP DATABASE IF EXISTS {SCHEMA}")
        connection.close()
