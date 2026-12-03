import pytest

from mysqldb_mcp_server.config import Config, ConfigError

REQUIRED = {"MYSQL_HOST": "db.example.com", "MYSQL_USER": "reader"}


def test_defaults() -> None:
    config = Config.from_env(REQUIRED)

    assert (config.host, config.user, config.port) == ("db.example.com", "reader", 3306)
    assert (config.password, config.database) == ("", None)
    assert (config.ssl_mode, config.ssl_ca) == ("PREFERRED", None)
    assert config.allow_write is False
    assert (config.query_timeout, config.max_rows) == (30, 1000)


def test_values_are_read_from_the_environment() -> None:
    config = Config.from_env(
        {
            **REQUIRED,
            "MYSQL_PORT": "3307",
            "MYSQL_PASSWORD": "pw",
            "MYSQL_DATABASE": "shop",
            "MYSQL_SSL_MODE": "verify_identity",
            "MYSQL_SSL_CA": "/etc/ssl/ca.pem",
            "MYSQL_ALLOW_WRITE": "TRUE",
            "MYSQL_QUERY_TIMEOUT": "5",
            "MYSQL_MAX_ROWS": "50",
        }
    )

    assert (config.port, config.password, config.database) == (3307, "pw", "shop")
    assert (config.ssl_mode, config.ssl_ca) == ("VERIFY_IDENTITY", "/etc/ssl/ca.pem")
    assert config.allow_write is True
    assert (config.query_timeout, config.max_rows) == (5, 50)


def test_a_ca_without_a_mode_means_verify_ca() -> None:
    config = Config.from_env({**REQUIRED, "MYSQL_SSL_CA": "/etc/ssl/ca.pem"})

    assert config.ssl_mode == "VERIFY_CA"


@pytest.mark.parametrize(
    ("env", "fragment"),
    [
        ({"MYSQL_USER": "u"}, "MYSQL_HOST is required"),
        ({"MYSQL_HOST": "h"}, "MYSQL_USER is required"),
        ({**REQUIRED, "MYSQL_PORT": "abc"}, "MYSQL_PORT must be a whole number"),
        ({**REQUIRED, "MYSQL_PORT": "70000"}, "MYSQL_PORT must be a whole number"),
        ({**REQUIRED, "MYSQL_ALLOW_WRITE": "maybe"}, "MYSQL_ALLOW_WRITE must be true or false"),
        ({**REQUIRED, "MYSQL_ALLOW_WRITE": "enabled"}, "MYSQL_ALLOW_WRITE must be true or false"),
        ({**REQUIRED, "MYSQL_SSL_MODE": "VERIFY"}, "MYSQL_SSL_MODE must be one of"),
        ({**REQUIRED, "MYSQL_QUERY_TIMEOUT": "0"}, "MYSQL_QUERY_TIMEOUT must be"),
        ({**REQUIRED, "MYSQL_MAX_ROWS": "-1"}, "MYSQL_MAX_ROWS must be"),
    ],
)
def test_invalid_configuration_fails_with_a_clear_message(
    env: dict[str, str], fragment: str
) -> None:
    with pytest.raises(ConfigError, match=fragment):
        Config.from_env(env)


def test_password_is_not_in_repr() -> None:
    assert "hunter2" not in repr(Config(host="h", user="u", password="hunter2"))
