<!-- mcp-name: io.github.burakdirin/mysqldb-mcp-server -->

# MySQL MCP Server

An [MCP](https://modelcontextprotocol.io) server that lets AI assistants explore and query a
[MySQL](https://www.mysql.com) database. It is **read-only by default**: writing needs an
explicit opt-in.

It uses the official [MySQL Connector/Python](https://dev.mysql.com/doc/connector-python/en/)
and runs over stdio. It is tested with MySQL 8.4 and 9.7.

## Tools

| Tool | Available | What it does |
| --- | --- | --- |
| `mysql_query` | always | Runs one reading statement (`SELECT`, `WITH`, `TABLE`, `VALUES`, `SHOW`, `DESC`, `DESCRIBE`, `EXPLAIN`) in a read-only transaction. Returns `columns`, `rows`, `row_count` and a `truncated` flag. |
| `mysql_execute` | only with `MYSQL_ALLOW_WRITE=true` | Runs one statement that changes data or schema, with autocommit. Returns `rows_affected` and `last_insert_id`; rows it returns are discarded. |

Both tools take a single `sql` argument holding exactly one statement; the server disables
multi-statements, so `SELECT 1; DROP TABLE t` is a syntax error. Every call opens its own
connection, so `USE`, `SET`, user variables, temporary tables, locks and transactions do not
carry over to the next call. Use `schema.table` names; `MYSQL_DATABASE` only sets the default.

Every call is stopped after `MYSQL_QUERY_TIMEOUT` seconds: the server kills the statement on
MySQL with `KILL QUERY` from a second connection, so nothing keeps running. `mysql_query`
streams rows and stops at `MYSQL_MAX_ROWS` rows or 256 KB of UTF-8, whichever comes first;
`truncated` is then `true`. Each response carries the rows twice, as structured content and as
the same JSON in text.

Values are JSON. `DECIMAL` and integers beyond 2^53 are strings, `DATETIME` and `TIMESTAMP` are
ISO 8601 (`2024-02-29T13:14:15.123`), `DATE` and `TIME` are as MySQL writes them (including zero
dates and `-01:30:00`), `JSON` columns are JSON, `BIT` is an integer, `ENUM` and `SET` are their
text (`a,b`), and binary strings (`BINARY`, `VARBINARY`, `BLOB`, `GEOMETRY`, `VECTOR`) are
`0x`-prefixed hex.

## Installation

You need [uv](https://docs.astral.sh/uv/). The server is started by your MCP client; there is
nothing to run by hand.

### Claude Code

```bash
claude mcp add mysql \
  --env MYSQL_HOST=localhost \
  --env MYSQL_USER=mcp \
  --env MYSQL_PASSWORD=your-password \
  --env MYSQL_DATABASE=shop \
  -- uvx mysqldb-mcp-server
```

### Claude Desktop and other clients

Add this to the client's MCP configuration (for Claude Desktop, `claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "mysql": {
      "command": "uvx",
      "args": ["mysqldb-mcp-server"],
      "env": {
        "MYSQL_HOST": "localhost",
        "MYSQL_USER": "mcp",
        "MYSQL_PASSWORD": "your-password",
        "MYSQL_DATABASE": "shop"
      }
    }
  }
}
```

### Docker

```bash
docker build -t mysqldb-mcp-server .
docker run -i --rm -e MYSQL_HOST=host.docker.internal -e MYSQL_USER=mcp \
  -e MYSQL_PASSWORD=your-password mysqldb-mcp-server
```

Use `docker run -i ...` as the `command` of the configuration above. `host.docker.internal`
reaches a MySQL on your machine with Docker Desktop; on Linux, also pass
`--add-host=host.docker.internal:host-gateway`.

## Configuration

The server is configured only through environment variables. It does not read `.env` files.
Invalid values stop the server at startup with a message saying which one.

| Variable | Default | Description |
| --- | --- | --- |
| `MYSQL_HOST` | required | Host name or IP address. |
| `MYSQL_PORT` | `3306` | TCP port. |
| `MYSQL_USER` | required | User name. |
| `MYSQL_PASSWORD` | empty | Password. |
| `MYSQL_DATABASE` | none | Default schema for unqualified table names. |
| `MYSQL_SSL_MODE` | `PREFERRED`, or `VERIFY_CA` when `MYSQL_SSL_CA` is set | `DISABLED`, `PREFERRED`, `REQUIRED`, `VERIFY_CA` or `VERIFY_IDENTITY`, as in the `mysql` client. Use `VERIFY_IDENTITY` for any server reached over a network. |
| `MYSQL_SSL_CA` | none | CA certificate file that `VERIFY_CA` and `VERIFY_IDENTITY` trust in addition to the system's CAs, for example your cloud provider's bundle. |
| `MYSQL_ALLOW_WRITE` | `false` | Register the `mysql_execute` tool. |
| `MYSQL_QUERY_TIMEOUT` | `30` | Seconds a call may take before its statement is stopped. |
| `MYSQL_MAX_ROWS` | `1000` | Most rows `mysql_query` returns. |

## Security

The MySQL account's privileges are the real boundary: everything the account may read, the
assistant can read, and query results are sent to your AI provider. Use a dedicated account
with read privileges on the schemas the assistant should see and nothing else:

```sql
CREATE USER 'mcp'@'%' IDENTIFIED BY 'your-password';
GRANT SELECT, SHOW VIEW ON shop.* TO 'mcp'@'%';
```

Do not grant `FILE` (it lets `LOAD_FILE()` read files on the database server), `PROCESS` (it
shows other sessions' statements), `EXECUTE` on routines you have not reviewed, or any
administrative privilege such as `SUPER`, `SYSTEM_VARIABLES_ADMIN` or `CONNECTION_ADMIN`. The
account needs two connections per running call, one for the statement and one to stop it, so
keep `max_user_connections` above twice the calls you expect at once.

`mysql_query` adds layers on top, which also hold for a privileged account:

- It refuses any statement that does not start with a reading keyword, any statement with an
  executable comment (`/*! ... */`), and any statement containing the words `OUTFILE` or
  `DUMPFILE`, even in a string. MySQL's read-only transactions do not stop `SET GLOBAL`,
  `KILL`, `FLUSH`, `LOCK TABLES`, `GET_LOCK()` through `DO`, `SHUTDOWN` or `SELECT ... INTO
  OUTFILE`, so these are refused before they reach MySQL.
- It runs the statement with `transaction_read_only` on and inside `START TRANSACTION READ ONLY`,
  so MySQL refuses writes to tables, including `WITH ... DELETE`, locking reads such as
  `SELECT ... FOR UPDATE`, and stored functions that write.
- It disables multi-statements and `LOAD DATA LOCAL`, and closes the connection after every
  call.

What these layers do not cover: a stored function that the account may execute runs with its
definer's privileges and can do whatever a read-only transaction allows, such as `SET GLOBAL`;
and a statement may load the server until the timeout stops it. Optimizer hints can lift
MySQL's `max_execution_time`, which is why the timeout is enforced with `KILL QUERY`.

Writing is opt-in. With `MYSQL_ALLOW_WRITE=true` the server also offers `mysql_execute`, which
runs with all privileges of the configured account, including `DROP`. Enable it only with an
account whose privileges match what you are willing to let the assistant change, and keep your
client's tool-call confirmation on. The password is only used to connect; it is never included
in tool results or error messages.

## Development

```bash
uv sync
```

The tests run against a real MySQL, with an account that has all privileges, as `root` does
(they create a schema, a routine and a least-privilege user). Start one, for example with Docker:

```bash
docker run -d --rm -p 3306:3306 -e MYSQL_ROOT_PASSWORD=ci mysql:8.4
```

then point the tests at it with the same variables the server uses (the host defaults to
`127.0.0.1` and the user to `root`):

```bash
export MYSQL_PASSWORD=ci
uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run pyright
```

To release, set the new version in `pyproject.toml` and both places in `server.json`, date the
CHANGELOG entry, and push a `vX.Y.Z` tag; the release workflow publishes to PyPI and the MCP
Registry and creates the GitHub release.

## License

[MIT](LICENSE)
