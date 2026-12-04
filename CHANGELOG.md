# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-04

A rewrite. Nothing is backward compatible with 0.1.x.

### Changed (breaking)
- **Read-only by default.** Writes and DDL need `MYSQL_ALLOW_WRITE=true`; `MYSQL_READONLY` is
  gone. Without it, the server refuses to start, and `mysql_query` refuses to run, unless the
  MySQL account may only read (`SELECT`, `SHOW VIEW`, `SHOW DATABASES`, `PROCESS`); the
  account is checked at startup and on every call, so MySQL must be reachable at startup.
- **New tools.** `execute_query` and `connect_database` are replaced by `mysql_query` (only
  reading statements, run in a read-only transaction) and `mysql_execute` (only registered when
  writing is allowed, autocommit). Each call takes one statement on its own connection;
  semicolon-separated batches and `USE` are gone, so use `schema.table` names.
- **Structured results.** `mysql_query` returns structured output (`columns`, `rows`,
  `row_count`, `truncated`, `warnings`) with the same data as compact JSON text, streamed and
  capped by `MYSQL_MAX_ROWS` and 24 KB. `mysql_execute` returns `rows_affected`,
  `last_insert_id` and `warnings`.
  Errors are tool errors with the MySQL error number and message.
- **Value representation.** Values are converted per column type: `DECIMAL` and integers beyond
  2^53 as strings, `DATETIME` and `TIMESTAMP` as `2024-02-29T13:14:15` without a time zone,
  `TIME` and zero dates as MySQL writes them, `JSON` as JSON, binary strings as `0x` hex.
- **Environment variables.** `MYSQL_HOST` and `MYSQL_USER` are now required (no `localhost` and
  `root` defaults). Added `MYSQL_PORT`, `MYSQL_SSL_MODE`, `MYSQL_SSL_CA`,
  `MYSQL_QUERY_TIMEOUT` and `MYSQL_MAX_ROWS`. `.env` files are no longer read, and invalid
  values stop the server at startup.
- **MCP SDK 2.** Requires `mcp>=2.3` and `mysql-connector-python>=26.10`.

### Added
- Every call, including waiting for one of 16 slots, gets `MYSQL_QUERY_TIMEOUT` seconds; a
  statement still running then, or one whose result was cut short, is stopped by closing its
  connection and killing its session, only on the same server, which adds at most about 4
  seconds. At most 16 calls run at once, counting those cancelled or still being stopped.
- Before it exits, on stdin closing, SIGTERM, SIGINT or SIGHUP, the server stops statements
  still running, waiting at most about 6 seconds; a second signal exits at once.
- After a failed connection the server opens none for 10 seconds, so a stalled MySQL does not
  block this host through `max_connect_errors`.
- Memory is bounded: `mysql_query` reads at most 256 KB of column definitions and 96 KB of
  rows from MySQL per call, `mysql_execute` at most 1 MB per row.
- A multi-stage Docker image that runs as a non-root user.

### Fixed
- The server starts on a clean install; 0.1.x imported `mcp.server.fastmcp`, which `mcp` 2
  removed.
- Writes are refused unless enabled, including through comments, stored functions, `WITH ...
  DELETE`, `SELECT ... INTO OUTFILE`, executable comments and multi-statements.
- Session state (the selected database, variables, locks) no longer leaks between calls.
- `DECIMAL`, `TIME`, binary, `BIT`, `SET` and big unsigned values no longer break or lose
  precision in serialization, and `DATETIME` keeps its fractional seconds.
- Errors from MySQL and from the server itself are one line without stack traces (the MCP
  SDK's own errors for invalid arguments can be longer).

### Removed
- Smithery configuration (`smithery.yaml`), `requirements.txt`, `.env.example` and the
  `python-dotenv` dependency.

## [0.1.2] - 2025-03-17

### Changed
- Implemented lazy database initialization to improve deployment reliability
- Modified startup behavior to prevent immediate database connection attempts

## [0.1.1] - 2025-03-17

### Added
- GitHub repository information to package metadata

## [0.1.0] - 2025-03-17

### Added
- Initial MCP server implementation for MySQL database integration
- Python 3.11+ support
- MySQL Connector integration

[0.2.0]: https://github.com/burakdirin/mysqldb-mcp-server/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/burakdirin/mysqldb-mcp-server/releases/tag/v0.1.2
[0.1.1]: https://github.com/burakdirin/mysqldb-mcp-server/releases/tag/v0.1.1
[0.1.0]: https://github.com/burakdirin/mysqldb-mcp-server/releases/tag/v0.1.0
