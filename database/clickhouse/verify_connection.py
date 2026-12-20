"""Verify a password-authenticated ClickHouse HTTP connection.

This module checks deployment connectivity only. It does not create schemas,
write data, or run analytical queries; those responsibilities are scheduled for
later development days.
"""

from __future__ import annotations

from dataclasses import dataclass
import os
import sys
from typing import Callable, Mapping, Optional
from urllib.error import URLError
from urllib.parse import quote
from urllib.request import Request, urlopen


CONNECTIVITY_QUERY = (
    "SELECT version() AS version, currentDatabase() AS database, "
    "1 AS connectivity_ok FORMAT TabSeparated"
)
DEFAULT_TIMEOUT_SECONDS = 5.0


class ClickHouseConnectivityError(RuntimeError):
    """Raised when ClickHouse cannot be contacted or returns an invalid check."""


@dataclass(frozen=True)
class ClickHouseSettings:
    """Safe connection settings read from environment variables."""

    host: str
    http_port: int
    database: str
    user: str
    password: str
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS

    @classmethod
    def from_environment(
        cls, environment: Optional[Mapping[str, str]] = None
    ) -> "ClickHouseSettings":
        """Build settings from the documented local-development environment keys."""

        values = os.environ if environment is None else environment
        host = _required_value(values, "CLICKHOUSE_HOST", default="127.0.0.1")
        database = _required_value(values, "CLICKHOUSE_DATABASE", default="cognistream")
        user = _required_value(values, "CLICKHOUSE_USER", default="cognistream")
        password = _required_value(values, "CLICKHOUSE_PASSWORD")

        if password == "CHANGE_ME":
            raise ValueError("CLICKHOUSE_PASSWORD must replace the CHANGE_ME placeholder.")

        return cls(
            host=host,
            http_port=_positive_int(values.get("CLICKHOUSE_PORT", "8123"), "CLICKHOUSE_PORT"),
            database=database,
            user=user,
            password=password,
            timeout_seconds=_positive_float(
                values.get("CLICKHOUSE_CONNECT_TIMEOUT_SECONDS", str(DEFAULT_TIMEOUT_SECONDS)),
                "CLICKHOUSE_CONNECT_TIMEOUT_SECONDS",
            ),
        )

    @property
    def http_url(self) -> str:
        """Return an HTTP endpoint without placing credentials in the URL."""

        return (
            f"http://{self.host}:{self.http_port}/?database="
            f"{quote(self.database, safe='')}"
        )


@dataclass(frozen=True)
class ConnectivityResult:
    """The safe fields returned by the deployment connectivity check."""

    version: str
    database: str


RequestOpener = Callable[..., object]


def verify_connection(
    settings: ClickHouseSettings, request_opener: Optional[RequestOpener] = None
) -> ConnectivityResult:
    """Run the minimal authenticated query and validate its tab-separated response."""

    request = Request(
        settings.http_url,
        data=CONNECTIVITY_QUERY.encode("utf-8"),
        headers={
            "Content-Type": "text/plain; charset=utf-8",
            "X-ClickHouse-User": settings.user,
            "X-ClickHouse-Key": settings.password,
        },
        method="POST",
    )
    opener = urlopen if request_opener is None else request_opener

    try:
        with opener(request, timeout=settings.timeout_seconds) as response:
            status_code = getattr(response, "status", 200)
            payload = response.read().decode("utf-8").strip()
    except (OSError, URLError) as error:
        raise ClickHouseConnectivityError(
            "Could not connect to ClickHouse. Ensure the Docker service is healthy and "
            "the local host/port settings are correct."
        ) from error

    if status_code != 200:
        raise ClickHouseConnectivityError(
            f"ClickHouse returned unexpected HTTP status {status_code}."
        )

    fields = payload.split("\t")
    if len(fields) != 3 or fields[2] != "1" or not fields[0] or not fields[1]:
        raise ClickHouseConnectivityError(
            "ClickHouse returned an unexpected connectivity-check response."
        )

    return ConnectivityResult(version=fields[0], database=fields[1])


def _required_value(values: Mapping[str, str], key: str, default: Optional[str] = None) -> str:
    value = values.get(key, default)
    if value is None or not value.strip():
        raise ValueError(f"{key} must be set.")
    return value.strip()


def _positive_int(value: str, key: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise ValueError(f"{key} must be an integer.") from error
    if not 1 <= parsed <= 65535:
        raise ValueError(f"{key} must be between 1 and 65535.")
    return parsed


def _positive_float(value: str, key: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        raise ValueError(f"{key} must be a number.") from error
    if parsed <= 0:
        raise ValueError(f"{key} must be greater than zero.")
    return parsed


def main() -> int:
    """Run the connectivity check as a command-line module."""

    try:
        result = verify_connection(ClickHouseSettings.from_environment())
    except (ClickHouseConnectivityError, ValueError) as error:
        print(f"ClickHouse connectivity check failed: {error}", file=sys.stderr)
        return 1

    print(
        "ClickHouse connectivity verified: "
        f"version={result.version}, database={result.database}."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
