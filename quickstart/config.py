# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Host and container configuration for the local quickstart.

All endpoints and credentials come from the repository ``.env`` (created from
``.env.example``) with process environment variables taking precedence. Secrets
are deliberately excluded from ``repr`` and are never logged by this module.

Host clients use ``localhost`` endpoints; containers on the quickstart Compose
network use service-name endpoints (PLAN-quickstart D10).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

REPO_ROOT = Path(__file__).resolve().parent.parent
QUICKSTART_DIR = REPO_ROOT / "quickstart"
CACHE_DIR = QUICKSTART_DIR / ".cache"
TLC_CACHE_DIR = CACHE_DIR / "tlc"
DUCKDB_TEMP_DIR = Path("/tmp/duckdb-quickstart")
# Mandatory host-side DuckDB settings for every baseline/assisted/loader connection.
DUCKDB_STARTUP_SETTINGS: tuple[str, ...] = (
    "SET memory_limit='1.5GB'",
    "SET threads=2",
    "SET preserve_insertion_order=false",
    "SET temp_directory='/tmp/duckdb-quickstart'",
)
# Shared baseline/assisted query cache protocol: do not cache remote Parquet
# blocks across queries in DuckDB's external file cache, so each run reads
# from the object store (the OS page cache remains warm after the warm-up).
DUCKDB_QUERY_CACHE_SETTINGS: tuple[str, ...] = (
    "SET enable_external_file_cache=false",
)

DEFAULT_MONTHS: tuple[str, ...] = ("2024-01", "2024-02", "2024-03")
TLC_URL_TEMPLATE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_{month}.parquet"
)


class ConfigError(RuntimeError):
    """Raised when required quickstart configuration is missing or invalid."""


def read_dotenv(path: Path) -> dict[str, str]:
    """Read simple KEY=VALUE lines from a dotenv file without executing it."""
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        if key:
            values[key] = value
    return values


@dataclass(frozen=True)
class Endpoints:
    """Endpoints used by host tools or by containers on the Compose network."""

    s3: str
    catalog_uri: str
    lakeindex_url: str
    registry_host: str
    registry_port: int


@dataclass(frozen=True)
class Credentials:
    """Local-only quickstart credentials. Values are excluded from ``repr``."""

    s3_access_key: str = field(repr=False)
    s3_secret_key: str = field(repr=False)
    postgres_user: str
    postgres_password: str = field(repr=False)
    postgres_db: str
    polaris_client_id: str
    polaris_client_secret: str = field(repr=False)
    lakeindex_lookup_token: str = field(default="", repr=False)


@dataclass(frozen=True)
class QuickstartConfig:
    """Resolved quickstart configuration for the host-side Python tools."""

    repo_root: Path
    quickstart_dir: Path
    cache_dir: Path
    tlc_cache_dir: Path
    duckdb_temp_dir: Path
    host: Endpoints
    container: Endpoints
    credentials: Credentials
    polaris_catalog: str
    polaris_realm: str
    polaris_scope: str
    warehouse_bucket: str
    s3_region: str
    lakeindex_host_port: int

    @property
    def s3_host_port(self) -> str:
        """Host S3 endpoint as ``host:port`` for DuckDB/Arrow clients."""
        parsed = urlparse(self.host.s3)
        return parsed.netloc or parsed.path

    @property
    def s3_use_ssl(self) -> bool:
        """Whether the host S3 endpoint uses TLS."""
        return urlparse(self.host.s3).scheme == "https"

    def pyiceberg_properties(self) -> dict[str, str]:
        """Properties for a PyIceberg ``RestCatalog`` connected to Polaris."""
        return {
            "uri": self.host.catalog_uri,
            "warehouse": self.polaris_catalog,
            "credential": (
                f"{self.credentials.polaris_client_id}:"
                f"{self.credentials.polaris_client_secret}"
            ),
            "scope": self.polaris_scope,
            "header.Polaris-Realm": self.polaris_realm,
            "s3.endpoint": self.host.s3,
            "s3.path-style-access": "true",
            "s3.region": self.s3_region,
            "s3.access-key-id": self.credentials.s3_access_key,
            "s3.secret-access-key": self.credentials.s3_secret_key,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        }


def _resolve(repo_root: Path) -> QuickstartConfig:
    dotenv = read_dotenv(repo_root / ".env")

    def get(name: str, default: str | None = None, *, required: bool = False) -> str:
        value = os.environ.get(name)
        if value is None:
            value = dotenv.get(name)
        if value is None or value == "":
            if required:
                raise ConfigError(
                    f"missing {name}; copy .env.example to .env and set local quickstart values"
                )
            return "" if default is None else default
        return value

    lakeindex_host_port_raw = get("QUICKSTART_LAKEINDEX_HTTP_PORT", "8080")
    try:
        lakeindex_host_port = int(lakeindex_host_port_raw)
    except ValueError as exc:
        raise ConfigError(
            "QUICKSTART_LAKEINDEX_HTTP_PORT must be an integer"
        ) from exc
    if not (0 < lakeindex_host_port < 65536):
        raise ConfigError("QUICKSTART_LAKEINDEX_HTTP_PORT must be between 1 and 65535")

    credentials = Credentials(
        s3_access_key=get("RUSTFS_ACCESS_KEY", required=True),
        s3_secret_key=get("RUSTFS_SECRET_KEY", required=True),
        postgres_user=get("POSTGRES_USER", required=True),
        postgres_password=get("POSTGRES_PASSWORD", required=True),
        postgres_db=get("POSTGRES_DB", required=True),
        polaris_client_id=get("POLARIS_ROOT_CLIENT_ID", required=True),
        polaris_client_secret=get("POLARIS_ROOT_CLIENT_SECRET", required=True),
        lakeindex_lookup_token=get("LAKEINDEX_LOOKUP_TOKEN", ""),
    )

    host = Endpoints(
        s3="http://localhost:9000",
        catalog_uri="http://localhost:8181/api/catalog",
        lakeindex_url=f"http://localhost:{lakeindex_host_port}",
        registry_host="localhost",
        registry_port=5432,
    )
    container = Endpoints(
        s3="http://object-store:9000",
        catalog_uri="http://catalog:8181/api/catalog",
        lakeindex_url="http://lakeindex:8080",
        registry_host="registry",
        registry_port=5432,
    )

    return QuickstartConfig(
        repo_root=repo_root,
        quickstart_dir=repo_root / "quickstart",
        cache_dir=repo_root / "quickstart" / ".cache",
        tlc_cache_dir=repo_root / "quickstart" / ".cache" / "tlc",
        duckdb_temp_dir=DUCKDB_TEMP_DIR,
        host=host,
        container=container,
        credentials=credentials,
        polaris_catalog=get("POLARIS_CATALOG", "lakeindex"),
        polaris_realm=get("POLARIS_REALM", "POLARIS"),
        polaris_scope="PRINCIPAL_ROLE:ALL",
        warehouse_bucket=get("POLARIS_WAREHOUSE_BUCKET", "warehouse"),
        s3_region=get("S3_REGION", "us-east-1"),
        lakeindex_host_port=lakeindex_host_port,
    )


def from_env(repo_root: Path | None = None) -> QuickstartConfig:
    """Load quickstart configuration from ``.env`` and the process environment."""
    root = (repo_root or REPO_ROOT).resolve()
    if not (root / ".env").exists() and not os.environ.get("POSTGRES_USER"):
        raise ConfigError(
            f"missing {root / '.env'}; copy .env.example to .env before running the quickstart"
        )
    return _resolve(root)
