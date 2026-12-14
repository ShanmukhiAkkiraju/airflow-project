"""Environment-driven configuration shared by ingestion and the Spark job."""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"


def mysql_config() -> dict:
    """Return MySQL connection settings from environment variables."""
    return {
        "host": os.getenv("MYSQL_HOST", "localhost"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "retail"),
        "password": os.getenv("MYSQL_PASSWORD", "retail"),
        "raw_db": os.getenv("MYSQL_RAW_DB", "raw"),
        "clean_db": os.getenv("MYSQL_CLEAN_DB", "clean"),
        "analytics_db": os.getenv("MYSQL_ANALYTICS_DB", "analytics"),
    }


def jdbc_url(cfg: dict, database: str) -> str:
    """Build a MySQL JDBC URL suitable for Spark."""
    return (
        f"jdbc:mysql://{cfg['host']}:{cfg['port']}/{database}"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
    )


def mysql_connect_kwargs(cfg: dict, database: str) -> dict:
    """Keyword arguments for ``mysql.connector.connect``."""
    return {
        "host": cfg["host"],
        "port": cfg["port"],
        "user": cfg["user"],
        "password": cfg["password"],
        "database": database,
    }
