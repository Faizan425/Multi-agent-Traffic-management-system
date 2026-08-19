"""PostgreSQL connection dependency used by FastAPI route handlers."""

from __future__ import annotations

import os
from collections.abc import Generator
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from psycopg2.extensions import connection as PgConnection

# Load a deployment-provided environment first, then support a local backend/.env
# file during development. Neither the DSN nor credentials are ever hard-coded.
load_dotenv()
load_dotenv(Path(__file__).resolve().parent / ".env", override=False)


def get_database_url() -> str:
    """Read the PostgreSQL DSN only when a database connection is required."""
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL must be configured in the environment or .env file.")
    return database_url


def get_db() -> Generator[PgConnection, None, None]:
    """Yield one request-scoped PostgreSQL connection and always close it."""
    connection = psycopg2.connect(get_database_url())
    try:
        yield connection
    finally:
        connection.close()
