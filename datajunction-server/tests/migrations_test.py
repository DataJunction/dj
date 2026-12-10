"""Verify alembic migrations."""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.runtime.environment import EnvironmentContext
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from httpx import AsyncClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine.base import Connection
from testcontainers.postgres import PostgresContainer

from datajunction_server.database.base import Base


@pytest.fixture(scope="function", name="connection")
def connection(postgres_container: PostgresContainer) -> Connection:
    """
    Create a Postgres connection for verifying models.
    """
    url = postgres_container.get_connection_url()
    engine = create_engine(
        url=url,
    )
    with engine.connect() as conn:
        transaction = conn.begin()
        yield conn
        transaction.rollback()


def _alembic_script() -> tuple[Config, ScriptDirectory]:
    config = Config("alembic.ini")
    config.set_main_option("script_location", "datajunction_server/alembic")
    return config, ScriptDirectory.from_config(config)


def _migrate(connection: Connection, target: str, downgrade: bool = False) -> None:
    """
    Run migrations on ``connection`` up (or down) to ``target``.
    """
    config, script = _alembic_script()
    revs = script._downgrade_revs if downgrade else script._upgrade_revs
    context = EnvironmentContext(
        config,
        script,
        fn=lambda rev, _: revs(target, rev),
    )
    context.configure(connection=connection)
    context.run_migrations()


def _unit_column_type(connection: Connection) -> tuple[str, str]:
    return connection.execute(
        text(
            "SELECT data_type, udt_name FROM information_schema.columns "
            "WHERE table_name = 'metricmetadata' AND column_name = 'unit'",
        ),
    ).one()


def _units_by_id(connection: Connection) -> dict[int, str | None]:
    rows = connection.execute(text("SELECT id, unit FROM metricmetadata"))
    return {row.id: row.unit for row in rows}


def _metricunit_type_exists(connection: Connection) -> bool:
    return connection.execute(
        text("SELECT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'metricunit')"),
    ).scalar()


def test_metricunit_enum_to_varchar_migration(connection):
    """
    The metricunit enum -> varchar migration keeps existing values, accepts
    units the old enum didn't know about, and round-trips on downgrade.
    """
    _migrate(connection, "hb0001heartbeat")
    assert _unit_column_type(connection) == ("USER-DEFINED", "metricunit")
    connection.execute(
        text(
            "INSERT INTO metricmetadata (id, unit) "
            "VALUES (1, 'SECOND'), (2, 'DOLLAR'), (3, NULL)",
        ),
    )

    _migrate(connection, "mu0001varchar")
    assert _unit_column_type(connection) == ("character varying", "varchar")
    assert not _metricunit_type_exists(connection)
    assert _units_by_id(connection) == {1: "SECOND", 2: "DOLLAR", 3: None}

    # A unit the old enum never had can be stored without a migration.
    connection.execute(
        text("INSERT INTO metricmetadata (id, unit) VALUES (4, 'FURLONG')"),
    )

    _migrate(connection, "hb0001heartbeat", downgrade=True)
    assert _unit_column_type(connection) == ("USER-DEFINED", "metricunit")
    assert _units_by_id(connection) == {1: "SECOND", 2: "DOLLAR", 3: None, 4: None}


def test_migrations_are_current(connection):
    """
    Verify that the alembic migrations are in line with the models.
    """
    target_metadata = Base.metadata

    config = Config("alembic.ini")
    config.set_main_option("script_location", "datajunction_server/alembic")
    script = ScriptDirectory.from_config(config)

    context = EnvironmentContext(
        config,
        script,
        fn=lambda rev, _: script._upgrade_revs("head", rev),
    )
    context.configure(connection=connection)
    context.run_migrations()

    def include_object(object_, name, type_, reflected, compare_to):
        # test_template_status is test-only infrastructure created via raw
        # SQL by tests/helpers/template_app.py, not part of the app schema.
        if type_ == "table" and name == "test_template_status":
            return False
        return True

    # Don't use compare_type due to false positives.
    migrations_state = MigrationContext.configure(
        connection,
        opts={"compare_type": False, "include_object": include_object},
    )
    diff = compare_metadata(migrations_state, target_metadata)
    assert diff == [], "The alembic migrations do not match the models."


@pytest.mark.asyncio
async def test_openapi_schema(client: AsyncClient):
    """
    Fetch and validate the OpenAPI schema.
    """
    response = await client.get("/openapi.json")
    assert response.status_code == 200, "Failed to fetch OpenAPI schema"

    schema = response.json()
    assert "openapi" in schema, "Missing 'openapi' version field"
    assert "info" in schema, "Missing 'info' section"
    assert "paths" in schema, "Missing 'paths' section"
    assert "components" in schema, "Missing 'components' section"
