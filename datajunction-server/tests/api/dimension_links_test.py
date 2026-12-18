"""
Dimension linking related tests.

Each test gets its own isolated database with COMPLEX_DIMENSION_LINK data loaded fresh.
"""

import os
import pathlib
import subprocess
import sys
from collections.abc import Generator

from typing import Any

import pytest
import pytest_asyncio
from httpx import AsyncClient
from requests import Response
from testcontainers.postgres import PostgresContainer

from datajunction_server.sql.parsing.backends.antlr4 import parse
from tests.conftest import (
    externally_managed_postgres,
    require_shared_template,
    cleanup_database_for_module,
    create_database_for_module,
)
from tests.construction.build_v3 import assert_sql_equal


DIM_LINKS_TEMPLATE_DB_NAME = "template_dimension_links"


@pytest.fixture(scope="session")
def dim_links_template_database(
    postgres_container: PostgresContainer,
) -> Generator[str, None, None]:
    """
    A template database holding just the COMPLEX_DIMENSION_LINK examples.

    These tests used ``isolated_client``, which builds an empty database per
    test -- create_all for every table, then the default attribute types,
    catalogs and user, then the examples over HTTP. That is ~2s of setup for
    each of the 14 tests, all of it producing identical state.

    Build it once and let each test clone it instead. Cloning is ~90ms, and
    every test still gets its own database, so the tests that mutate links stay
    isolated.
    """
    externally_managed = externally_managed_postgres()
    if externally_managed:
        require_shared_template(
            postgres_container,
            DIM_LINKS_TEMPLATE_DB_NAME,
            f"psql -c 'CREATE DATABASE {DIM_LINKS_TEMPLATE_DB_NAME};' && python "
            f"tests/helpers/populate_template.py "
            f"<url-ending-in>/{DIM_LINKS_TEMPLATE_DB_NAME} COMPLEX_DIMENSION_LINK",
        )
        yield DIM_LINKS_TEMPLATE_DB_NAME
        return

    url = create_database_for_module(postgres_container, DIM_LINKS_TEMPLATE_DB_NAME)
    script = pathlib.Path(__file__).parent.parent / "helpers" / "populate_template.py"
    project_root = pathlib.Path(__file__).parent.parent.parent
    env = {
        **os.environ,
        "PYTHONPATH": f"{project_root}{os.pathsep}{os.environ.get('PYTHONPATH', '')}",
    }
    result = subprocess.run(
        [sys.executable, str(script), url, "COMPLEX_DIMENSION_LINK"],
        capture_output=True,
        text=True,
        cwd=str(project_root),
        env=env,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Failed to populate dimension links template:\n"
            f"{result.stdout}\n{result.stderr}",
        )
    yield DIM_LINKS_TEMPLATE_DB_NAME
    if not externally_managed:
        cleanup_database_for_module(postgres_container, DIM_LINKS_TEMPLATE_DB_NAME)


@pytest.fixture
def isolated_client_template(dim_links_template_database: str) -> str:
    """Have ``isolated_client`` clone the dimension-links template."""
    return dim_links_template_database


@pytest_asyncio.fixture
async def dimensions_link_client(isolated_client: AsyncClient) -> AsyncClient:
    """
    Client whose database already has the COMPLEX_DIMENSION_LINK examples.

    They arrive with the template clone, so there is nothing to load here.
    """
    return isolated_client


@pytest.mark.asyncio
async def test_link_dimension_with_errors(
    dimensions_link_client: AsyncClient,
):
    """
    Test linking dimensions with errors
    """
    response = await dimensions_link_client.post(
        "/nodes/default.does_not_exist/link",
        json={
            "dimension_node": "default.users",
            "join_on": ("default.does_not_exist.x = default.users.y"),
            "join_cardinality": "many_to_one",
        },
    )
    assert (
        response.json()["message"]
        == "A node with name `default.does_not_exist` does not exist."
    )

    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.random_dimension",
            "join_on": ("default.events.x = default.random_dimension.y"),
            "join_cardinality": "many_to_one",
        },
    )
    assert (
        response.json()["message"]
        == "A node with name `default.random_dimension` does not exist."
    )

    response = await dimensions_link_client.post(
        "/nodes/default.elapsed_secs/link",
        json={
            "dimension_node": "default.users",
            "join_on": ("default.elapsed_secs.x = default.users.y"),
            "join_cardinality": "many_to_one",
        },
    )
    assert response.json()["message"] == (
        "Cannot link dimension to a node of type metric. Must be a source, "
        "dimension, or transform node."
    )
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_on": ("default.users.user_id = default.users.user_id"),
            "join_cardinality": "many_to_one",
        },
    )
    assert response.json()["message"] == (
        "The join SQL provided does not reference both the origin node default.events "
        "and the dimension node default.users that it's being joined to."
    )

    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_on": ("default.events.order_year = default.users.year"),
            "join_cardinality": "many_to_one",
        },
    )
    assert (
        response.json()["message"]
        == "Join query default.events.order_year = default.users.year is not valid"
    )

    # Test linking a non-dimension node as the dimension_node (source node instead of dimension)
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.events_table",
            "join_on": ("default.events.user_id = default.events_table.user_id"),
            "join_cardinality": "many_to_one",
        },
    )
    assert response.json()["message"] == (
        "Cannot link dimension to a node of type source. Must be a dimension node."
    )


@pytest.mark.asyncio
async def test_link_dimension_without_join_on(
    dimensions_link_client: AsyncClient,
):
    """
    A join link with no join_on cannot be stored, so it is rejected up front.
    """
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_cardinality": "many_to_one",
        },
    )
    assert response.status_code == 422
    assert response.json()["message"] == (
        "Dimension link from default.events to default.users has no join_on "
        "clause. Set join_on to the equality between this node's foreign key "
        "column(s) and the dimension's primary key."
    )


@pytest.mark.asyncio
async def test_link_dimension_with_cross_join(
    dimensions_link_client: AsyncClient,
):
    """
    A CROSS join has no ON clause, so it stores an empty join_sql.
    """
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "cross",
        },
    )
    assert response.status_code == 201
    assert response.json()["message"] == (
        "Dimension node default.users has been successfully linked to node "
        "default.events."
    )


@pytest.fixture
def link_events_to_users_without_role(
    dimensions_link_client: AsyncClient,
):
    """
    Link events with the users dimension without a role
    """

    async def _link_events_to_users_without_role() -> Response:
        response = await dimensions_link_client.post(
            "/nodes/default.events/link",
            json={
                "dimension_node": "default.users",
                "join_type": "left",
                "join_on": (
                    "default.events.user_id = default.users.user_id "
                    "AND default.events.event_start_date = default.users.snapshot_date"
                ),
                "join_cardinality": "one_to_one",
            },
        )
        return response

    return _link_events_to_users_without_role


@pytest.fixture
def link_events_to_users_with_role_direct(
    dimensions_link_client: AsyncClient,
):
    """
    Link events with the users dimension with the role "user_direct",
    indicating a direct mapping between the user's snapshot date with the
    event's start date
    """

    async def _link_events_to_users_with_role_direct() -> Response:
        response = await dimensions_link_client.post(
            "/nodes/default.events/link",
            json={
                "dimension_node": "default.users",
                "join_type": "left",
                "join_on": (
                    "default.events.user_id = default.users.user_id "
                    "AND default.events.event_start_date = default.users.snapshot_date"
                ),
                "join_cardinality": "one_to_one",
                "role": "user_direct",
            },
        )
        assert response.status_code == 201
        return response

    return _link_events_to_users_with_role_direct


@pytest.fixture
def link_events_to_users_with_role_windowed(
    dimensions_link_client: AsyncClient,
):
    """
    Link events with the users dimension with the role "user_windowed",
    indicating windowed join between events and the user dimension
    """

    async def _link_events_to_users_with_role_windowed() -> Response:
        response = await dimensions_link_client.post(
            "/nodes/default.events/link",
            json={
                "dimension_node": "default.users",
                "join_type": "left",
                "join_on": "default.events.user_id = default.users.user_id "
                "AND default.events.event_start_date BETWEEN default.users.snapshot_date "
                "AND CAST(DATE_ADD(CAST(default.users.snapshot_date AS DATE), 10) AS INT)",
                "join_cardinality": "one_to_many",
                "role": "user_windowed",
            },
        )
        return response

    return _link_events_to_users_with_role_windowed


@pytest.fixture
def link_users_to_countries_with_role_registration(
    dimensions_link_client: AsyncClient,
):
    """
    Link users to the countries dimension with role "registration_country".
    """

    async def _link_users_to_countries_with_role_registration() -> Response:
        response = await dimensions_link_client.post(
            "/nodes/default.users/link",
            json={
                "dimension_node": "default.countries",
                "join_type": "inner",
                "join_on": "default.users.registration_country = default.countries.country_code ",
                "join_cardinality": "one_to_one",
                "role": "registration_country",
            },
        )
        return response

    return _link_users_to_countries_with_role_registration


@pytest.fixture
def reference_link_events_user_registration_country(
    dimensions_link_client: AsyncClient,
):
    """
    Link users to the countries dimension with role "registration_country".
    """

    async def _reference_link_events_user_registration_country() -> Response:
        response = await dimensions_link_client.post(
            "/nodes/default.events/columns/user_registration_country/link",
            params={
                "dimension_node": "default.users",
                "dimension_column": "registration_country",
            },
        )
        assert response.status_code == 201
        return response

    return _reference_link_events_user_registration_country


@pytest.mark.asyncio
async def test_link_complex_dimension_without_role(
    dimensions_link_client: AsyncClient,
    link_events_to_users_without_role,
):
    """
    Test linking complex dimension without role
    """
    response = await link_events_to_users_without_role()
    assert response.json() == {
        "message": "Dimension node default.users has been successfully "
        "linked to node default.events.",
    }

    response = await dimensions_link_client.get("/nodes/default.events")
    assert response.json()["dimension_links"] == [
        {
            "dimension": {"name": "default.users"},
            "join_cardinality": "one_to_one",
            "join_sql": "default.events.user_id = default.users.user_id "
            "AND default.events.event_start_date = default.users.snapshot_date",
            "join_type": "left",
            "foreign_keys": {
                "default.events.event_start_date": "default.users.snapshot_date",
                "default.events.user_id": "default.users.user_id",
            },
            "role": None,
            "default_value": None,
            "default_values": None,
            "spark_hints": None,
        },
    ]

    # Update dimension link
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": (
                "default.events.user_id = default.users.user_id "
                "AND default.events.event_end_date = default.users.snapshot_date"
            ),
            "join_cardinality": "one_to_many",
        },
    )
    assert response.json() == {
        "message": "The dimension link between default.events and "
        "default.users has been successfully updated.",
    }

    response = await dimensions_link_client.get("/nodes/default.events")
    assert response.json()["dimension_links"][0]["foreign_keys"] == {
        "default.events.event_end_date": "default.users.snapshot_date",
        "default.events.user_id": "default.users.user_id",
    }

    response = await dimensions_link_client.get("/history?node=default.events")
    assert [
        (entry["activity_type"], entry["details"])
        for entry in response.json()
        if entry["entity_type"] == "link"
    ] == [
        (
            "update",
            {
                "dimension": "default.users",
                "join_cardinality": "one_to_many",
                "join_sql": "default.events.user_id = default.users.user_id AND "
                "default.events.event_end_date = default.users.snapshot_date",
                "role": None,
                "version": "v1.2",
            },
        ),
        (
            "create",
            {
                "dimension": "default.users",
                "join_cardinality": "one_to_one",
                "join_sql": "default.events.user_id = default.users.user_id AND "
                "default.events.event_start_date = default.users.snapshot_date",
                "role": None,
                "version": "v1.1",
            },
        ),
    ]

    # Switch back to original join definition
    await link_events_to_users_without_role()

    response = await dimensions_link_client.get(
        "/sql/default.events?dimensions=default.users.user_id"
        "&dimensions=default.users.snapshot_date"
        "&dimensions=default.users.registration_country",
    )
    query = response.json()["sql"]
    expected = """WITH default_events AS (
      SELECT  user_id,
        event_start_date,
        event_end_date,
        elapsed_secs,
        user_registration_country
      FROM default.examples.events
    ),
    default_users AS (
      SELECT  user_id,
        snapshot_date,
        registration_country,
        residence_country,
        account_type
      FROM default.examples.users
    )
    SELECT  t1.event_end_date,
        t1.elapsed_secs,
        t1.user_registration_country,
        t1.user_id,
        t1.event_start_date snapshot_date,
        t2.registration_country
    FROM default_events t1
    LEFT OUTER JOIN default_users t2
      ON t1.user_id = t2.user_id
        AND t1.event_start_date = t2.snapshot_date
    """
    assert str(parse(query)) == str(parse(expected))

    response = await dimensions_link_client.get("/nodes/default.events/dimensions")
    assert sorted(
        [(attr["name"], attr["path"]) for attr in response.json()],
        key=lambda x: x[0],
    ) == sorted(
        [
            ("default.users.account_type", ["default.events", "default.users"]),
            ("default.users.registration_country", ["default.events", "default.users"]),
            ("default.users.residence_country", ["default.events", "default.users"]),
            ("default.users.snapshot_date", ["default.events", "default.users"]),
            ("default.users.user_id", ["default.events", "default.users"]),
        ],
        key=lambda x: x[0],
    )


@pytest.mark.asyncio
async def test_link_complex_dimension_with_role(
    dimensions_link_client: AsyncClient,
    link_events_to_users_with_role_direct,
    link_events_to_users_with_role_windowed,
    link_users_to_countries_with_role_registration,
):
    """
    Testing linking complex dimension with roles.
    """
    response = await link_events_to_users_with_role_direct()
    assert response.json() == {
        "message": "Dimension node default.users has been successfully "
        "linked to node default.events.",
    }

    response = await dimensions_link_client.get("/nodes/default.events")
    assert response.json()["dimension_links"] == [
        {
            "dimension": {"name": "default.users"},
            "join_cardinality": "one_to_one",
            "join_sql": "default.events.user_id = default.users.user_id "
            "AND default.events.event_start_date = default.users.snapshot_date",
            "join_type": "left",
            "role": "user_direct",
            "foreign_keys": {
                "default.events.event_start_date": "default.users.snapshot_date",
                "default.events.user_id": "default.users.user_id",
            },
            "default_value": None,
            "default_values": None,
            "spark_hints": None,
        },
    ]

    # Add a dimension link with different role
    response = await link_events_to_users_with_role_windowed()
    assert response.json() == {
        "message": "Dimension node default.users has been successfully linked to node "
        "default.events.",
    }

    # Add a dimension link on users for registration country
    response = await link_users_to_countries_with_role_registration()
    assert response.json() == {
        "message": "Dimension node default.countries has been successfully linked to node "
        "default.users.",
    }

    response = await dimensions_link_client.get("/nodes/default.events")
    assert sorted(
        response.json()["dimension_links"],
        key=lambda x: x["role"] or "",
    ) == sorted(
        [
            {
                "dimension": {"name": "default.users"},
                "join_cardinality": "one_to_one",
                "join_sql": "default.events.user_id = default.users.user_id AND "
                "default.events.event_start_date = default.users.snapshot_date",
                "join_type": "left",
                "role": "user_direct",
                "foreign_keys": {
                    "default.events.event_start_date": "default.users.snapshot_date",
                    "default.events.user_id": "default.users.user_id",
                },
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
            {
                "dimension": {"name": "default.users"},
                "join_cardinality": "one_to_many",
                "join_sql": "default.events.user_id = default.users.user_id AND "
                "default.events.event_start_date BETWEEN "
                "default.users.snapshot_date AND "
                "CAST(DATE_ADD(CAST(default.users.snapshot_date AS DATE), 10) AS "
                "INT)",
                "join_type": "left",
                "role": "user_windowed",
                "foreign_keys": {
                    "default.events.event_start_date": None,
                    "default.events.user_id": "default.users.user_id",
                },
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
        ],
        key=lambda x: x["role"],  # type: ignore
    )

    # Verify that the dimensions on the downstream metric have roles specified
    response = await dimensions_link_client.get(
        "/nodes/default.elapsed_secs/dimensions",
    )
    assert sorted(
        [(attr["name"], attr["path"]) for attr in response.json()],
        key=lambda x: x[0],
    ) == [
        (
            "default.countries.country_code[user_direct->registration_country]",
            ["default.elapsed_secs", "default.users", "default.countries"],
        ),
        (
            "default.countries.country_code[user_windowed->registration_country]",
            ["default.elapsed_secs", "default.users", "default.countries"],
        ),
        (
            "default.countries.name[user_direct->registration_country]",
            ["default.elapsed_secs", "default.users", "default.countries"],
        ),
        (
            "default.countries.name[user_windowed->registration_country]",
            ["default.elapsed_secs", "default.users", "default.countries"],
        ),
        (
            "default.countries.population[user_direct->registration_country]",
            ["default.elapsed_secs", "default.users", "default.countries"],
        ),
        (
            "default.countries.population[user_windowed->registration_country]",
            ["default.elapsed_secs", "default.users", "default.countries"],
        ),
        (
            "default.users.account_type[user_direct]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.account_type[user_windowed]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.registration_country[user_direct]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.registration_country[user_windowed]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.residence_country[user_direct]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.residence_country[user_windowed]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.snapshot_date[user_direct]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.snapshot_date[user_windowed]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.user_id[user_direct]",
            ["default.elapsed_secs", "default.users"],
        ),
        (
            "default.users.user_id[user_windowed]",
            ["default.elapsed_secs", "default.users"],
        ),
    ]

    # Get SQL for the downstream metric grouped by the user dimension of role "user_windowed"
    response = await dimensions_link_client.get(
        "/sql/default.elapsed_secs",
        params={
            "dimensions": [
                "default.users.user_id[user_windowed]",
                "default.users.snapshot_date[user_windowed]",
                "default.users.registration_country[user_windowed]",
            ],
            "filters": ["default.users.registration_country[user_windowed] = 'NZ'"],
        },
    )
    query = response.json()["sql"]
    expected = """WITH default_events AS (
  SELECT  user_id,
    event_start_date,
    elapsed_secs
  FROM default.examples.events
),
default_users AS (
  SELECT  user_id,
    snapshot_date,
    registration_country
  FROM default.examples.users
  WHERE  registration_country = 'NZ'
),
events_0 AS (
  SELECT  COALESCE(t1.user_id, t2.user_id) AS user_id_user_windowed,
    t2.snapshot_date snapshot_date_user_windowed,
    t2.registration_country registration_country_user_windowed,
    SUM(t1.elapsed_secs) elapsed_secs_sum_88a2603f
  FROM default_events t1
  LEFT OUTER JOIN default_users t2 ON t1.user_id = t2.user_id
    AND t1.event_start_date BETWEEN t2.snapshot_date
    AND CAST(DATE_ADD(CAST(t2.snapshot_date AS DATE), 10) AS INT)
  WHERE  t2.registration_country = 'NZ'
  GROUP BY  COALESCE(t1.user_id, t2.user_id), t2.snapshot_date, t2.registration_country
)
SELECT  events_0.user_id_user_windowed AS user_id_user_windowed,
  events_0.snapshot_date_user_windowed AS snapshot_date_user_windowed,
  events_0.registration_country_user_windowed AS registration_country_user_windowed,
  SUM(events_0.elapsed_secs_sum_88a2603f) AS elapsed_secs
FROM events_0
WHERE  events_0.registration_country_user_windowed = 'NZ'
GROUP BY  events_0.user_id_user_windowed,
  events_0.snapshot_date_user_windowed,
  events_0.registration_country_user_windowed
"""
    assert str(parse(query)) == str(parse(expected))

    # Get SQL for the downstream metric grouped by the user dimension of role "user"
    response = await dimensions_link_client.get(
        "/sql/default.elapsed_secs?dimensions=default.users.user_id[user_direct]"
        "&dimensions=default.users.snapshot_date[user_direct]"
        "&dimensions=default.users.registration_country[user_direct]",
    )
    query = response.json()["sql"]
    expected = """WITH default_events AS (
      SELECT  user_id,
        event_start_date,
        elapsed_secs
      FROM default.examples.events
    ),
    default_users AS (
      SELECT  user_id,
        snapshot_date,
        registration_country
      FROM default.examples.users
    ),
    events_0 AS (
      SELECT  COALESCE(t1.user_id, t2.user_id) AS user_id_user_direct,
        COALESCE(t1.event_start_date, t2.snapshot_date) AS snapshot_date_user_direct,
        t2.registration_country registration_country_user_direct,
        SUM(t1.elapsed_secs) elapsed_secs_sum_88a2603f
      FROM default_events t1
      LEFT OUTER JOIN default_users t2 ON t1.user_id = t2.user_id
        AND t1.event_start_date = t2.snapshot_date
      GROUP BY  COALESCE(t1.user_id, t2.user_id), COALESCE(t1.event_start_date, t2.snapshot_date), t2.registration_country
    )
    SELECT  events_0.user_id_user_direct AS user_id_user_direct,
      events_0.snapshot_date_user_direct AS snapshot_date_user_direct,
      events_0.registration_country_user_direct AS registration_country_user_direct,
      SUM(events_0.elapsed_secs_sum_88a2603f) AS elapsed_secs
    FROM events_0
    GROUP BY  events_0.user_id_user_direct,
      events_0.snapshot_date_user_direct,
      events_0.registration_country_user_direct"""
    assert str(parse(query)) == str(parse(expected))

    # Get SQL for the downstream metric grouped by the user's registration country and
    # filtered by the user's residence country
    response = await dimensions_link_client.get(
        "/sql/default.elapsed_secs?",
        params={
            "dimensions": [
                # "default.countries.country_code[user_windowed->registration_country]",
                "default.countries.name[user_direct->registration_country]",
                "default.users.snapshot_date[user_direct]",
                "default.users.registration_country[user_direct]",
            ],
            "filters": [
                "default.countries.name[user_direct->registration_country] = 'NZ'",
            ],
        },
    )
    data = response.json()
    query = data["sql"]
    expected = """WITH default_countries AS (
  SELECT  country_code,
    name
  FROM default.examples.countries
  WHERE  name = 'NZ'
),
default_events AS (
  SELECT  user_id,
    event_start_date,
    elapsed_secs
  FROM default.examples.events
),
default_users AS (
  SELECT  user_id,
    snapshot_date,
    registration_country
  FROM default.examples.users
),
events_0 AS (
  SELECT  t3.name name_registration_country,
    COALESCE(t1.event_start_date, t2.snapshot_date) AS snapshot_date_user_direct,
    t2.registration_country registration_country_user_direct,
    SUM(t1.elapsed_secs) elapsed_secs_sum_88a2603f
  FROM default_events t1
  LEFT OUTER JOIN default_users t2 ON t1.user_id = t2.user_id
    AND t1.event_start_date = t2.snapshot_date
  INNER JOIN default_countries t3 ON t2.registration_country = t3.country_code
  WHERE  t3.name = 'NZ'
  GROUP BY  t3.name, COALESCE(t1.event_start_date, t2.snapshot_date), t2.registration_country
)
SELECT  events_0.name_registration_country AS name_registration_country,
  events_0.snapshot_date_user_direct AS snapshot_date_user_direct,
  events_0.registration_country_user_direct AS registration_country_user_direct,
  SUM(events_0.elapsed_secs_sum_88a2603f) AS elapsed_secs
FROM events_0
WHERE  events_0.name_registration_country = 'NZ'
GROUP BY  events_0.name_registration_country,
  events_0.snapshot_date_user_direct,
  events_0.registration_country_user_direct
"""
    assert str(parse(query)) == str(parse(expected))
    assert data["columns"] == [
        {
            "column": "name[user_direct->registration_country]",
            "name": "default_DOT_countries_DOT_name_LBRACK_user_direct_MINUS__GT_registration_country_RBRACK",
            "node": "default.countries",
            "semantic_entity": "default.countries.name[user_direct->registration_country]",
            "semantic_type": "dimension",
            "type": "string",
        },
        {
            "column": "snapshot_date[user_direct]",
            "name": "default_DOT_users_DOT_snapshot_date_LBRACK_user_direct_RBRACK",
            "node": "default.users",
            "semantic_entity": "default.users.snapshot_date[user_direct]",
            "semantic_type": "dimension",
            "type": "int",
        },
        {
            "column": "registration_country[user_direct]",
            "name": "default_DOT_users_DOT_registration_country_LBRACK_user_direct_RBRACK",
            "node": "default.users",
            "semantic_entity": "default.users.registration_country[user_direct]",
            "semantic_type": "dimension",
            "type": "string",
        },
        {
            "column": "default_DOT_elapsed_secs",
            "name": "default_DOT_elapsed_secs",
            "node": "default.elapsed_secs",
            "semantic_entity": "default.elapsed_secs.default_DOT_elapsed_secs",
            "semantic_type": "metric",
            "type": "bigint",
        },
    ]


@pytest.mark.asyncio
async def test_remove_dimension_link(
    dimensions_link_client: AsyncClient,
    link_events_to_users_with_role_direct,
    link_events_to_users_without_role,
):
    """
    Test removing complex dimension links
    """
    response = await link_events_to_users_with_role_direct()
    assert response.json() == {
        "message": "Dimension node default.users has been successfully linked to node "
        "default.events.",
    }
    response = await dimensions_link_client.get("/nodes/default.events")
    # assert response.json()["dimension_links"] == []
    response = await dimensions_link_client.request(
        "DELETE",
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "role": "user_direct",
        },
    )
    assert response.json() == {
        "message": "Dimension link default.users (role user_direct) to node "
        "default.events has been removed.",
    }

    response = await dimensions_link_client.get("/nodes/default.events")
    assert response.json()["dimension_links"] == []
    # Deleting again should not work
    response = await dimensions_link_client.request(
        "DELETE",
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "role": "user_direct",
        },
    )
    assert response.json() == {
        "message": "Dimension link to node default.users with role user_direct not found",
    }

    await link_events_to_users_without_role()
    response = await dimensions_link_client.request(
        "DELETE",
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
        },
    )
    assert response.json() == {
        "message": "Dimension link default.users to node "
        "default.events has been removed.",
    }

    # Deleting again should not work
    response = await dimensions_link_client.request(
        "DELETE",
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
        },
    )
    assert response.json() == {
        "message": "Dimension link to node default.users not found",
    }


@pytest.mark.asyncio
async def test_measures_sql_with_dimension_roles(
    dimensions_link_client: AsyncClient,
    link_events_to_users_with_role_direct,
    link_events_to_users_with_role_windowed,
    link_users_to_countries_with_role_registration,
):
    """
    Test measures SQL with dimension roles
    """
    await link_events_to_users_with_role_direct()
    await link_events_to_users_with_role_windowed()
    await link_users_to_countries_with_role_registration()
    sql_params = {
        "metrics": ["default.elapsed_secs"],
        "dimensions": [
            "default.countries.name[user_direct->registration_country]",
            "default.users.snapshot_date[user_direct]",
            "default.users.registration_country[user_direct]",
        ],
        "filters": ["default.countries.name[user_direct->registration_country] = 'UG'"],
    }
    response = await dimensions_link_client.get("/sql/measures/v2", params=sql_params)
    query = response.json()[0]["sql"]
    expected = """WITH default_DOT_events AS (
  SELECT
    default_DOT_events_table.user_id,
    default_DOT_events_table.event_start_date,
    default_DOT_events_table.event_end_date,
    default_DOT_events_table.elapsed_secs,
    default_DOT_events_table.user_registration_country
  FROM examples.events AS default_DOT_events_table
), default_DOT_users AS (
  SELECT
    default_DOT_users_table.user_id,
    default_DOT_users_table.snapshot_date,
    default_DOT_users_table.registration_country,
    default_DOT_users_table.residence_country,
    default_DOT_users_table.account_type
  FROM examples.users AS default_DOT_users_table
), default_DOT_countries AS (
  SELECT
    default_DOT_countries_table.country_code,
    default_DOT_countries_table.name,
    default_DOT_countries_table.population
  FROM examples.countries AS default_DOT_countries_table
)
SELECT
  default_DOT_events.elapsed_secs default_DOT_events_DOT_elapsed_secs,
  user_direct__registration_country.name default_DOT_countries_DOT_name_LBRACK_user_direct_MINUS__GT_registration_country_RBRACK,
  user_direct.snapshot_date default_DOT_users_DOT_snapshot_date_LBRACK_user_direct_RBRACK,
  user_direct.registration_country default_DOT_users_DOT_registration_country_LBRACK_user_direct_RBRACK
FROM default_DOT_events
LEFT JOIN default_DOT_users AS user_direct
  ON default_DOT_events.user_id = user_direct.user_id
  AND default_DOT_events.event_start_date = user_direct.snapshot_date
INNER JOIN default_DOT_countries AS user_direct__registration_country
  ON user_direct.registration_country = user_direct__registration_country.country_code
WHERE  user_direct__registration_country.name = 'UG'"""
    assert str(parse(query)) == str(parse(expected))


@pytest.mark.asyncio
async def test_reference_dimension_links_errors(
    dimensions_link_client: AsyncClient,
    reference_link_events_user_registration_country,
):
    """
    Test various reference dimension link errors
    """
    # Not a dimension node being linked
    response = await dimensions_link_client.post(
        "/nodes/default.events/columns/user_registration_country/link",
        params={
            "dimension_node": "default.users_table",
            "dimension_column": "user_id",
        },
    )
    assert response.status_code == 422
    assert response.json()["message"] == "Node default.events is not of type dimension!"

    # Wrong type to create a reference dimension link
    response = await dimensions_link_client.post(
        "/nodes/default.events/columns/user_registration_country/link",
        params={
            "dimension_node": "default.users",
            "dimension_column": "snapshot_date",
        },
    )
    assert response.status_code == 422
    assert response.json()["message"] == (
        "The column user_registration_country has type string and is being linked to"
        " the dimension default.users via the dimension column snapshot_date, which "
        "has type int. These column types are incompatible and the dimension cannot "
        "be linked"
    )

    # Delete reference link twice
    await reference_link_events_user_registration_country()
    response = await dimensions_link_client.delete(
        "/nodes/default.events/columns/user_registration_country/link",
    )
    assert response.status_code == 200
    assert response.json()["message"] == (
        "The reference dimension link on default.events.user_registration_country"
        " has been removed."
    )
    response = await dimensions_link_client.delete(
        "/nodes/default.events/columns/user_registration_country/link",
    )
    assert response.status_code == 200
    assert response.json()["message"] == (
        "There is no reference dimension link on default.events.user_registration_country."
    )


@pytest.mark.asyncio
async def test_reference_dimension_links(
    dimensions_link_client: AsyncClient,
    link_events_to_users_without_role,
):
    """
    Test reference dimension links on dimension nodes
    """
    await link_events_to_users_without_role()
    response = await dimensions_link_client.get(
        "/nodes/default.elapsed_secs/dimensions",
    )
    dimensions_data = response.json()
    assert [dim["name"] for dim in dimensions_data] == [
        "default.users.user_id",
        "default.users.snapshot_date",
        "default.users.registration_country",
        "default.users.residence_country",
        "default.users.account_type",
    ]
    response = await dimensions_link_client.post(
        "/nodes/default.users/columns/residence_country/link",
        params={
            "dimension_node": "default.countries",
            "dimension_column": "name",
        },
    )
    assert response.status_code == 201
    response = await dimensions_link_client.get(
        "/nodes/default.elapsed_secs/dimensions",
    )
    dimensions_data = response.json()
    assert [dim["name"] for dim in dimensions_data] == [
        "default.countries.name",
        "default.users.user_id",
        "default.users.snapshot_date",
        "default.users.registration_country",
        "default.users.residence_country",
        "default.users.account_type",
    ]


@pytest.mark.run_background_tasks
@pytest.mark.asyncio
async def test_measures_sql_with_reference_dimension_links(
    dimensions_link_client: AsyncClient,
    reference_link_events_user_registration_country,
    link_events_to_users_without_role,
):
    """
    Test measures SQL generation with reference dimension links
    """
    await reference_link_events_user_registration_country()

    response = await dimensions_link_client.get(
        "/nodes/default.elapsed_secs/dimensions",
    )
    dimensions_data = response.json()
    assert dimensions_data == [
        {
            "filter_only": False,
            "name": "default.users.registration_country",
            "node_display_name": "Users",
            "column_display_name": "Registration Country",
            "node_name": "default.users",
            "path": [
                "default.events.user_registration_country",
            ],
            "type": "string",
            "properties": [],
        },
    ]

    await link_events_to_users_without_role()
    response = await dimensions_link_client.get(
        "/nodes/default.elapsed_secs/dimensions",
    )
    dimensions_data = response.json()
    assert {dim["name"] for dim in dimensions_data} == {
        "default.users.account_type",
        "default.users.registration_country",
        "default.users.registration_country",
        "default.users.residence_country",
        "default.users.snapshot_date",
        "default.users.user_id",
    }

    sql_params = {
        "metrics": ["default.elapsed_secs"],
        "dimensions": [
            "default.users.registration_country",
        ],
    }

    response = await dimensions_link_client.get("/sql/measures/v2", params=sql_params)
    response_data = response.json()
    expected_sql = """WITH
default_DOT_events AS (
  SELECT
    default_DOT_events_table.user_id,
    default_DOT_events_table.event_start_date,
    default_DOT_events_table.event_end_date,
    default_DOT_events_table.elapsed_secs,
    default_DOT_events_table.user_registration_country
  FROM examples.events AS default_DOT_events_table
)
SELECT
  default_DOT_events.elapsed_secs default_DOT_events_DOT_elapsed_secs,
  default_DOT_events.user_registration_country default_DOT_users_DOT_registration_country
FROM default_DOT_events"""
    assert str(parse(response_data[0]["sql"])) == str(parse(expected_sql))
    assert response_data[0]["errors"] == []
    assert response_data[0]["columns"] == [
        {
            "name": "default_DOT_events_DOT_elapsed_secs",
            "type": "int",
            "column": "elapsed_secs",
            "node": "default.events",
            "semantic_entity": "default.events.elapsed_secs",
            "semantic_type": "measure",
        },
        {
            "name": "default_DOT_users_DOT_registration_country",
            "type": "string",
            "column": "user_registration_country",
            "node": "default.events",
            "semantic_entity": "default.users.registration_country",
            "semantic_type": "dimension",
        },
    ]
    response = await dimensions_link_client.delete(
        "/nodes/default.events/columns/user_registration_country/link",
    )
    assert response.status_code == 200
    response = await dimensions_link_client.get("/sql/measures/v2", params=sql_params)
    response = await dimensions_link_client.get("/sql/measures/v2", params=sql_params)
    response_data = response.json()
    expected_sql = """
    WITH default_DOT_events AS (
      SELECT
        default_DOT_events_table.user_id,
        default_DOT_events_table.event_start_date,
        default_DOT_events_table.event_end_date,
        default_DOT_events_table.elapsed_secs,
        default_DOT_events_table.user_registration_country
      FROM examples.events AS default_DOT_events_table
    ),
    default_DOT_users AS (
      SELECT
        default_DOT_users_table.user_id,
        default_DOT_users_table.snapshot_date,
        default_DOT_users_table.registration_country,
        default_DOT_users_table.residence_country,
        default_DOT_users_table.account_type
      FROM examples.users AS default_DOT_users_table
    )
    SELECT
      default_DOT_events.elapsed_secs default_DOT_events_DOT_elapsed_secs,
      default_DOT_users.registration_country default_DOT_users_DOT_registration_country
    FROM default_DOT_events
    LEFT JOIN default_DOT_users
      ON default_DOT_events.user_id = default_DOT_users.user_id
      AND default_DOT_events.event_start_date = default_DOT_users.snapshot_date
    """
    assert str(parse(response_data[0]["sql"])) == str(parse(expected_sql))
    assert response_data[0]["errors"] == []


@pytest.mark.asyncio
async def test_dimension_link_cross_join(
    dimensions_link_client: AsyncClient,
):
    """
    Testing linking complex dimension with CROSS JOIN as the join type.
    """
    response = await dimensions_link_client.post(
        "/nodes/dimension",
        json={
            "description": "Areas",
            "query": """
            SELECT tab.area, 1 AS area_rep FROM VALUES ('A'), ('B'), ('C') AS tab(area)
            """,
            "mode": "published",
            "name": "default.areas",
            "primary_key": ["area"],
        },
    )
    assert response.status_code == 201
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.areas",
            "join_type": "cross",
            "join_on": "",
            "join_cardinality": "many_to_one",
        },
    )
    assert response.status_code == 201
    response = await dimensions_link_client.get("/nodes/default.events/dimensions")
    assert [dim["name"] for dim in response.json()] == [
        "default.areas.area",
        "default.areas.area_rep",
    ]

    response = await dimensions_link_client.get(
        "/sql/default.events?dimensions=default.areas.area&dimensions=default.areas.area_rep",
    )
    expected = """WITH
    default_areas AS (
      SELECT  tab.area,
        1 AS area_rep
      FROM VALUES ('A'),
        ('B'),
        ('C') AS tab(area)
    ),
    default_events AS (
      SELECT  user_id,
        event_start_date,
        event_end_date,
        elapsed_secs,
        user_registration_country
      FROM default.examples.events
    )
    SELECT  t1.user_id,
      t1.event_start_date,
      t1.event_end_date,
      t1.elapsed_secs,
      t1.user_registration_country,
      t2.area,
      t2.area_rep
    FROM default_events t1 CROSS JOIN default_areas t2
    """
    assert str(parse(response.json()["sql"])) == str(parse(expected))


@pytest.mark.asyncio
async def test_dimension_link_deleted_dimension_node(
    dimensions_link_client: AsyncClient,
    link_events_to_users_without_role,
):
    """
    Test dimension links with deleted dimension node
    """
    response = await link_events_to_users_without_role()
    assert response.json() == {
        "message": "Dimension node default.users has been successfully linked to node "
        "default.events.",
    }
    response = await dimensions_link_client.get("/nodes/default.events")
    assert [
        link["dimension"]["name"] for link in response.json()["dimension_links"]
    ] == ["default.users"]

    gql_find_nodes_query = """
      query Node {
        findNodes(names: ["default.events"]) {
          current {
            dimensionLinks {
              dimension {
                name
              }
            }
          }
        }
      }
    """
    response = await dimensions_link_client.post(
        "/graphql",
        json={"query": gql_find_nodes_query},
    )
    assert response.json()["data"]["findNodes"] == [
        {
            "current": {"dimensionLinks": [{"dimension": {"name": "default.users"}}]},
        },
    ]

    # Deactivate the dimension node
    response = await dimensions_link_client.delete("/nodes/default.users")

    # The dimension link should be hidden
    response = await dimensions_link_client.get("/nodes/default.events")
    assert response.json()["dimension_links"] == []
    response = await dimensions_link_client.post(
        "/graphql",
        json={"query": gql_find_nodes_query},
    )
    assert response.json()["data"]["findNodes"] == [{"current": {"dimensionLinks": []}}]

    # Restore the dimension node
    response = await dimensions_link_client.post("/nodes/default.users/restore")
    assert response.status_code == 200

    # The dimension link should be recovered
    response = await dimensions_link_client.get("/nodes/default.events")
    assert [
        link["dimension"]["name"] for link in response.json()["dimension_links"]
    ] == ["default.users"]
    response = await dimensions_link_client.post(
        "/graphql",
        json={"query": gql_find_nodes_query},
    )
    assert response.json()["data"]["findNodes"] == [
        {
            "current": {"dimensionLinks": [{"dimension": {"name": "default.users"}}]},
        },
    ]

    # Hard delete the dimension node
    response = await dimensions_link_client.delete("/nodes/default.users/hard")

    # The dimension link to default.users should be gone
    response = await dimensions_link_client.get("/nodes/default.events")
    final_dim_names = [
        link["dimension"]["name"] for link in response.json()["dimension_links"]
    ]
    assert "default.users" not in final_dim_names  # users link should be removed
    response = await dimensions_link_client.post(
        "/graphql",
        json={"query": gql_find_nodes_query},
    )
    gql_result = response.json()["data"]["findNodes"]
    gql_dim_names = [
        dl["dimension"]["name"] for dl in gql_result[0]["current"]["dimensionLinks"]
    ]
    assert "default.users" not in gql_dim_names  # users link should be removed


@pytest.mark.asyncio
async def test_dimension_link_with_default_value(
    dimensions_link_client: AsyncClient,
):
    """
    Test dimension link with default_value to handle NULL results from LEFT JOINs.
    When default_value is set, the dimension column should be wrapped with COALESCE.
    """
    # Create dimension link with default_value
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": (
                "default.events.user_id = default.users.user_id "
                "AND default.events.event_start_date = default.users.snapshot_date"
            ),
            "join_cardinality": "one_to_one",
            "default_value": "Unknown",
        },
    )
    assert response.status_code == 201
    assert response.json() == {
        "message": "Dimension node default.users has been successfully "
        "linked to node default.events.",
    }

    # Verify the link has default_value set
    response = await dimensions_link_client.get("/nodes/default.events")
    link = response.json()["dimension_links"][0]
    assert link["default_value"] == "Unknown"
    assert link["dimension"]["name"] == "default.users"

    # Verify that updating the link preserves the default_value
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": (
                "default.events.user_id = default.users.user_id "
                "AND default.events.event_start_date = default.users.snapshot_date"
            ),
            "join_cardinality": "many_to_one",
            "default_value": "N/A",
        },
    )
    assert response.status_code == 201  # Update

    response = await dimensions_link_client.get("/nodes/default.events")
    link = response.json()["dimension_links"][0]
    assert link["default_value"] == "N/A"

    # Verify SQL generation wraps dimension with COALESCE
    response = await dimensions_link_client.get(
        "/sql/default.events?dimensions=default.users.registration_country",
    )
    query = response.json()["sql"]
    # The dimension column should be wrapped in COALESCE with the default_value
    expected_sql = """
    WITH default_events AS (
      SELECT  user_id,
        event_start_date,
        event_end_date,
        elapsed_secs,
        user_registration_country
      FROM default.examples.events
    ),
    default_users AS (
      SELECT  user_id,
        snapshot_date,
        registration_country,
        residence_country,
        account_type
      FROM default.examples.users
    )
    SELECT  t1.user_id,
      t1.event_start_date,
      t1.event_end_date,
      t1.elapsed_secs,
      t1.user_registration_country,
      COALESCE(t2.registration_country, 'N/A') AS registration_country
    FROM default_events t1
    LEFT OUTER JOIN default_users t2 ON t1.user_id = t2.user_id
      AND t1.event_start_date = t2.snapshot_date
    """
    assert_sql_equal(query, expected_sql)

    # Test v3 measures SQL generation with default_value
    response = await dimensions_link_client.get(
        "/sql/measures/v3/",
        params={
            "metrics": ["default.elapsed_secs"],
            "dimensions": ["default.users.registration_country"],
        },
    )
    assert response.status_code == 200
    result = response.json()
    assert len(result["grain_groups"]) == 1
    v3_measures_sql = result["grain_groups"][0]["sql"]
    expected_v3_measures_sql = """
    WITH default_events AS (
      SELECT user_id, event_start_date, elapsed_secs
      FROM default.examples.events
    ),
    default_users AS (
      SELECT user_id, snapshot_date, registration_country
      FROM default.examples.users
    )
    SELECT
      COALESCE(t2.registration_country, 'N/A') AS registration_country,
      SUM(t1.elapsed_secs) elapsed_secs_sum_88a2603f
    FROM default_events t1
    LEFT OUTER JOIN default_users t2
      ON t1.user_id = t2.user_id AND t1.event_start_date = t2.snapshot_date
    GROUP BY COALESCE(t2.registration_country, 'N/A')
    """
    assert_sql_equal(v3_measures_sql, expected_v3_measures_sql)

    # Test v3 metrics SQL generation with default_value
    response = await dimensions_link_client.get(
        "/sql/metrics/v3/",
        params={
            "metrics": ["default.elapsed_secs"],
            "dimensions": ["default.users.registration_country"],
        },
    )
    assert response.status_code == 200
    v3_metrics_sql = response.json()["sql"]
    expected_v3_metrics_sql = """
    WITH default_events AS (
      SELECT user_id, event_start_date, elapsed_secs
      FROM default.examples.events
    ),
    default_users AS (
      SELECT user_id, snapshot_date, registration_country
      FROM default.examples.users
    ),
    events_0 AS (
      SELECT
        COALESCE(t2.registration_country, 'N/A') AS registration_country,
        SUM(t1.elapsed_secs) elapsed_secs_sum_88a2603f
      FROM default_events t1
      LEFT OUTER JOIN default_users t2
        ON t1.user_id = t2.user_id AND t1.event_start_date = t2.snapshot_date
      GROUP BY COALESCE(t2.registration_country, 'N/A')
    )
    SELECT
      events_0.registration_country AS registration_country,
      SUM(events_0.elapsed_secs_sum_88a2603f) AS elapsed_secs
    FROM events_0
    GROUP BY events_0.registration_country
    """
    assert_sql_equal(v3_metrics_sql, expected_v3_metrics_sql)


@pytest.mark.asyncio
async def test_dimension_link_with_numeric_default_value(
    dimensions_link_client: AsyncClient,
):
    """
    A numeric default value is stored as a number and rendered as a bare SQL
    literal when it wraps a numeric dimension column.
    """
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": (
                "default.events.user_id = default.users.user_id "
                "AND default.events.event_start_date = default.users.snapshot_date"
            ),
            "join_cardinality": "one_to_one",
        },
    )
    assert response.status_code == 201

    response = await dimensions_link_client.post(
        "/nodes/default.users/link",
        json={
            "dimension_node": "default.countries",
            "join_type": "left",
            "join_on": (
                "default.users.registration_country = default.countries.country_code"
            ),
            "join_cardinality": "many_to_one",
            "default_value": 0,
        },
    )
    assert response.status_code == 201

    # The number survives the round trip as a number, not as "0"
    response = await dimensions_link_client.get("/nodes/default.users")
    link = response.json()["dimension_links"][0]
    assert link["default_value"] == 0
    assert not isinstance(link["default_value"], str)

    response = await dimensions_link_client.get(
        "/sql/default.events?dimensions=default.countries.population",
    )
    query = response.json()["sql"]
    expected_sql = """
    WITH default_countries AS (
      SELECT  country_code,
        name,
        population
      FROM default.examples.countries
    ),
    default_events AS (
      SELECT  user_id,
        event_start_date,
        event_end_date,
        elapsed_secs,
        user_registration_country
      FROM default.examples.events
    ),
    default_users AS (
      SELECT  user_id,
        snapshot_date,
        registration_country,
        residence_country,
        account_type
      FROM default.examples.users
    )
    SELECT  t1.user_id,
      t1.event_start_date,
      t1.event_end_date,
      t1.elapsed_secs,
      t1.user_registration_country,
      COALESCE(t3.population, 0) AS population
    FROM default_events t1
    LEFT OUTER JOIN default_users t2 ON t1.user_id = t2.user_id
      AND t1.event_start_date = t2.snapshot_date
    LEFT OUTER JOIN default_countries t3
      ON t2.registration_country = t3.country_code
    """
    assert_sql_equal(query, expected_sql)

    response = await dimensions_link_client.get(
        "/sql/metrics/v3/",
        params={
            "metrics": ["default.elapsed_secs"],
            "dimensions": ["default.countries.population"],
        },
    )
    assert response.status_code == 200
    expected_v3_metrics_sql = """
    WITH default_countries AS (
      SELECT  country_code,
        population
      FROM default.examples.countries
    ),
    default_events AS (
      SELECT  user_id,
        event_start_date,
        elapsed_secs
      FROM default.examples.events
    ),
    default_users AS (
      SELECT  user_id,
        snapshot_date,
        registration_country
      FROM default.examples.users
    ),
    events_0 AS (
      SELECT  COALESCE(t3.population, 0) AS population,
        SUM(t1.elapsed_secs) AS elapsed_secs_sum_88a2603f
      FROM default_events t1
      LEFT OUTER JOIN default_users t2 ON t1.user_id = t2.user_id
        AND t1.event_start_date = t2.snapshot_date
      LEFT OUTER JOIN default_countries t3
        ON t2.registration_country = t3.country_code
      GROUP BY COALESCE(t3.population, 0)
    )
    SELECT  events_0.population AS population,
      SUM(events_0.elapsed_secs_sum_88a2603f) AS elapsed_secs
    FROM events_0
    GROUP BY events_0.population
    """
    assert_sql_equal(response.json()["sql"], expected_v3_metrics_sql)


@pytest.mark.asyncio
async def test_relink_changes_default_value_type(
    dimensions_link_client: AsyncClient,
):
    """
    Relinking with `true` in place of `1` must store the new default.

    Python counts the two as equal, so anything comparing on value alone
    keeps the old default and goes on emitting the wrong literal.
    """
    join_on = (
        "default.events.user_id = default.users.user_id "
        "AND default.events.event_start_date = default.users.snapshot_date"
    )
    for default_value in (1, True):
        response = await dimensions_link_client.post(
            "/nodes/default.events/link",
            json={
                "dimension_node": "default.users",
                "join_type": "left",
                "join_on": join_on,
                "join_cardinality": "one_to_one",
                "default_value": default_value,
            },
        )
        assert response.status_code == 201

    response = await dimensions_link_client.get("/nodes/default.events")
    link = response.json()["dimension_links"][0]
    assert link["default_value"] is True


@pytest.mark.asyncio
async def test_dimension_link_default_value_graphql(
    dimensions_link_client: AsyncClient,
):
    """
    Test that the default_value field is exposed via GraphQL.
    """
    # Create dimension link with default_value
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": (
                "default.events.user_id = default.users.user_id "
                "AND default.events.event_start_date = default.users.snapshot_date"
            ),
            "join_cardinality": "one_to_one",
            "default_value": "Unknown User",
        },
    )
    assert response.status_code == 201

    # Query via GraphQL for the dimension links including defaultValue
    query = """
    {
        findNodes(names: ["default.events"]) {
            name
            current {
                dimensionLinks {
                    dimension {
                        name
                    }
                    joinType
                    joinSql
                    joinCardinality
                    role
                    defaultValue
                }
            }
        }
    }
    """
    response = await dimensions_link_client.post("/graphql", json={"query": query})
    assert response.status_code == 200
    data = response.json()

    # Verify the response structure
    assert "data" in data
    assert "findNodes" in data["data"]
    assert len(data["data"]["findNodes"]) == 1

    node = data["data"]["findNodes"][0]
    assert node["name"] == "default.events"
    assert len(node["current"]["dimensionLinks"]) == 1

    dimension_link = node["current"]["dimensionLinks"][0]
    assert dimension_link["dimension"]["name"] == "default.users"
    assert dimension_link["joinType"] == "LEFT"
    assert dimension_link["joinCardinality"] == "ONE_TO_ONE"
    assert dimension_link["defaultValue"] == "Unknown User"


@pytest.mark.asyncio
async def test_dimension_link_no_default_value_graphql(
    dimensions_link_client: AsyncClient,
):
    """
    Test that dimension links without default_value return null via GraphQL.
    """
    # Create dimension link without default_value
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "inner",
            "join_on": (
                "default.events.user_id = default.users.user_id "
                "AND default.events.event_start_date = default.users.snapshot_date"
            ),
            "join_cardinality": "one_to_one",
            # No default_value
        },
    )
    assert response.status_code == 201

    # Query via GraphQL
    query = """
    {
        findNodes(names: ["default.events"]) {
            name
            current {
                dimensionLinks {
                    dimension {
                        name
                    }
                    joinType
                    defaultValue
                }
            }
        }
    }
    """
    response = await dimensions_link_client.post("/graphql", json={"query": query})
    assert response.status_code == 200
    data = response.json()

    dimension_link = data["data"]["findNodes"][0]["current"]["dimensionLinks"][0]
    assert dimension_link["dimension"]["name"] == "default.users"
    assert dimension_link["joinType"] == "INNER"
    assert dimension_link["defaultValue"] is None


@pytest.mark.asyncio
async def test_dimension_link_with_spark_hints(
    dimensions_link_client: AsyncClient,
):
    """
    Test that spark_hints is persisted on a dimension link, returned via GET,
    and preserved when the node is updated (new revision created).
    """
    join_on = (
        "default.events.user_id = default.users.user_id "
        "AND default.events.event_start_date = default.users.snapshot_date"
    )

    # Create dimension link with spark_hints=broadcast
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": join_on,
            "join_cardinality": "one_to_one",
            "spark_hints": "broadcast",
        },
    )
    assert response.status_code == 201

    # Verify spark_hints is returned in GET response
    response = await dimensions_link_client.get("/nodes/default.events")
    link = response.json()["dimension_links"][0]
    assert link["spark_hints"] == "broadcast"
    assert link["dimension"]["name"] == "default.users"

    # Update the link (triggers a new node revision) and verify spark_hints is preserved
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": join_on,
            "join_cardinality": "many_to_one",
            "spark_hints": "broadcast",
        },
    )
    assert response.status_code == 201

    response = await dimensions_link_client.get("/nodes/default.events")
    link = response.json()["dimension_links"][0]
    assert link["spark_hints"] == "broadcast"
    assert link["join_cardinality"] == "many_to_one"

    # Change spark_hints to a different strategy
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": join_on,
            "join_cardinality": "many_to_one",
            "spark_hints": "merge",
        },
    )
    assert response.status_code == 201

    response = await dimensions_link_client.get("/nodes/default.events")
    link = response.json()["dimension_links"][0]
    assert link["spark_hints"] == "merge"

    # Clear spark_hints (set to None)
    response = await dimensions_link_client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.users",
            "join_type": "left",
            "join_on": join_on,
            "join_cardinality": "many_to_one",
        },
    )
    assert response.status_code == 201

    response = await dimensions_link_client.get("/nodes/default.events")
    link = response.json()["dimension_links"][0]
    assert link["spark_hints"] is None


@pytest.mark.asyncio
async def test_dimension_link_with_default_values(
    dimensions_link_client: AsyncClient,
):
    """default_values round trips through create and update, and is validated."""
    join_on = (
        "default.events.user_id = default.users.user_id "
        "AND default.events.event_start_date = default.users.snapshot_date"
    )

    async def link_with(**extra):
        return await dimensions_link_client.post(
            "/nodes/default.events/link",
            json={
                "dimension_node": "default.users",
                "join_type": "left",
                "join_on": join_on,
                "join_cardinality": "one_to_one",
                **extra,
            },
        )

    async def stored_link():
        response = await dimensions_link_client.get("/nodes/default.events")
        return response.json()["dimension_links"][0]

    response = await link_with(
        default_values={"string": "Unknown", "integer": -1, "date": "1970-01-01"},
    )
    assert response.status_code == 201
    link = await stored_link()
    assert link["default_values"] == {
        "string": "Unknown",
        "integer": -1,
        "date": "1970-01-01",
    }
    assert link["default_value"] is None

    # Updating replaces the whole map.
    response = await link_with(default_values={"boolean": False})
    assert response.status_code == 201
    assert (await stored_link())["default_values"] == {"boolean": False}

    # Switching to default_value clears default_values.
    response = await link_with(default_value="N/A")
    assert response.status_code == 201
    link = await stored_link()
    assert link["default_value"] == "N/A"
    assert link["default_values"] is None

    # A new node revision keeps the setting.
    response = await link_with(default_values={"integer": 0})
    assert response.status_code == 201
    response = await dimensions_link_client.patch(
        "/nodes/default.events",
        json={"description": "changed description"},
    )
    assert response.status_code == 200
    assert (await stored_link())["default_values"] == {"integer": 0}

    # GraphQL carries it too.
    gql = await dimensions_link_client.post(
        "/graphql",
        json={
            "query": """
            { findNodes(names: ["default.events"]) {
                current { dimensionLinks { defaultValue defaultValues } }
            } }
            """,
        },
    )
    assert gql.json()["data"]["findNodes"][0]["current"]["dimensionLinks"] == [
        {"defaultValue": None, "defaultValues": {"integer": 0}},
    ]


@pytest.mark.asyncio
async def test_dimension_link_default_values_validation(
    dimensions_link_client: AsyncClient,
):
    """Invalid default_values, or combining it with default_value, is rejected."""
    base: dict[str, Any] = {
        "dimension_node": "default.users",
        "join_type": "left",
        "join_on": "default.events.user_id = default.users.user_id",
    }
    cases: list[tuple[dict[str, Any], str]] = [
        ({"default_values": {"integer": "abc"}}, "'integer'"),
        ({"default_values": {"date": "tomorrow"}}, "'date'"),
        ({"default_values": {"bigint": 1}}, "Unknown default_values type"),
        (
            {"default_value": "Unknown", "default_values": {"string": "Unknown"}},
            "cannot both be set",
        ),
    ]
    for extra, message in cases:
        response = await dimensions_link_client.post(
            "/nodes/default.events/link",
            json={**base, **extra},
        )
        assert response.status_code == 422
        assert message in response.text


TYPED_PLAN_COLUMNS = {
    "tier": "int",
    "plan_name": "string",
    "score": "double",
    "price": "decimal(10,2)",
    "is_active": "boolean",
    "started_on": "date",
    "updated_at": "timestamp",
    "payload": "binary",
}


async def _link_typed_dimension(
    client: AsyncClient,
    link_extra: dict[str, Any],
) -> None:
    """Create a dimension with one column per type and link events to it."""
    columns = [{"name": "plan_id", "type": "int"}] + [
        {"name": name, "type": col_type}
        for name, col_type in TYPED_PLAN_COLUMNS.items()
    ]
    response = await client.post(
        "/nodes/source/",
        json={
            "name": "default.plans_table",
            "description": "Plans table",
            "mode": "published",
            "catalog": "default",
            "schema_": "examples",
            "table": "plans",
            "columns": columns,
        },
    )
    assert response.status_code in (200, 201), response.text
    response = await client.post(
        "/nodes/dimension/",
        json={
            "name": "default.plans",
            "description": "Plans",
            "mode": "published",
            "query": f"SELECT plan_id, {', '.join(TYPED_PLAN_COLUMNS)} "
            "FROM default.plans_table",
            "primary_key": ["plan_id"],
        },
    )
    assert response.status_code in (200, 201), response.text
    response = await client.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.plans",
            "join_type": "left",
            "join_on": "default.events.user_id = default.plans.plan_id",
            "join_cardinality": "many_to_one",
            **link_extra,
        },
    )
    assert response.status_code == 201, response.text


async def _typed_projection(client: AsyncClient, v3_path: str) -> str:
    """Generate SQL over every typed column and return the SQL text."""
    response = await client.get(
        v3_path,
        params={
            "metrics": ["default.elapsed_secs"],
            "dimensions": [f"default.plans.{name}" for name in TYPED_PLAN_COLUMNS],
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    if "grain_groups" in body:
        return body["grain_groups"][0]["sql"]
    return body["sql"]


@pytest.mark.asyncio
@pytest.mark.parametrize("v3_path", ["/sql/measures/v3/", "/sql/metrics/v3/"])
async def test_default_values_select_literal_by_column_type(
    dimensions_link_client: AsyncClient,
    v3_path: str,
):
    """Each column gets the default for its type; types with no entry stay plain."""
    await _link_typed_dimension(
        dimensions_link_client,
        {"default_values": {"string": "Unknown", "integer": -1, "date": "1970-01-01"}},
    )
    sql = await _typed_projection(dimensions_link_client, v3_path)
    assert "COALESCE(t2.plan_name, 'Unknown') AS plan_name" in sql
    assert "COALESCE(t2.tier, -1) AS tier" in sql
    assert "COALESCE(t2.started_on, DATE '1970-01-01') AS started_on" in sql
    # No entry for these types: no COALESCE
    for column in ("score", "price", "is_active", "updated_at", "payload"):
        assert f"COALESCE(t2.{column}" not in sql
        assert f"t2.{column}" in sql


@pytest.mark.asyncio
async def test_default_values_decimal_boolean_timestamp(
    dimensions_link_client: AsyncClient,
):
    """Decimal, boolean and timestamp entries render as typed literals."""
    await _link_typed_dimension(
        dimensions_link_client,
        {
            "default_values": {
                "decimal": 0.5,
                "boolean": False,
                "timestamp": "1970-01-01T00:00:00",
            },
        },
    )
    sql = await _typed_projection(dimensions_link_client, "/sql/measures/v3/")
    # DECIMAL(10,2) and DOUBLE both take the decimal entry
    assert "COALESCE(t2.score, 0.5) AS score" in sql
    assert "COALESCE(t2.price, 0.5) AS price" in sql
    assert "COALESCE(t2.is_active, False) AS is_active" in sql
    assert "COALESCE(t2.updated_at, TIMESTAMP '1970-01-01 00:00:00')" in sql
    for column in ("tier", "plan_name", "started_on", "payload"):
        assert f"COALESCE(t2.{column}" not in sql


@pytest.mark.asyncio
async def test_default_value_still_applies_to_every_column(
    dimensions_link_client: AsyncClient,
):
    """The deprecated default_value keeps wrapping every projected column."""
    await _link_typed_dimension(dimensions_link_client, {"default_value": "Unknown"})
    sql = await _typed_projection(dimensions_link_client, "/sql/measures/v3/")
    for column in TYPED_PLAN_COLUMNS:
        assert f"COALESCE(t2.{column}, " in sql


@pytest.mark.asyncio
async def test_default_values_apply_to_single_node_sql(
    dimensions_link_client: AsyncClient,
):
    """The single-node query picks the default by the column's type too."""
    await _link_typed_dimension(
        dimensions_link_client,
        {"default_values": {"string": "Unknown", "integer": -1}},
    )
    response = await dimensions_link_client.get(
        "/sql/default.events/",
        params={
            "dimensions": ["default.plans.plan_name", "default.plans.tier"],
        },
    )
    assert response.status_code == 200, response.text
    final_query = response.json()["sql"].split("\n\n")[-1]
    assert final_query == (
        "SELECT  t1.user_id,\n"
        "\tt1.event_start_date,\n"
        "\tt1.event_end_date,\n"
        "\tt1.elapsed_secs,\n"
        "\tt1.user_registration_country,\n"
        "\tCOALESCE(t2.plan_name, 'Unknown') AS plan_name,\n"
        "\tCOALESCE(t2.tier, -1) AS tier \n"
        " FROM default_events t1 LEFT OUTER JOIN default_plans t2 "
        "ON t1.user_id = t2.plan_id\n"
    )


@pytest.mark.asyncio
async def test_default_values_apply_when_the_join_is_skipped(
    dimensions_link_client: AsyncClient,
):
    """Asking for the dimension's key reads the fact's foreign key, which still
    falls back to the link's default for its type."""
    await _link_typed_dimension(
        dimensions_link_client,
        {"default_values": {"integer": -1}},
    )
    response = await dimensions_link_client.get(
        "/sql/measures/v3/",
        params={
            "metrics": ["default.elapsed_secs"],
            "dimensions": ["default.plans.plan_id"],
        },
    )
    assert response.status_code == 200, response.text
    final_query = response.json()["grain_groups"][0]["sql"].split("\n\n")[-1]
    assert final_query == (
        "SELECT  COALESCE(t1.user_id, -1) AS plan_id,\n"
        "\tSUM(t1.elapsed_secs) elapsed_secs_sum_88a2603f \n"
        " FROM default_events t1 \n"
        " GROUP BY  COALESCE(t1.user_id, -1)\n"
    )


@pytest.mark.asyncio
async def test_default_values_with_key_and_attribute_group_by_the_same_value(
    dimensions_link_client: AsyncClient,
):
    """The key skips its join while the attribute keeps it, so GROUP BY must
    cover what the key's default wraps."""
    await _link_typed_dimension(
        dimensions_link_client,
        {"default_values": {"integer": -1}},
    )
    response = await dimensions_link_client.get(
        "/sql/measures/v3/",
        params={
            "metrics": ["default.elapsed_secs"],
            "dimensions": ["default.plans.plan_id", "default.plans.plan_name"],
        },
    )
    assert response.status_code == 200, response.text
    final_query = response.json()["grain_groups"][0]["sql"].split("\n\n")[-1]
    assert final_query == (
        "SELECT  COALESCE(COALESCE(t1.user_id, t2.plan_id), -1) AS plan_id,\n"
        "\tt2.plan_name,\n"
        "\tSUM(t1.elapsed_secs) elapsed_secs_sum_88a2603f \n"
        " FROM default_events t1 LEFT OUTER JOIN default_plans t2 "
        "ON t1.user_id = t2.plan_id \n"
        " GROUP BY  COALESCE(COALESCE(t1.user_id, t2.plan_id), -1), t2.plan_name\n"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path",
    ["/sql/default.events/", "/sql/measures/v3/", "/sql/metrics/v3/"],
)
async def test_filters_compare_the_default_a_query_shows(
    dimensions_link_client: AsyncClient,
    path: str,
):
    """A filter on a defaulted column matches the default, and is not pushed
    into the dimension's own query, where it would drop the rows the default
    fills in."""
    await _link_typed_dimension(
        dimensions_link_client,
        {"default_values": {"string": "Unknown"}},
    )
    params: dict[str, Any] = {
        "dimensions": ["default.plans.plan_name"],
        "filters": ["default.plans.plan_name = 'Unknown'"],
    }
    if "events" not in path:
        params["metrics"] = ["default.elapsed_secs"]
    response = await dimensions_link_client.get(path, params=params)
    assert response.status_code == 200, response.text
    body = response.json()
    sql = body.get("sql") or body["grain_groups"][0]["sql"]
    # The dimension's own query is not filtered.
    assert "WHERE  plan_name = 'Unknown'" not in sql
    assert "WHERE  COALESCE(t2.plan_name, 'Unknown') = 'Unknown'" in sql
