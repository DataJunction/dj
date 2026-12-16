"""
Tests for keeping feature branches from starting workflows or backfills.
"""

from unittest import mock

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.database.namespace import NodeNamespace
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.internal.branch_guard import is_branch_node, reject_on_branch
from datajunction_server.internal.materializations import (
    schedule_materialization_jobs,
)


@pytest_asyncio.fixture
async def namespaces(session: AsyncSession) -> None:
    """
    A git root `shared` with default branch `main` and a feature branch.
    """
    session.add(
        NodeNamespace(
            namespace="shared",
            github_repo_path="org/repo",
            default_branch="main",
        ),
    )
    await session.flush()
    session.add_all(
        [
            NodeNamespace(
                namespace="shared.main",
                git_branch="main",
                parent_namespace="shared",
            ),
            NodeNamespace(
                namespace="shared.feat_x",
                git_branch="feat-x",
                parent_namespace="shared",
            ),
            NodeNamespace(namespace="plain"),
        ],
    )
    await session.commit()


@pytest.mark.asyncio
async def test_is_branch_node(session: AsyncSession, namespaces: None):
    """
    Only nodes under a non-default branch count as branch nodes.
    """
    assert await is_branch_node(session, "shared.feat_x.cubes.sales") is True
    assert await is_branch_node(session, "shared.main.cubes.sales") is False
    assert await is_branch_node(session, "plain.sales") is False
    assert await is_branch_node(session, "no_namespace") is False


@pytest.mark.asyncio
async def test_reject_on_branch(session: AsyncSession, namespaces: None):
    """
    A branch node is rejected with a 400; a default-branch node passes.
    """
    await reject_on_branch(session, "shared.main.cubes.sales", "Backfilling")
    with pytest.raises(DJInvalidInputException) as exc_info:
        await reject_on_branch(session, "shared.feat_x.cubes.sales", "Backfilling")
    assert exc_info.value.message == (
        "Backfilling is not allowed on `shared.feat_x.cubes.sales`: "
        "it is on a non-default branch."
    )
    assert exc_info.value.http_status_code == 400


@pytest.mark.asyncio
async def test_schedule_materialization_jobs_skips_branch_nodes():
    """
    A node on a branch gets no call to the query service and no output.
    """
    session = mock.MagicMock()
    session.execute = mock.AsyncMock(
        return_value=mock.MagicMock(
            scalar_one_or_none=mock.MagicMock(
                return_value="shared.feat_x.cubes.sales",
            ),
        ),
    )
    with (
        mock.patch(
            "datajunction_server.internal.branch_guard.is_branch_node",
            new=mock.AsyncMock(return_value=True),
        ),
        mock.patch(
            "datajunction_server.internal.materializations.Materialization.get_by_names",
            new=mock.AsyncMock(),
        ) as get_by_names,
    ):
        result = await schedule_materialization_jobs(
            session,
            node_revision_id=1,
            materialization_names=["druid_cube_v3"],
            query_service_client=mock.MagicMock(),
        )
    assert result == {}
    assert get_by_names.call_args_list == []
