"""
Unit tests for DeploymentOrchestrator
"""

from datetime import UTC, date
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from uuid import uuid4

import pytest
from sqlalchemy import select

from datajunction_server.database.availabilitystate import AvailabilityState
from datajunction_server.database.backfill import Backfill
from datajunction_server.database.catalog import Catalog
from datajunction_server.database.column import Column
from datajunction_server.database.dimensionlink import (
    JoinCardinality,
    JoinType,
)
from datajunction_server.database.materialization import Materialization
from datajunction_server.database.namespace import NodeNamespace
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.partition import Partition
from datajunction_server.database.rbac import Role, RoleAssignment, RoleScope
from datajunction_server.database.tag import Tag
from datajunction_server.database.user import OAuthProvider, User
from datajunction_server.errors import (
    DJAuthorizationException,
    DJError,
    DJInvalidDeploymentConfig,
    DJInvalidInputException,
    ErrorCode,
)
from datajunction_server.internal.access.authorization import (
    AuthContext,
    RBACAuthorizationService,
)
from datajunction_server.internal.deployment.fingerprints import (
    SemanticFingerprintGraph,
)
from datajunction_server.internal.deployment.orchestrator import (
    DeploymentOrchestrator,
    DeploymentPlan,
    DeploymentTimer,
    ResourceRegistry,
    column_changed,
    tag_needs_update,
)
from datajunction_server.internal.deployment.utils import DeploymentContext
from datajunction_server.internal.deployment.validation import (
    CubeValidationData,
    NodeValidationResult,
)
from datajunction_server.internal.nodes import copy_nodes_to_namespace
from datajunction_server.internal.materializations import (
    CoverageBackfill,
    CubeMaterializationSwap,
    CubeMaterializationSwapOutcome,
    coverage_backfill,
    record_backfill,
)
from datajunction_server.models.deployment import (
    ChangeTier,
    ColumnSpec,
    CubeSpec,
    DeploymentResult,
    DeploymentSpec,
    DimensionJoinLinkSpec,
    DimensionReferenceLinkSpec,
    HierarchyLevelSpec,
    HierarchySpec,
    MaterializationSpec,
    MetricSpec,
    PartitionSpec,
    PartitionType,
    SourceSpec,
    TagSpec,
    TransformSpec,
)
from datajunction_server.models.access import ResourceAction, ResourceType
from datajunction_server.models.dimensionlink import JoinLinkInput
from datajunction_server.models.history import ActivityType
from datajunction_server.models.node import MetricUnit, NodeStatus
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.partition import Granularity
from datajunction_server.models.semantic_fingerprint import SemanticFingerprint
from datajunction_server.sql.parsing.types import StringType
from tests.authz import VALIDATOR_AUTH_SERVICE


@pytest.fixture
def mock_deployment_context(current_user: User):
    """Mock DeploymentContext with sensible defaults"""
    context = Mock()
    context.current_user = current_user
    context.request = Mock()
    context.query_service_client = Mock()
    context.background_tasks = Mock()
    context.save_history = AsyncMock()
    context.cache = Mock()
    return context


def test_deployment_timer_logs_unaccounted_overhead(monkeypatch, caplog):
    """
    Deployment timing summary includes unaccounted overhead when it is meaningful.
    """
    timer = DeploymentTimer()
    timer.record("validate", 10, "1 node")
    monkeypatch.setattr(
        "datajunction_server.internal.deployment.orchestrator.time.perf_counter",
        lambda: timer._start + 0.2,
    )

    with caplog.at_level(
        "INFO",
        logger="datajunction_server.internal.deployment.orchestrator",
    ):
        timer.log_summary("default", "deployment-1")

    assert "(unaccounted overhead)" in caplog.text


@pytest.fixture
def sample_deployment_spec():
    """Sample deployment specification for testing"""
    return DeploymentSpec(
        namespace="test",
        nodes=[
            SourceSpec(
                name="source_node",
                display_name="Test Source",
                table="table",
                catalog="catalog",
                schema="schema",
                columns=[],
                owners=["admin"],
                tags=["example"],
            ),
            TransformSpec(
                name="transform_node",
                display_name="Test Transform",
                query="SELECT * FROM source_node",
                owners=["you"],
            ),
            MetricSpec(
                name="metric_node",
                display_name="Test Metric",
                query="SELECT COUNT(*) FROM transform_node",
                owners=["me"],
            ),
        ],
        tags=[
            TagSpec(
                name="example",
                display_name="Example Tag",
                description="An example tag",
            ),
        ],
    )


@pytest.fixture
def orchestrator(
    sample_deployment_spec,
    session,
    current_user,
    mock_deployment_context,
):
    """Create DeploymentOrchestrator instance for testing"""
    mock_context = MagicMock(spec=DeploymentContext)
    mock_context.current_user = current_user
    return DeploymentOrchestrator(
        deployment_spec=sample_deployment_spec,
        deployment_id="test-deployment-123",
        session=session,
        context=mock_context,
    )


@pytest.fixture
def mock_registry():
    """Mock ResourceRegistry with sample data"""
    registry = ResourceRegistry()

    # Add sample tags
    registry.add_tags(
        {
            "analytics": Mock(spec=Tag, name="analytics", id=1),
            "production": Mock(spec=Tag, name="production", id=2),
        },
    )

    # Add sample users/owners
    registry.add_owners(
        {
            "admin": Mock(spec=User, username="admin", id=1),
            "analyst": Mock(spec=User, username="analyst", id=2),
        },
    )

    # Add sample catalogs
    registry.add_catalogs(
        {
            "catalog": Mock(spec=Catalog, name="catalog", id=1),
        },
    )

    return registry


class TestGuardAgainstAccidentalWipe:
    """Regression for issue #2301: an empty deployment spec must not silently
    soft-delete an entire namespace.

    A ``dj push`` against a non-existent/mistyped directory resolves to zero
    node files, which the diff would otherwise interpret as "delete every node
    in the namespace". The guard refuses that unless ``allow_empty`` is set.
    """

    @staticmethod
    def _make_orchestrator(
        session,
        current_user,
        *,
        nodes,
        hierarchies=None,
        tags=None,
        allow_empty=False,
    ):
        spec = DeploymentSpec(
            namespace="test",
            nodes=nodes,
            hierarchies=hierarchies or [],
            tags=tags or [],
            allow_empty=allow_empty,
        )
        mock_context = MagicMock(spec=DeploymentContext)
        mock_context.current_user = current_user
        return DeploymentOrchestrator(
            deployment_spec=spec,
            deployment_id="test-wipe-guard",
            session=session,
            context=mock_context,
        )

    @staticmethod
    def _plan_deleting(count):
        """A stand-in plan that would delete ``count`` nodes."""
        return SimpleNamespace(
            to_delete=[
                SimpleNamespace(rendered_name=f"test.node_{i}") for i in range(count)
            ],
        )

    def test_allow_empty_bypasses_guard(self, session, current_user):
        """allow_empty=True opts into deleting a namespace from an empty spec."""
        orchestrator = self._make_orchestrator(
            session,
            current_user,
            nodes=[],
            allow_empty=True,
        )
        # Would delete 3 nodes, but the caller opted in -> no raise.
        orchestrator._guard_against_accidental_wipe(self._plan_deleting(3))

    def test_non_empty_spec_bypasses_guard(self, orchestrator):
        """A spec with nodes -> deletions are a genuine diff, never guarded."""
        orchestrator._guard_against_accidental_wipe(self._plan_deleting(3))

    def test_hierarchy_only_spec_bypasses_guard(self, session, current_user):
        """A spec carrying a hierarchy (but no nodes) is intentional content,
        not an accidental empty push -- e.g. a sync-from-git push of a hierarchy.
        It must not be guarded even though it would delete nodes.
        """
        orchestrator = self._make_orchestrator(
            session,
            current_user,
            nodes=[],
            hierarchies=[
                HierarchySpec(
                    name="h",
                    levels=[
                        HierarchyLevelSpec(name="l1", dimension_node="test.d"),
                        HierarchyLevelSpec(name="l2", dimension_node="test.d"),
                    ],
                ),
            ],
        )
        orchestrator._guard_against_accidental_wipe(self._plan_deleting(3))

    def test_tag_only_spec_bypasses_guard(self, session, current_user):
        """A spec carrying only tags (no nodes) is intentional content too."""
        orchestrator = self._make_orchestrator(
            session,
            current_user,
            nodes=[],
            tags=[TagSpec(name="t", display_name="T")],
        )
        orchestrator._guard_against_accidental_wipe(self._plan_deleting(3))

    def test_empty_spec_no_deletions_is_ok(self, session, current_user):
        """An empty spec that deletes nothing is harmless."""
        orchestrator = self._make_orchestrator(session, current_user, nodes=[])
        orchestrator._guard_against_accidental_wipe(self._plan_deleting(0))

    def test_empty_spec_refuses_wipe(self, session, current_user):
        """Empty spec + pending deletions -> refused, with a listing preview."""
        orchestrator = self._make_orchestrator(session, current_user, nodes=[])
        with pytest.raises(
            DJInvalidDeploymentConfig,
            match=r"contains no nodes.*soft-delete 2 existing node\(s\)",
        ) as exc:
            orchestrator._guard_against_accidental_wipe(self._plan_deleting(2))
        # 2 <= 5 deletions -> no truncation ellipsis
        assert "…" not in exc.value.message

    def test_empty_spec_refuses_wipe_truncates_preview(self, session, current_user):
        """More than 5 pending deletions -> preview is truncated with an ellipsis."""
        orchestrator = self._make_orchestrator(session, current_user, nodes=[])
        with pytest.raises(DJInvalidDeploymentConfig) as exc:
            orchestrator._guard_against_accidental_wipe(self._plan_deleting(7))
        assert "soft-delete 7 existing node(s)" in exc.value.message
        assert "…" in exc.value.message


class TestResourceSetup:
    """Test resource setup methods"""

    @pytest.mark.asyncio
    async def test_setup_deployment_resources_success(self, orchestrator):
        """Test successful deployment resource setup"""
        await orchestrator._setup_deployment_resources()
        assert orchestrator.registry.tags.keys() == {"example"}
        assert orchestrator.registry.owners.keys() == {"you", "me", "admin"}
        assert orchestrator.registry.attributes.keys() == {
            "primary_key",
            "dimension",
            "hidden",
        }

    @pytest.mark.asyncio
    async def test_validate_deployment_resources_with_errors(self, orchestrator):
        """Test validation fails when errors exist"""

        # Add some errors to orchestrator
        orchestrator.errors.append(
            DJError(code=ErrorCode.TAG_NOT_FOUND, message="Tag 'missing' not found"),
        )

        # Should raise DJInvalidDeploymentConfig
        with pytest.raises(DJInvalidDeploymentConfig) as exc_info:
            await orchestrator._validate_deployment_resources()

        assert "Invalid deployment configuration" in str(exc_info.value)


class TestDeploymentPlanning:
    """Test deployment planning methods"""

    @pytest.mark.asyncio
    async def test_find_namespaces_to_create(self, session, current_user):
        """
        Test _find_namespaces_to_create with various node namespaces
        """
        deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[
                # Valid node since the namespace prefix will be added
                SourceSpec(
                    name="simple_node",
                    display_name="Simple Node",
                    catalog="catalog",
                    schema="schema",
                    table="table1",
                ),
                # Node not under deployment namespace - should add error
                SourceSpec(
                    name="other_team.${prefix}marketing.campaigns",
                    display_name="Marketing Node",
                    catalog="catalog",
                    schema="schema",
                    table="table2",
                ),
                # Valid node under deployment namespace - should work normally
                SourceSpec(
                    name="${prefix}random.users.active_users",
                    display_name="Active Users",
                    catalog="catalog",
                    schema="schema",
                    table="table3",
                ),
            ],
            tags=[],
        )

        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        result_namespaces = await orchestrator._find_namespaces_to_create()

        # Verify that invalid nodes are skipped
        namespace_strings = {ns for ns in result_namespaces}
        assert namespace_strings == {
            "some.namespace",
            "some.namespace.random",
            "some.namespace.random.users",
        }

        # Verify error added for invalid namespace
        assert len(orchestrator.errors) == 1
        error = orchestrator.errors[0]

        assert error.code == ErrorCode.INVALID_NAMESPACE
        assert "other_team.some.namespace.marketing.campaigns" in error.message
        assert "is not under deployment namespace 'some.namespace'" in error.message
        assert error.context == "namespace validation"

    @pytest.mark.asyncio
    async def test_setup_tags_missing(self, session, current_user):
        """
        Test running _setup_tags with missing tags
        """
        # Pre-create one tag in the database
        session.add_all(
            [
                Tag(
                    name="updated_existing_tag",
                    tag_type="system",
                    display_name="Existing Tag",
                    description="Existing tag description",
                    created_by_id=current_user.id,
                ),
                Tag(
                    name="not_updated_tag",
                    tag_type="system",
                    display_name="Another Tag",
                    description="Another tag",
                    created_by_id=current_user.id,
                ),
            ],
        )
        await session.commit()

        deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[
                SourceSpec(
                    name="simple_node",
                    display_name="Simple Node",
                    catalog="catalog",
                    schema="schema",
                    table="table1",
                    tags=["updated_existing_tag", "missing_tag"],
                ),
            ],
            tags=[
                TagSpec(
                    name="new_tag",
                    display_name="New Tag",
                    description="A new tag",
                ),
                TagSpec(
                    name="updated_existing_tag",
                    display_name="Existing Tag",
                    description="An existing tag",
                ),
                TagSpec(
                    name="not_updated_tag",
                    display_name="Another Tag",
                    description="Another tag",
                    tag_type="system",
                ),
            ],
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        result_tags = await orchestrator._setup_tags()
        assert result_tags.keys() == {
            "updated_existing_tag",
            "not_updated_tag",
            "new_tag",
        }
        assert len(orchestrator.errors) == 1
        error = orchestrator.errors[0]
        assert error.code == ErrorCode.TAG_NOT_FOUND
        assert "Tags used by nodes but not defined: missing_tag" in error.message

    @pytest.mark.asyncio
    async def test_setup_tags_valid(self, session, current_user):
        """
        Test _setup_tags with all valid tags
        """
        valid_deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[
                SourceSpec(
                    name="simple_node",
                    display_name="Simple Node",
                    catalog="catalog",
                    schema="schema",
                    table="table1",
                    tags=["new_tag"],
                ),
            ],
            tags=[
                TagSpec(
                    name="new_tag",
                    display_name="New Tag",
                    description="A new tag",
                ),
            ],
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=valid_deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        result_tags = await orchestrator._setup_tags()
        assert result_tags.keys() == {"new_tag"}
        assert len(orchestrator.errors) == 0

    @pytest.mark.asyncio
    async def test_setup_tags_metadata_is_declarative(
        self,
        session,
        current_user,
    ):
        """
        tag_metadata declared in the deployment spec must be written on the
        create path and on the update path. A deployment is declarative: the
        spec is the source of truth, so the declared bag replaces whatever is
        stored — keys dropped from the spec (or written out-of-band by someone
        else) are removed, and an omitted bag clears the metadata entirely.
        """
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()

        def make_orchestrator(tag_metadata):
            return DeploymentOrchestrator(
                deployment_spec=DeploymentSpec(
                    namespace="some.namespace",
                    nodes=[],
                    tags=[
                        TagSpec(
                            name="inventory",
                            display_name="Inventory",
                            description="Inventory tag",
                            tag_type="group",
                            tag_metadata=tag_metadata,
                        ),
                    ],
                ),
                deployment_id="test-deployment",
                session=session,
                context=context,
            )

        # Create path
        result_tags = await make_orchestrator(
            {"order": 1, "display": {"color": "blue"}},
        )._setup_tags()
        assert result_tags["inventory"].tag_metadata == {
            "order": 1,
            "display": {"color": "blue"},
        }

        # A key is added out-of-band (e.g. via PATCH /tags), so the stored bag
        # no longer matches the spec
        result_tags["inventory"].tag_metadata = {
            "order": 1,
            "display": {"color": "blue"},
            "added_out_of_band": {"foo": "bar"},
        }
        session.add(result_tags["inventory"])
        await session.commit()

        # Update path: the spec replaces the stored bag wholesale, so the
        # out-of-band key is dropped and nested contents are replaced, not merged
        orchestrator = make_orchestrator({"order": 2, "display": {"icon": "box"}})
        assert (
            tag_needs_update(
                result_tags["inventory"],
                orchestrator.deployment_spec.tags[0],
            )
            is True
        )
        result_tags = await orchestrator._setup_tags()
        assert result_tags["inventory"].tag_metadata == {
            "order": 2,
            "display": {"icon": "box"},
        }

        # Redeploying the same metadata is not a change
        assert (
            tag_needs_update(
                result_tags["inventory"],
                make_orchestrator(
                    {"order": 2, "display": {"icon": "box"}},
                ).deployment_spec.tags[0],
            )
            is False
        )

        # Dropping a key from the spec removes it from the server
        result_tags = await make_orchestrator({"order": 3})._setup_tags()
        assert result_tags["inventory"].tag_metadata == {"order": 3}

        # A spec without tag_metadata clears the bag
        orchestrator = make_orchestrator(None)
        assert (
            tag_needs_update(
                result_tags["inventory"],
                orchestrator.deployment_spec.tags[0],
            )
            is True
        )
        result_tags = await orchestrator._setup_tags()
        assert result_tags["inventory"].tag_metadata == {}

        # ...and an already-empty bag with an omitted spec value is not a change
        assert (
            tag_needs_update(
                result_tags["inventory"],
                make_orchestrator(None).deployment_spec.tags[0],
            )
            is False
        )

    @pytest.mark.asyncio
    async def test_setup_owners_missing(self, session, current_user):
        """
        Test _setup_owners with missing owners
        """
        valid_deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[
                SourceSpec(
                    name="simple_node",
                    display_name="Simple Node",
                    catalog="catalog",
                    schema="schema",
                    table="table1",
                    owners=["new_owner"],
                ),
            ],
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=valid_deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        result_owners = await orchestrator._setup_owners()
        assert result_owners.keys() == {"new_owner"}
        assert len(orchestrator.errors) == 0

    @pytest.mark.asyncio
    async def test_setup_owners_valid(self, session, current_user):
        """
        Test setup owners with existing owners
        """
        session.add(
            User(
                username="new_owner",
                email="new_owner@example.com",
                oauth_provider=OAuthProvider.BASIC,
            ),
        )
        await session.commit()
        deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[
                SourceSpec(
                    name="simple_node",
                    display_name="Simple Node",
                    catalog="catalog",
                    schema="schema",
                    table="table1",
                    owners=["new_owner"],
                ),
            ],
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        result_owners = await orchestrator._setup_owners()
        assert result_owners.keys() == {"new_owner"}
        assert len(orchestrator.errors) == 0

    @pytest.mark.asyncio
    async def test_setup_catalogs_returns_all_db_catalogs(self, session, current_user):
        """
        _setup_catalogs should return ALL catalogs in the DB, not only those
        explicitly referenced by the deployment spec.  Catalogs outside the spec
        are needed so the registry has full catalog context for nodes that
        indirectly depend on them (e.g. transforms referencing pre-existing sources).
        """
        # Two catalogs in the DB; only one is mentioned in the spec
        catalog_in_spec = Catalog(name="spec_catalog")
        catalog_not_in_spec = Catalog(name="other_catalog")
        session.add_all([catalog_in_spec, catalog_not_in_spec])
        await session.commit()

        deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[
                SourceSpec(
                    name="simple_node",
                    display_name="Simple Node",
                    catalog="spec_catalog",
                    schema="schema",
                    table="table1",
                ),
            ],
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        result_catalogs = await orchestrator._setup_catalogs()

        # Both catalogs are returned even though only one was in the spec
        assert set(result_catalogs.keys()) >= {"spec_catalog", "other_catalog"}
        assert len(orchestrator.errors) == 0

    @pytest.mark.asyncio
    async def test_setup_catalogs_missing(self, session, current_user):
        """
        Test setup catalogs with missing catalogs
        """
        deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[
                SourceSpec(
                    name="simple_node",
                    display_name="Simple Node",
                    catalog="catalog",
                    schema="schema",
                    table="table1",
                ),
            ],
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        result_catalogs = await orchestrator._setup_catalogs()
        # The missing spec catalog is not in the returned map but all other DB
        # catalogs are still returned (new behavior: always return full catalog map)
        assert "catalog" not in result_catalogs
        assert len(orchestrator.errors) == 1

    @pytest.mark.asyncio
    async def test_setup_catalogs_validates_missing_server_default_catalog(
        self,
        session,
        current_user,
    ):
        """
        _setup_catalogs should report an error when the server-configured
        default_catalog_name refers to a catalog that doesn't exist in the DB.
        """
        from unittest.mock import patch

        deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[],
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        with patch(
            "datajunction_server.internal.deployment.orchestrator.get_settings",
        ) as mock_settings:
            mock_settings.return_value.seed_setup.default_catalog_name = (
                "nonexistent_catalog"
            )
            result_catalogs = await orchestrator._setup_catalogs()
        assert "nonexistent_catalog" not in result_catalogs
        assert len(orchestrator.errors) == 1
        assert "nonexistent_catalog" in orchestrator.errors[0].message

    @pytest.mark.asyncio
    async def test_setup_catalogs_validates_missing_spec_default_catalog(
        self,
        session,
        current_user,
    ):
        """
        _setup_catalogs should report an error when the deployment spec's
        default_catalog refers to a catalog that doesn't exist in the DB.
        """
        from unittest.mock import patch

        deployment_spec = DeploymentSpec(
            namespace="some.namespace",
            nodes=[],
            default_catalog="nonexistent_spec_catalog",
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=deployment_spec,
            deployment_id="test-deployment",
            session=session,
            context=context,
        )
        with patch(
            "datajunction_server.internal.deployment.orchestrator.get_settings",
        ) as mock_settings:
            mock_settings.return_value.seed_setup.default_catalog_name = None
            result_catalogs = await orchestrator._setup_catalogs()
        assert "nonexistent_spec_catalog" not in result_catalogs
        assert len(orchestrator.errors) == 1
        assert "nonexistent_spec_catalog" in orchestrator.errors[0].message

    def test_filter_nodes_to_deploy_without_force(
        self,
        orchestrator,
        sample_deployment_spec,
    ):
        """Unchanged nodes go to to_skip when force=False (default)."""
        # Build an existing_nodes_map where every node matches the spec exactly
        existing_specs = {
            node.rendered_name: node for node in sample_deployment_spec.nodes
        }
        to_deploy, to_skip, to_delete = orchestrator.filter_nodes_to_deploy(
            existing_specs,
        )
        assert to_deploy == []
        assert len(to_skip) == len(sample_deployment_spec.nodes)
        assert to_delete == []

    def test_filter_nodes_records_revalidation_only(
        self,
        orchestrator,
        sample_deployment_spec,
    ):
        """An unchanged node that is stuck INVALID is queued for revalidation."""
        existing_specs = {
            node.rendered_name: node for node in sample_deployment_spec.nodes
        }
        stuck = sample_deployment_spec.nodes[1]
        orchestrator.registry.add_nodes(
            {
                stuck.rendered_name: SimpleNamespace(
                    current=SimpleNamespace(
                        status=NodeStatus.INVALID,
                        parents=[],
                    ),
                ),
            },
        )
        to_deploy, to_skip, _ = orchestrator.filter_nodes_to_deploy(existing_specs)
        assert to_deploy == [stuck]
        assert orchestrator._revalidation_only == {stuck.rendered_name}
        assert [spec.rendered_name for spec in to_skip] == [
            spec.rendered_name
            for spec in sample_deployment_spec.nodes
            if spec is not stuck
        ]

    def test_filter_nodes_uses_normalized_query_and_source_columns(self):
        incoming = [
            TransformSpec(name="transform", query=" SELECT id\nFROM source "),
            SourceSpec(
                name="source",
                catalog="catalog",
                schema_="schema",
                table="table",
                columns=None,
            ),
        ]
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="test", nodes=incoming),
            deployment_id="normalized-filter",
            session=MagicMock(),
            context=MagicMock(),
        )
        existing = {
            "test.transform": TransformSpec(
                name="transform",
                namespace="test",
                query="SELECT id FROM source",
            ),
            "test.source": SourceSpec(
                name="source",
                namespace="test",
                catalog="catalog",
                schema_="schema",
                table="table",
                columns=[ColumnSpec(name="id", type="bigint")],
            ),
        }

        to_deploy, to_skip, _ = orchestrator.filter_nodes_to_deploy(existing)
        assert to_deploy == []
        assert to_skip == incoming

        incoming[1].columns = [ColumnSpec(name="id", type="string")]
        to_deploy, _, _ = orchestrator.filter_nodes_to_deploy(existing)
        assert to_deploy == [incoming[1]]

    def test_filter_nodes_redeploys_cube_when_only_a_column_description_changes(
        self,
    ):
        incoming = CubeSpec(
            name="cube",
            metrics=["test.revenue"],
            dimensions=["test.date.dateint"],
            columns=[
                ColumnSpec(name="test.revenue", description="Total revenue."),
            ],
        )
        existing = CubeSpec(
            name="cube",
            namespace="test",
            metrics=["test.revenue"],
            dimensions=["test.date.dateint"],
            columns=[ColumnSpec(name="test.revenue")],
        )
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="test", nodes=[incoming]),
            deployment_id="cube-description-filter",
            session=MagicMock(),
            context=MagicMock(),
        )

        to_deploy, to_skip, _ = orchestrator.filter_nodes_to_deploy(
            {"test.cube": existing},
        )
        assert to_deploy == [incoming]
        assert to_skip == []

        changed_fields, reordered_fields = existing.semantic_diff(incoming)
        assert changed_fields == ["column_descriptions"]
        assert reordered_fields == []
        assert CubeSpec.change_tier(changed_fields) == ChangeTier.MINOR

    def test_filter_nodes_to_deploy_with_force(
        self,
        session,
        current_user,
        sample_deployment_spec,
    ):
        """With force=True, unchanged nodes are moved to to_update instead of to_skip."""
        force_spec = DeploymentSpec(
            namespace=sample_deployment_spec.namespace,
            nodes=sample_deployment_spec.nodes,
            tags=sample_deployment_spec.tags,
            force=True,
        )
        context = MagicMock(autospec=DeploymentContext)
        context.current_user = current_user
        context.save_history = AsyncMock()
        orchestrator = DeploymentOrchestrator(
            deployment_spec=force_spec,
            deployment_id="force-deployment",
            session=session,
            context=context,
        )
        existing_specs = {
            node.rendered_name: node for node in sample_deployment_spec.nodes
        }
        to_deploy, to_skip, to_delete = orchestrator.filter_nodes_to_deploy(
            existing_specs,
        )
        # All existing nodes should be re-deployed, none skipped
        assert len(to_deploy) == len(sample_deployment_spec.nodes)
        assert to_skip == []
        assert to_delete == []

    def test_filter_nodes_to_deploy_with_force_nodes(
        self,
        sample_deployment_spec,
    ):
        """`force_nodes` re-deploys only the named nodes; the rest stay skipped."""
        forced = sample_deployment_spec.nodes[1]
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(
                namespace=sample_deployment_spec.namespace,
                nodes=sample_deployment_spec.nodes,
                tags=sample_deployment_spec.tags,
                force_nodes=[forced.rendered_name],
            ),
            deployment_id="scoped-force-deployment",
            session=MagicMock(),
            context=MagicMock(),
        )
        existing_specs = {
            node.rendered_name: node for node in sample_deployment_spec.nodes
        }
        to_deploy, to_skip, to_delete = orchestrator.filter_nodes_to_deploy(
            existing_specs,
        )
        assert to_deploy == [forced]
        assert [spec.rendered_name for spec in to_skip] == [
            spec.rendered_name
            for spec in sample_deployment_spec.nodes
            if spec is not forced
        ]
        assert to_delete == []

    def test_filter_nodes_to_deploy_rejects_unknown_force_nodes(
        self,
        sample_deployment_spec,
    ):
        """A `force_nodes` name that matches nothing is an error, not a silent no-op."""
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(
                namespace=sample_deployment_spec.namespace,
                nodes=sample_deployment_spec.nodes,
                tags=sample_deployment_spec.tags,
                force_nodes=["test.no_such_node"],
            ),
            deployment_id="unknown-force-node",
            session=MagicMock(),
            context=MagicMock(),
        )
        existing_specs = {
            node.rendered_name: node for node in sample_deployment_spec.nodes
        }
        with pytest.raises(DJInvalidInputException, match="test.no_such_node"):
            orchestrator.filter_nodes_to_deploy(existing_specs)


class TestOrchestrationFlow:
    """Test end-to-end orchestration flow"""

    @pytest.mark.asyncio
    async def test_execute_full_deployment_success(self, orchestrator):
        """Test successful end-to-end deployment execution"""

        with (
            patch.object(orchestrator, "_setup_deployment_resources") as mock_setup,
            patch.object(
                orchestrator,
                "_validate_deployment_resources",
            ) as mock_validate_resources,
            patch.object(orchestrator, "_create_deployment_plan") as mock_create_plan,
            patch.object(
                orchestrator,
                "_execute_deployment_plan",
                return_value=[],
            ) as mock_execute_plan,
        ):
            # Configure deployment plan
            mock_plan = Mock(spec=DeploymentPlan)
            mock_plan.is_empty.return_value = False
            mock_plan.to_deploy = []
            mock_plan.to_delete = []
            mock_plan.to_delete_namespaces = []
            mock_plan.existing_specs = {}
            mock_create_plan.return_value = (mock_plan, [])

            # Execute
            await orchestrator.execute()

            # Verify all phases were called in order
            mock_setup.assert_called_once()
            mock_validate_resources.assert_called_once()
            mock_create_plan.assert_called_once()
            mock_execute_plan.assert_called_once_with(mock_plan)

    @pytest.mark.asyncio
    async def test_execute_empty_deployment(self, orchestrator):
        """Test execution with empty deployment (no changes)"""

        with (
            patch.object(orchestrator, "_setup_deployment_resources"),
            patch.object(orchestrator, "_validate_deployment_resources"),
            patch.object(orchestrator, "_create_deployment_plan") as mock_create_plan,
            patch.object(orchestrator, "_handle_no_changes") as mock_handle_no_changes,
        ):
            # Configure empty deployment plan
            mock_plan = Mock(spec=DeploymentPlan)
            mock_plan.is_empty.return_value = True
            mock_plan.to_deploy = []
            mock_plan.to_delete = []
            mock_plan.to_delete_namespaces = []
            mock_plan.existing_specs = {}
            mock_plan.deletable_specs = []
            mock_create_plan.return_value = (mock_plan, [])

            mock_handle_no_changes.return_value = []

            # Execute
            await orchestrator.execute()

            # Should handle no changes
            mock_handle_no_changes.assert_called_once()

    @pytest.mark.asyncio
    async def test_execute_with_validation_errors(self, orchestrator):
        """Test execution when validation errors exist"""

        with (
            patch.object(orchestrator, "_setup_deployment_resources"),
            patch.object(
                orchestrator,
                "_validate_deployment_resources",
            ) as mock_validate,
        ):
            # Configure validation to raise error
            mock_validate.side_effect = DJInvalidDeploymentConfig(
                message="Invalid config",
                errors=[],
                warnings=[],
            )

            # Should raise DJInvalidDeploymentConfig
            with pytest.raises(DJInvalidDeploymentConfig):
                await orchestrator.execute()


def _prune_session(mocker, *governed_namespaces, extra_results=()):
    session = mocker.MagicMock()
    session.get_bind.return_value.dialect.name = "sqlite"
    results = []
    for namespaces in governed_namespaces:
        result = mocker.MagicMock()
        result.scalars.return_value.all.return_value = namespaces
        results.append(result)
    results.extend(extra_results)
    session.execute = AsyncMock(side_effect=results)
    return session


def _prune_orchestrator(mocker, session, namespace, actions, *, governed):
    scopes = [
        RoleScope(
            action=action,
            scope_type=ResourceType.NAMESPACE,
            scope_value=namespace,
        )
        for action in actions
    ]
    auth_context = AuthContext(
        user_id=1,
        username="deploy-user",
        oauth_provider="basic",
        role_assignments=[RoleAssignment(role=Role(scopes=scopes))],
        governed_boundaries=(namespace,) if governed else (),
    )
    mocker.patch.object(
        AuthContext,
        "from_user",
        new=AsyncMock(return_value=auth_context),
    )
    mocker.patch(VALIDATOR_AUTH_SERVICE, lambda: RBACAuthorizationService())
    return DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace=namespace),
        deployment_id="prune-test",
        session=session,
        context=SimpleNamespace(current_user=Mock(spec=User)),
    )


class TestDeploymentNamespacePruningAuthorization:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("governed", "manage", "allowed"),
        [(True, False, False), (True, True, True), (False, False, True)],
    )
    async def test_plan_authorization_for_pruned_namespace(
        self,
        mocker,
        governed,
        manage,
        allowed,
    ):
        namespace = "team.metrics"
        count_result = mocker.MagicMock()
        count_result.scalar.return_value = 0
        boundaries = [namespace] if governed else []
        session = _prune_session(
            mocker,
            boundaries,
            boundaries,
            extra_results=[count_result],
        )
        session.delete = AsyncMock()
        session.flush = AsyncMock()
        orchestrator = _prune_orchestrator(
            mocker,
            session,
            namespace,
            [ResourceAction.DELETE, ResourceAction.MANAGE]
            if manage
            else [ResourceAction.DELETE],
            governed=governed,
        )
        namespace_row = NodeNamespace(
            namespace=namespace,
            is_governed_boundary=governed,
        )
        mocker.patch(
            "datajunction_server.internal.deployment.orchestrator.get_node_namespace",
            new_callable=AsyncMock,
            return_value=namespace_row,
        )
        plan = SimpleNamespace(
            to_deploy=[],
            to_delete=[],
            to_delete_namespaces=[namespace],
        )

        if allowed:
            await orchestrator._authorize_deployment_plan(plan)
            results = await orchestrator._delete_namespaces([namespace])
            assert results[0].status == DeploymentResult.Status.SUCCESS
            session.delete.assert_awaited_once_with(namespace_row)
        else:
            with pytest.raises(DJAuthorizationException):
                await orchestrator._authorize_deployment_plan(plan)

    @pytest.mark.asyncio
    async def test_namespace_delete_rechecks_current_boundary_before_removal(
        self,
        mocker,
    ):
        namespace = "team.metrics"
        session = _prune_session(mocker, [], [namespace])
        orchestrator = _prune_orchestrator(
            mocker,
            session,
            namespace,
            [ResourceAction.DELETE],
            governed=False,
        )
        plan = SimpleNamespace(
            to_deploy=[],
            to_delete=[],
            to_delete_namespaces=[namespace],
        )
        await orchestrator._authorize_deployment_plan(plan)

        with pytest.raises(DJAuthorizationException):
            await orchestrator._delete_namespaces([namespace])

        assert session.execute.await_count == 2
        session.delete.assert_not_called()


class TestColumnChanged:
    """Test suite for column_changed function"""

    def test_column_unchanged_identical_fields(self):
        """Test when column has no changes"""
        from datajunction_server.database.column import Column

        # Test mismatch description
        existing_col = Column(
            name="test_col",
            display_name="Test Column",
            description="A test column",
            type="int",
        )
        desired_spec = ColumnSpec(
            name="test_col",
            type="int",
            display_name="Test Column",
            description="A test column11",
            attributes=["dimension"],
        )
        result = column_changed(desired_spec, existing_col)
        assert result is True

        # Test mismatch partition
        existing_col = Column(
            name="test_col",
            display_name="Test Column",
            description="A test column",
            type="int",
        )
        desired_spec = ColumnSpec(
            name="test_col",
            type="int",
            display_name="Test Column",
            description="A test column",
            partition=PartitionSpec(type=PartitionType.TEMPORAL),
        )
        result = column_changed(desired_spec, existing_col)
        assert result is True

        # Test mismatch attributes
        existing_col = Column(
            name="test_col",
            display_name="Test Column",
            description="A test column",
            type="int",
        )
        desired_spec = ColumnSpec(
            name="test_col",
            type="int",
            display_name="Test Column",
            description="A test column",
            attributes=["dimension"],
        )
        result = column_changed(desired_spec, existing_col)
        assert result is True

        # Test match
        existing_col = Column(
            name="test_col",
            display_name="Test Column",
            description="A test column",
            type="int",
        )
        desired_spec = ColumnSpec(
            name="test_col",
            display_name="Test Column",
            description="A test column",
            type="int",
        )
        result = column_changed(desired_spec, existing_col)
        assert result is False


class TestCubeDeployment:
    """Test suite for cube deployment functionality"""

    @pytest.fixture
    def sample_cube_specs(self):
        """Sample cube specifications for testing"""
        return [
            CubeSpec(
                name="test_cube_1",
                node_type="cube",
                metrics=["metric1", "metric2"],
                dimensions=["dim1.attr1", "dim2.attr2"],
                namespace="test",
            ),
            CubeSpec(
                name="test_cube_2",
                node_type="cube",
                metrics=["metric2", "metric3"],
                dimensions=["dim1.attr1", "dim3.attr3"],
                namespace="test",
            ),
        ]

    @pytest.fixture
    def cube_deployment_plan(self, sample_cube_specs):
        """Deployment plan with cube specs"""
        return DeploymentPlan(
            to_deploy=sample_cube_specs,
            to_delete=[],
            to_skip=[],
            existing_specs={},
            node_graph={},
            external_deps=set(),
        )

    @pytest.mark.asyncio
    async def test_deploy_cubes_filters_non_cubes(self, orchestrator):
        """Test that _deploy_cubes only processes CubeSpec nodes"""
        plan = DeploymentPlan(
            to_deploy=[
                MetricSpec(name="metric1", node_type="metric", query="SELECT 1"),
                # No cube specs
            ],
            to_delete=[],
            to_skip=[],
            existing_specs={},
            node_graph={},
            external_deps=set(),
        )

        result = await orchestrator._deploy_cubes(plan)

        assert result == []

    @pytest.mark.asyncio
    async def test_bulk_validate_cubes_all_valid(
        self,
        orchestrator,
        sample_cube_specs,
    ):
        """Test bulk validation with all dependencies available"""
        result = await orchestrator._bulk_validate_cubes(sample_cube_specs)

        # Verify all cubes are processed (valid or invalid depending on implementation)
        assert len(result) == 2

    @pytest.mark.asyncio
    async def test_bulk_validate_cubes_missing_dependencies(
        self,
        orchestrator,
        sample_cube_specs,
    ):
        """Test bulk validation with missing dependencies"""
        result = await orchestrator._bulk_validate_cubes(sample_cube_specs)

        # Should still return results for all cubes (some will be invalid)
        assert len(result) == 2

        # At least one cube should be invalid due to missing deps
        invalid_results = [r for r in result if r.status == "invalid"]
        assert len(invalid_results) > 0

        # Invalid cubes should have error messages about missing dependencies
        for invalid_result in invalid_results:
            assert len(invalid_result.errors) > 0
            error_messages = " ".join(err.message for err in invalid_result.errors)
            assert "One or more metrics not found for cube" in error_messages
            assert "One or more dimensions not found for cube" in error_messages

    @pytest.mark.asyncio
    async def test_create_cubes_from_validation_invalid_cubes(self, orchestrator):
        """Test creating cubes when validation results contain invalid cubes.
        Invalid draft cubes go through the normal path with _cube_validation_data."""
        invalid_results = [
            NodeValidationResult(
                spec=CubeSpec(
                    name="test.invalid_cube",
                    node_type="cube",
                    mode="draft",
                    metrics=[],
                    dimensions=[],
                ),
                status="invalid",
                inferred_columns=[],
                errors=[DJError(code=ErrorCode.INVALID_CUBE, message="Invalid cube")],
                dependencies=[],
                _cube_validation_data=CubeValidationData(
                    metric_columns=[],
                    metric_nodes=[],
                    dimension_nodes=[],
                    dimension_columns=[],
                    catalog=None,
                ),
            ),
        ]

        # Mock _create_cube_node_revision_from_validation_data since it
        # needs full DB setup
        mock_revision = Mock()
        mock_revision.version = "v1.0"
        orchestrator._create_cube_node_revision_from_validation_data = AsyncMock(
            return_value=mock_revision,
        )
        orchestrator._generate_changelog = AsyncMock(
            return_value=([], [], ChangeTier.NONE),
        )
        cube = invalid_results[0].spec
        cube_fingerprint = SemanticFingerprintGraph(
            {cube.rendered_name: cube},
        ).fingerprint(cube.rendered_name)
        orchestrator._proposed_semantic_fingerprints = {
            invalid_results[0].spec.rendered_name: cube_fingerprint,
        }

        with patch(
            "datajunction_server.internal.deployment.orchestrator.get_node_namespace",
            new_callable=AsyncMock,
        ):
            (
                nodes,
                revisions,
                results,
            ) = await orchestrator._create_cubes_from_validation(
                invalid_results,
            )

        assert len(nodes) == 1
        assert len(revisions) == 1
        assert len(results) == 1
        assert results[0].status == "invalid"
        assert results[0].change_tier == "major"
        assert results[0].semantic_fingerprint == cube_fingerprint

    @pytest.mark.asyncio
    async def test_cube_column_partition_applied_from_spec(
        self,
        session,
        current_user,
    ):
        """Test that partitions and descriptions from cube spec columns are applied"""
        # Create a cube spec with column partition
        cube_spec = CubeSpec(
            name="test.sales_cube",
            node_type="cube",
            metrics=["test.revenue"],
            dimensions=["test.date.dateint"],
            namespace="test",
            columns=[
                ColumnSpec(name="test.revenue", description="Total revenue."),
                ColumnSpec(
                    name="test.date.dateint",
                    display_name="Date",
                    description="Date as yyyyMMdd.",
                    attributes=["primary_key"],
                    partition=PartitionSpec(
                        type=PartitionType.TEMPORAL,
                        granularity=Granularity.DAY,
                        format="yyyyMMdd",
                    ),
                ),
            ],
        )

        # Create actual catalog in the database
        catalog = Catalog(name="test_catalog")
        session.add(catalog)

        # Create actual date dimension node
        date_node = Node(
            name="test.date",
            type="dimension",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add(date_node)

        date_revision = NodeRevision(
            name="test.date",
            display_name="Date",
            type="dimension",
            node=date_node,
            version="v1.0",
            query="SELECT dateint FROM dates",
            created_by_id=current_user.id,
        )
        session.add(date_revision)

        # Create actual revenue metric node
        revenue_node = Node(
            name="test.revenue",
            type="metric",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add(revenue_node)

        revenue_revision = NodeRevision(
            name="test.revenue",
            display_name="Revenue",
            type="metric",
            node=revenue_node,
            version="v1.0",
            query="SELECT SUM(amount) FROM sales",
            created_by_id=current_user.id,
        )
        session.add(revenue_revision)

        await session.commit()

        # Create columns on the node revisions
        date_column = Column(
            name="dateint",
            type="int",
            node_revision_id=date_revision.id,
            node_revision=date_revision,
            attributes=[],  # Empty attributes list
        )
        session.add(date_column)

        revenue_column = Column(
            name="revenue",
            type="bigint",
            node_revision_id=revenue_revision.id,
            node_revision=revenue_revision,
            attributes=[],  # Empty attributes list
        )
        session.add(revenue_column)
        await session.commit()

        # Refresh to load relationships
        await session.refresh(date_column, ["node_revision", "attributes"])
        await session.refresh(revenue_column, ["node_revision", "attributes"])

        # Create validation data
        validation_data = CubeValidationData(
            metric_columns=[revenue_column],
            dimension_columns=[date_column],
            metric_nodes=[revenue_node],
            dimension_nodes=[date_node],
            catalog=catalog,
        )

        # Create new cube node
        new_node = Node(
            name="test.sales_cube",
            type="cube",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add(new_node)
        await session.commit()

        # Create orchestrator
        context = DeploymentContext(
            current_user=current_user,
            request=Mock(),
            query_service_client=Mock(),
            background_tasks=Mock(),
            cache=Mock(),
        )
        orchestrator = DeploymentOrchestrator(
            deployment_id="test-deployment",
            deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
            session=session,
            context=context,
        )

        # Call the method that creates the node revision
        node_revision = (
            await orchestrator._create_cube_node_revision_from_validation_data(
                cube_spec=cube_spec,
                validation_data=validation_data,
                new_node=new_node,
            )
        )

        session.add(node_revision)
        await session.commit()

        # Verify partition was applied
        assert len(node_revision.columns) == 2  # revenue + date
        date_cube_column = [
            col for col in node_revision.columns if "dateint" in col.name
        ][0]

        # Check that partition was added to the session
        # Note: We need to refresh to get the partition relationship
        await session.refresh(date_cube_column, ["partition"])
        assert date_cube_column.partition is not None
        assert date_cube_column.partition.type_ == PartitionType.TEMPORAL
        assert date_cube_column.partition.granularity == Granularity.DAY
        assert date_cube_column.partition.format == "yyyyMMdd"

        assert {col.name: col.description for col in node_revision.columns} == {
            "test.revenue": "Total revenue.",
            "test.date.dateint": "Date as yyyyMMdd.",
        }

    @pytest.mark.asyncio
    async def test_multiple_cubes_with_partition_no_autoflush_error(
        self,
        session,
        current_user,
    ):
        """
        Regression test: deploying multiple cubes where one has a partitioned column
        must not raise an IntegrityError due to a premature autoflush.

        Previously, self.session.add(partition) inside
        _create_cube_node_revision_from_validation_data caused SQLAlchemy to silently
        add the associated node_column to the session. After the no_autoflush block
        exited, those columns were stranded in the session with node_revision_id=null.
        The next DB query (triggered by processing the second cube) would autoflush
        them, hitting the NOT NULL constraint on node_revision_id.
        """
        catalog = Catalog(name="test_catalog")
        session.add(catalog)

        date_node = Node(
            name="test.date",
            type="dimension",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        revenue_node = Node(
            name="test.revenue",
            type="metric",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add_all([date_node, revenue_node])

        date_revision = NodeRevision(
            name="test.date",
            display_name="Date",
            type="dimension",
            node=date_node,
            version="v1.0",
            query="SELECT dateint FROM dates",
            created_by_id=current_user.id,
        )
        revenue_revision = NodeRevision(
            name="test.revenue",
            display_name="Revenue",
            type="metric",
            node=revenue_node,
            version="v1.0",
            query="SELECT SUM(amount) FROM sales",
            created_by_id=current_user.id,
        )
        session.add_all([date_revision, revenue_revision])
        await session.commit()

        date_column = Column(
            name="dateint",
            type="int",
            node_revision_id=date_revision.id,
            node_revision=date_revision,
            attributes=[],
        )
        revenue_column = Column(
            name="revenue",
            type="bigint",
            node_revision_id=revenue_revision.id,
            node_revision=revenue_revision,
            attributes=[],
        )
        session.add_all([date_column, revenue_column])
        await session.commit()

        await session.refresh(date_column, ["node_revision", "attributes"])
        await session.refresh(revenue_column, ["node_revision", "attributes"])

        validation_data = CubeValidationData(
            metric_columns=[revenue_column],
            dimension_columns=[date_column],
            metric_nodes=[revenue_node],
            dimension_nodes=[date_node],
            catalog=catalog,
        )

        # Two cube nodes — the second cube forces a DB query after the first
        # cube's no_autoflush block exits, which triggers the bug.
        cube_node_1 = Node(
            name="test.cube_1",
            type="cube",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        cube_node_2 = Node(
            name="test.cube_2",
            type="cube",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add_all([cube_node_1, cube_node_2])
        await session.commit()

        context = DeploymentContext(
            current_user=current_user,
            request=Mock(),
            query_service_client=Mock(),
            background_tasks=Mock(),
            cache=Mock(),
        )
        orchestrator = DeploymentOrchestrator(
            deployment_id="test-deployment",
            deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
            session=session,
            context=context,
        )

        cube_spec_with_partition = CubeSpec(
            name="test.cube_1",
            node_type="cube",
            metrics=["test.revenue"],
            dimensions=["test.date.dateint"],
            namespace="test",
            columns=[
                ColumnSpec(
                    name="test.date.dateint",
                    partition=PartitionSpec(
                        type=PartitionType.TEMPORAL,
                        granularity=Granularity.DAY,
                        format="yyyyMMdd",
                    ),
                ),
            ],
        )
        cube_spec_plain = CubeSpec(
            name="test.cube_2",
            node_type="cube",
            metrics=["test.revenue"],
            dimensions=["test.date.dateint"],
            namespace="test",
        )

        # Creating both revisions back-to-back reproduces the autoflush bug:
        # after the first no_autoflush block exits, the second cube's session.refresh
        # call triggers a flush that would expose the orphaned column.
        revision_1 = await orchestrator._create_cube_node_revision_from_validation_data(
            cube_spec=cube_spec_with_partition,
            validation_data=validation_data,
            new_node=cube_node_1,
        )
        revision_2 = await orchestrator._create_cube_node_revision_from_validation_data(
            cube_spec=cube_spec_plain,
            validation_data=validation_data,
            new_node=cube_node_2,
        )

        session.add_all([revision_1, revision_2])
        await session.commit()  # Would raise IntegrityError before the fix

        await session.refresh(revision_1, ["columns"])
        date_col = next(c for c in revision_1.columns if "dateint" in c.name)
        await session.refresh(date_col, ["partition"])
        assert date_col.partition is not None
        assert date_col.partition.type_ == PartitionType.TEMPORAL

        await session.refresh(revision_2, ["columns"])
        assert len(revision_2.columns) == 2

    @pytest.mark.asyncio
    async def test_cube_role_played_dimension_roles_and_partition(
        self,
        session,
        current_user,
    ):
        """
        Regression (AIE-3105): a cube that reaches one date dimension via two FK
        roles produces two cube columns with the same bare name
        (``test.date.dateint``) distinguished only by ``dimension_column``
        (``[epoch_date]`` vs ``[region_date]``).

        The declarative deploy path must (1) preserve BOTH roles and (2) apply a
        YAML-declared partition to the role it was declared on
        (``...dateint[epoch_date]``) and to that role only. Previously the role
        was dropped (positional off-by-one against the resolved-dimension list)
        and the partition was keyed by the bare element name, so it never matched
        a role-qualified column and was silently dropped.
        """
        catalog = Catalog(name="test_catalog")
        session.add(catalog)

        date_node = Node(
            name="test.date",
            type="dimension",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        revenue_node = Node(
            name="test.revenue",
            type="metric",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add_all([date_node, revenue_node])

        date_revision = NodeRevision(
            name="test.date",
            display_name="Date",
            type="dimension",
            node=date_node,
            version="v1.0",
            query="SELECT dateint FROM dates",
            created_by_id=current_user.id,
        )
        revenue_revision = NodeRevision(
            name="test.revenue",
            display_name="Revenue",
            type="metric",
            node=revenue_node,
            version="v1.0",
            query="SELECT SUM(amount) FROM sales",
            created_by_id=current_user.id,
        )
        session.add_all([date_revision, revenue_revision])
        await session.commit()

        date_column = Column(
            name="dateint",
            type="int",
            node_revision_id=date_revision.id,
            node_revision=date_revision,
            attributes=[],
        )
        revenue_column = Column(
            name="revenue",
            type="bigint",
            node_revision_id=revenue_revision.id,
            node_revision=revenue_revision,
            attributes=[],
        )
        session.add_all([date_column, revenue_column])
        await session.commit()

        await session.refresh(date_column, ["node_revision", "attributes"])
        await session.refresh(revenue_column, ["node_revision", "attributes"])

        # The same date column resolved under two roles -> two dimension columns,
        # with the roles captured 1:1 alongside them (as the validation path does).
        validation_data = CubeValidationData(
            metric_columns=[revenue_column],
            dimension_columns=[date_column, date_column],
            dimension_column_roles=["[epoch_date]", "[region_date]"],
            metric_nodes=[revenue_node],
            dimension_nodes=[date_node],
            catalog=catalog,
        )

        cube_node = Node(
            name="test.role_cube",
            type="cube",
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add(cube_node)
        await session.commit()

        # Partition declared on the epoch_date role only.
        cube_spec = CubeSpec(
            name="test.role_cube",
            node_type="cube",
            metrics=["test.revenue"],
            dimensions=[
                "test.date.dateint[epoch_date]",
                "test.date.dateint[region_date]",
            ],
            namespace="test",
            columns=[
                ColumnSpec(
                    name="test.date.dateint[epoch_date]",
                    partition=PartitionSpec(
                        type=PartitionType.TEMPORAL,
                        granularity=Granularity.DAY,
                        format="yyyyMMdd",
                    ),
                ),
            ],
        )

        context = DeploymentContext(
            current_user=current_user,
            request=Mock(),
            query_service_client=Mock(),
            background_tasks=Mock(),
            cache=Mock(),
        )
        orchestrator = DeploymentOrchestrator(
            deployment_id="test-deployment",
            deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
            session=session,
            context=context,
        )

        node_revision = (
            await orchestrator._create_cube_node_revision_from_validation_data(
                cube_spec=cube_spec,
                validation_data=validation_data,
                new_node=cube_node,
            )
        )
        session.add(node_revision)
        await session.commit()
        await session.refresh(node_revision, ["columns"])

        # Bug 2: both roles preserved (neither dropped nor mis-bound).
        date_cols = [
            col for col in node_revision.columns if col.name == "test.date.dateint"
        ]
        assert len(date_cols) == 2
        by_role = {col.dimension_column: col for col in date_cols}
        assert set(by_role) == {"[epoch_date]", "[region_date]"}

        # Bug 1: the YAML partition lands on the epoch_date role, and ONLY there.
        await session.refresh(by_role["[epoch_date]"], ["partition"])
        await session.refresh(by_role["[region_date]"], ["partition"])
        epoch_partition = by_role["[epoch_date]"].partition
        assert epoch_partition is not None
        assert epoch_partition.type_ == PartitionType.TEMPORAL
        assert epoch_partition.granularity == Granularity.DAY
        assert epoch_partition.format == "yyyyMMdd"
        assert by_role["[region_date]"].partition is None


@pytest.mark.asyncio
async def test_auto_register_sources_disabled(
    session,
    current_user: User,
):
    """Test auto-registration when disabled."""
    context = DeploymentContext(
        current_user=current_user,
        request=Mock(),
        query_service_client=Mock(),
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=False,  # Disabled
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Should return empty list when disabled
    result = await orchestrator._auto_register_sources(["catalog.schema.table"])
    assert result == []


@pytest.mark.asyncio
async def test_auto_register_sources_no_matching_pattern(
    session,
    current_user: User,
):
    """Test auto-registration when missing nodes don't match catalog.schema.table pattern."""
    context = DeploymentContext(
        current_user=current_user,
        request=Mock(),
        query_service_client=Mock(),
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Missing nodes that don't match catalog.schema.table pattern (only 2 parts)
    result = await orchestrator._auto_register_sources(["foo.bar"])
    assert result == []


@pytest.mark.asyncio
async def test_auto_register_sources_no_query_service_client(
    session,
    current_user: User,
):
    """Test auto-registration when query service client is not available."""
    context = DeploymentContext(
        current_user=current_user,
        request=Mock(),
        query_service_client=None,  # No query service client
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Should return empty list and log warning
    result = await orchestrator._auto_register_sources(["catalog.schema.table"])
    assert result == []


@pytest.mark.asyncio
async def test_auto_register_sources_with_empty_columns(
    session,
    current_user: User,
):
    """Test auto-registration when tables have no columns."""
    # Create catalog
    catalog = Catalog(name="test_catalog")
    session.add(catalog)
    await session.commit()

    # Create mock column
    mock_col = Mock()
    mock_col.name = "col1"

    mock_query_client = Mock()
    # Mock batch column fetch returning empty columns for one table
    mock_query_client.get_columns_for_tables_batch = AsyncMock(
        return_value={
            ("test_catalog", "schema1", "table1"): [],  # Empty columns
            ("test_catalog", "schema1", "table2"): [mock_col],
        },
    )

    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=mock_query_client,
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Should only register table2 (table1 has no columns)
    result = await orchestrator._auto_register_sources(
        [
            "test_catalog.schema1.table1",
            "test_catalog.schema1.table2",
        ],
    )

    # Only table2 should be registered
    assert len(result) == 1
    assert result[0].name == "test_catalog.schema1.table2"


@pytest.mark.asyncio
async def test_auto_register_sources_batch_introspection_failure(
    session,
    current_user: User,
):
    """Test auto-registration when batch introspection fails."""
    # Create catalog
    catalog = Catalog(name="test_catalog")
    session.add(catalog)
    await session.commit()

    mock_query_client = Mock()
    # Mock batch column fetch to raise exception
    mock_query_client.get_columns_for_tables_batch = AsyncMock(
        side_effect=Exception("Connection timeout"),
    )

    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=mock_query_client,
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Should return empty list and add errors
    result = await orchestrator._auto_register_sources(
        [
            "test_catalog.schema1.table1",
        ],
    )

    assert result == []
    # Should have error for failed table
    assert len(orchestrator.errors) > 0
    assert "Failed to auto-register source" in str(orchestrator.errors[0])


@pytest.mark.asyncio
async def test_auto_register_sources_invalid_node_name(
    session,
    current_user: User,
):
    """Unknown catalogs are silently skipped — no error, just returns empty."""
    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=Mock(),
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    result = await orchestrator._auto_register_sources(["invalid_catalog.schema.table"])

    assert result == []
    assert len(orchestrator.errors) == 0


@pytest.mark.asyncio
async def test_auto_register_sources_success(
    session,
    current_user: User,
):
    """Test successful auto-registration of sources."""

    # Create catalog
    catalog = Catalog(name="test_catalog")
    session.add(catalog)
    await session.commit()

    mock_query_client = Mock()
    # Mock successful batch column fetch
    mock_query_client.get_columns_for_tables_batch = AsyncMock(
        return_value={
            ("test_catalog", "schema1", "table1"): [
                Column(name="id", type="int", order=0),
                Column(name="name", type="str", order=1),
            ],
            ("test_catalog", "schema1", "table2"): [
                Column(name="value", type="bigint", order=0),
            ],
        },
    )

    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=mock_query_client,
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Should successfully register both sources
    result = await orchestrator._auto_register_sources(
        [
            "test_catalog.schema1.table1",
            "test_catalog.schema1.table2",
        ],
    )

    assert len(result) == 2
    assert result[0].name == "test_catalog.schema1.table1"
    assert result[1].name == "test_catalog.schema1.table2"
    assert result[0].columns is not None and len(result[0].columns) == 2
    assert result[1].columns is not None and len(result[1].columns) == 1


@pytest.mark.asyncio
async def test_auto_register_sources_empty_list(
    session,
    current_user: User,
):
    """Lines 266-267: return early when missing_nodes is empty but auto-register is enabled."""
    context = DeploymentContext(
        current_user=current_user,
        request=Mock(),
        query_service_client=Mock(),
        background_tasks=Mock(),
        cache=Mock(),
    )
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )
    result = await orchestrator._auto_register_sources([])
    assert result == []


@pytest.mark.asyncio
async def test_auto_register_sources_multiple_catalogs_error(
    session,
    current_user: User,
):
    """Test that auto-registration fails when missing nodes span multiple catalogs,
    since a single SQL query cannot reference tables from different engines."""
    catalog_a = Catalog(name="iceberg_catalog")
    catalog_b = Catalog(name="druid_catalog")
    session.add_all([catalog_a, catalog_b])
    await session.commit()

    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=Mock(),
        background_tasks=Mock(),
        cache=Mock(),
    )
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    result = await orchestrator._auto_register_sources(
        [
            "iceberg_catalog.schema.table_a",
            "druid_catalog.schema.table_b",
        ],
    )

    assert result == []
    assert len(orchestrator.errors) == 1
    assert "iceberg_catalog" in orchestrator.errors[0].message
    assert "druid_catalog" in orchestrator.errors[0].message
    assert "multiple catalogs" in orchestrator.errors[0].message


@pytest.mark.asyncio
async def test_auto_register_sources_strips_source_prefix(
    session,
    current_user: User,
):
    """Lines 280-282: the configured source namespace prefix is stripped before matching.
    Lines 313-314: no nodes remain after catalog filter when catalog is unknown."""
    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=Mock(),
        background_tasks=Mock(),
        cache=Mock(),
    )
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )
    # "source.catalog.schema.table" has the default source prefix → stripped to
    # "catalog.schema.table". But "catalog" doesn't exist in DB → filtered out → [].
    result = await orchestrator._auto_register_sources(["source.catalog.schema.table"])
    assert result == []
    assert len(orchestrator.errors) == 0


@pytest.mark.asyncio
async def test_auto_register_sources_unknown_catalog(
    session,
    current_user: User,
):
    """Unknown catalogs are silently skipped — no error, just returns empty."""
    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=Mock(),
        background_tasks=Mock(),
        cache=Mock(),
    )
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )
    result = await orchestrator._auto_register_sources(["unknown_catalog.schema.table"])
    assert result == []
    assert len(orchestrator.errors) == 0


@pytest.mark.asyncio
async def test_auto_register_sources_preserves_source_prefix_in_name(
    session,
    current_user: User,
):
    """When a table is referenced as source.catalog.schema.table, the registered
    source node name should preserve the full 'source.' prefix, not strip it."""
    catalog = Catalog(name="test_catalog")
    session.add(catalog)
    await session.commit()

    mock_col = Mock()
    mock_col.name = "id"
    mock_col.type = "int"

    mock_query_client = Mock()
    mock_query_client.get_columns_for_tables_batch = AsyncMock(
        return_value={
            ("test_catalog", "schema1", "table1"): [mock_col],
        },
    )

    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=mock_query_client,
        background_tasks=Mock(),
        cache=Mock(),
    )
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Reference uses the "source." prefix — the registered node name should keep it
    result = await orchestrator._auto_register_sources(
        ["source.test_catalog.schema1.table1"],
    )

    assert len(result) == 1
    assert result[0].name == "source.test_catalog.schema1.table1"
    assert result[0].catalog == "test_catalog"
    assert result[0].schema_ == "schema1"
    assert result[0].table == "table1"


@pytest.mark.asyncio
async def test_find_namespaces_to_create_root_level_node(session, current_user: User):
    """Line 444: a node whose rendered_name has no separator returns True immediately."""
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[
            SourceSpec(
                name="simple_node",
                catalog="catalog",
                schema="schema",
                table="table",
            ),
        ],
    )
    # Force namespace to None so rendered_name = "simple_node" (no separator)
    deployment_spec.nodes[0].namespace = None

    context = MagicMock(autospec=DeploymentContext)
    context.current_user = current_user
    context.save_history = AsyncMock()
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )
    result = await orchestrator._find_namespaces_to_create()
    # The deployment namespace is always present; root-level node adds no extra namespace
    assert "test" in result


@pytest.mark.asyncio
async def test_check_external_deps_duplicate_source_forms(session, current_user: User):
    """Line 1807->1804: when both 'source.X' and 'X' are in deps_not_in_deployment,
    the normalized form is already in names_to_search so the append is skipped."""
    catalog = Catalog(name="ext")
    session.add(catalog)
    await session.commit()

    ext_node = Node(
        name="ext.schema.tbl",
        type="source",
        current_version="v1.0",
        created_by_id=current_user.id,
    )
    session.add(ext_node)
    ext_rev = NodeRevision(
        name="ext.schema.tbl",
        type="source",
        node=ext_node,
        version="v1.0",
        created_by_id=current_user.id,
        schema_="schema",
        table="tbl",
        catalog_id=catalog.id,
    )
    session.add(ext_rev)
    await session.commit()

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )
    context = MagicMock(autospec=DeploymentContext)
    context.current_user = current_user
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Both forms are external deps; "ext.schema.tbl" is already in names_to_search
    # when we encounter "source.ext.schema.tbl", so the append at line 1807 is skipped.
    node_graph = {"test.transform": ["source.ext.schema.tbl", "ext.schema.tbl"]}

    external_deps, auto_registered, missing = await orchestrator.check_external_deps(
        node_graph,
    )
    assert auto_registered == []
    assert missing == []
    assert len(orchestrator.errors) == 0


@pytest.mark.asyncio
async def test_check_external_deps_auto_register_fails_with_errors(
    session,
    current_user: User,
):
    """Line 1853: when _auto_register_sources populates self.errors,
    DJInvalidDeploymentConfig is raised with 'Failed to auto-register sources'."""
    catalog = Catalog(name="test_catalog")
    session.add(catalog)
    await session.commit()

    mock_client = Mock()
    mock_client.get_columns_for_tables_batch = AsyncMock(
        side_effect=Exception("Connection timeout"),
    )

    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=mock_client,
        background_tasks=Mock(),
        cache=Mock(),
    )
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[],
        auto_register_sources=True,
    )
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )
    node_graph = {"test.transform": ["test_catalog.ext_schema.ext_table"]}

    with pytest.raises(DJInvalidDeploymentConfig) as exc_info:
        await orchestrator.check_external_deps(node_graph)

    assert "Failed to auto-register sources" in exc_info.value.message


@pytest.mark.asyncio
async def test_create_deployment_plan_all_auto_sources_already_exist(
    session,
    current_user: User,
):
    """Lines 737-747: when all auto-registered sources already exist in DB,
    sources_to_create is empty (else branch at 737) and existing sources are
    added to existing_specs (lines 743-747)."""
    session.add(NodeNamespace(namespace="test"))
    catalog = Catalog(name="ext_cat")
    session.add(catalog)
    await session.commit()  # flush catalog first so its ID is available

    existing_source = Node(
        name="ext_cat.s.t",
        type="source",
        current_version="v1.0",
        created_by_id=current_user.id,
    )
    session.add(existing_source)
    existing_rev = NodeRevision(
        name="ext_cat.s.t",
        type="source",
        node=existing_source,
        version="v1.0",
        created_by_id=current_user.id,
        schema_="s",
        table="t",
        catalog_id=catalog.id,
    )
    session.add(existing_rev)
    await session.commit()

    # Include a transform so to_deploy is non-empty, triggering the check_external_deps path
    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[TransformSpec(name="my_transform", query="SELECT 1")],
        auto_register_sources=True,
    )
    context = MagicMock(autospec=DeploymentContext)
    context.current_user = current_user
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    auto_source = SourceSpec(
        name="ext_cat.s.t",
        catalog="ext_cat",
        schema="s",
        table="t",
        columns=[],
    )
    auto_source.namespace = None  # rendered_name = "ext_cat.s.t" (matches the DB node)

    # First call: return the auto source; second call (re-check after rebuild): return nothing
    with patch.object(
        orchestrator,
        "check_external_deps",
        side_effect=[(set(), [auto_source], []), (set(), [], [])],
    ):
        plan, _ = await orchestrator._create_deployment_plan()

    # The existing source was found in DB and added to existing_specs (lines 743-747)
    assert "ext_cat.s.t" in plan.existing_specs


@pytest.mark.asyncio
async def test_create_deployment_plan_reactivates_deactivated_auto_source(
    session,
    current_user: User,
):
    """A previously-deactivated auto-registered source must be reactivated
    instead of crashing on the (name, namespace) unique constraint.

    Before this fix, the existence check filtered out soft-deleted nodes,
    so the deploy tried to INSERT a row that already existed and Postgres
    rejected with a UniqueViolation.
    """
    from datetime import datetime

    session.add(NodeNamespace(namespace="test"))
    catalog = Catalog(name="ext_cat2")
    session.add(catalog)
    await session.commit()

    # Existing soft-deleted source node
    deactivated_source = Node(
        name="ext_cat2.s.t",
        type="source",
        current_version="v1.0",
        created_by_id=current_user.id,
        deactivated_at=datetime.now(UTC),
    )
    session.add(deactivated_source)
    deactivated_rev = NodeRevision(
        name="ext_cat2.s.t",
        type="source",
        node=deactivated_source,
        version="v1.0",
        created_by_id=current_user.id,
        schema_="s",
        table="t",
        catalog_id=catalog.id,
    )
    session.add(deactivated_rev)
    await session.commit()

    deployment_spec = DeploymentSpec(
        namespace="test",
        nodes=[TransformSpec(name="my_transform", query="SELECT 1")],
        auto_register_sources=True,
    )
    context = MagicMock(autospec=DeploymentContext)
    context.current_user = current_user
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment-reactivate",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    auto_source = SourceSpec(
        name="ext_cat2.s.t",
        catalog="ext_cat2",
        schema="s",
        table="t",
        columns=[],
    )
    auto_source.namespace = None  # rendered_name matches the DB node

    with patch.object(
        orchestrator,
        "check_external_deps",
        side_effect=[(set(), [auto_source], []), (set(), [], [])],
    ):
        plan, _ = await orchestrator._create_deployment_plan()

    # The soft-deleted node was found, reactivated, and added to
    # existing_specs so downstream link/dep validation finds it.
    assert "ext_cat2.s.t" in plan.existing_specs
    await session.refresh(deactivated_source)
    assert deactivated_source.deactivated_at is None, (
        "Soft-deleted auto-registered source should be reactivated on deploy"
    )


@pytest.mark.asyncio
async def test_create_deployment_plan_acquires_advisory_lock_for_autoreg(
    session,
    current_user: User,
):
    """Auto-register acquires a per-source advisory lock before the
    include_inactive existence check, serializing concurrent deployments
    that reference the same missing source.

    Without the lock, two concurrent transactions both miss each other's
    not-yet-committed write and queue duplicate INSERTs that collide on
    `unique_node_namespace_name`.
    """
    session.add(NodeNamespace(namespace="test_lock"))
    catalog = Catalog(name="lock_cat")
    session.add(catalog)
    await session.commit()

    deployment_spec = DeploymentSpec(
        namespace="test_lock",
        nodes=[TransformSpec(name="my_transform", query="SELECT 1")],
        auto_register_sources=True,
    )
    context = MagicMock(autospec=DeploymentContext)
    context.current_user = current_user
    orchestrator = DeploymentOrchestrator(
        deployment_id="test-deployment-lock",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # Two missing sources to verify per-source locks and sorted order.
    src_b = SourceSpec(
        name="lock_cat.s.b",
        catalog="lock_cat",
        schema="s",
        table="b",
        columns=[],
    )
    src_b.namespace = None
    src_a = SourceSpec(
        name="lock_cat.s.a",
        catalog="lock_cat",
        schema="s",
        table="a",
        columns=[],
    )
    src_a.namespace = None

    # Spy on session.execute to capture advisory-lock calls.
    real_execute = session.execute
    lock_calls: list[str] = []

    async def spy_execute(stmt, params=None, *args, **kwargs):
        sql_str = str(stmt).lower()
        if "pg_advisory_xact_lock" in sql_str and params and "key" in params:
            lock_calls.append(params["key"])
        return await real_execute(stmt, params, *args, **kwargs)

    with (
        patch.object(session, "execute", side_effect=spy_execute),
        patch.object(
            orchestrator,
            "check_external_deps",
            # Pass sources in NON-sorted order to verify they get sorted.
            side_effect=[(set(), [src_b, src_a], []), (set(), [], [])],
        ),
    ):
        await orchestrator._create_deployment_plan()

    # Both source names had their lock acquired, in sorted order.
    assert lock_calls == [
        "dj:autoreg:lock_cat.s.a",
        "dj:autoreg:lock_cat.s.b",
    ], f"Expected sorted lock acquisition; got {lock_calls}"


@pytest.mark.asyncio
async def test_node_get_by_names_include_inactive(
    session,
    current_user: User,
):
    """Node.get_by_names returns deactivated nodes only when include_inactive=True.
    Guards the (previously uncovered) inactive filter so a future regression
    in this contract would surface immediately."""
    from datetime import datetime

    session.add(NodeNamespace(namespace="test_inactive"))
    catalog = Catalog(name="inactive_test_cat")
    session.add(catalog)
    await session.commit()

    node = Node(
        name="test_inactive.deactivated_node",
        type="source",
        current_version="v1.0",
        created_by_id=current_user.id,
        deactivated_at=datetime.now(UTC),
    )
    session.add(node)
    await session.commit()

    # Default: deactivated node is filtered out
    found_active = await Node.get_by_names(session, ["test_inactive.deactivated_node"])
    assert found_active == []

    # Explicit include_inactive=True: deactivated node is returned
    found_all = await Node.get_by_names(
        session,
        ["test_inactive.deactivated_node"],
        include_inactive=True,
    )
    assert [n.name for n in found_all] == ["test_inactive.deactivated_node"]


@pytest.mark.asyncio
async def test_validate_single_cube_with_invalid_metric(
    orchestrator,
):
    """When a cube references a metric that is in the registry but INVALID,
    _validate_single_cube returns INVALID (covers line 1738)."""
    invalid_metric = MagicMock()
    invalid_metric.name = "test.broken_metric"
    invalid_metric.current.status = NodeStatus.INVALID

    cube_spec = CubeSpec(
        name="test_cube_bad",
        namespace="test",
        metrics=["broken_metric"],
        dimensions=[],
    )

    from datajunction_server.internal.deployment.dimension_reachability import (
        DimensionReachability,
    )

    result = orchestrator._validate_single_cube(
        cube_spec=cube_spec,
        metric_nodes_map={"broken_metric": invalid_metric},
        missing_metrics=set(),
        missing_dimensions=set(),
        dimension_mapping={},
        reachability=DimensionReachability({}),
        metric_to_parents={},
    )

    assert result.status == NodeStatus.INVALID
    assert any("INVALID" in err.message for err in result.errors)
    # Validation data should still be built so the cube revision preserves
    # its metrics/dimensions definition even when INVALID.
    assert result._cube_validation_data is not None
    # The invalid metric should still appear in metric_nodes so the cube
    # knows which metrics it references (even if they can't be resolved).
    assert invalid_metric in result._cube_validation_data.metric_nodes
    # No valid metric columns could be extracted (all metrics were INVALID)
    assert result._cube_validation_data.metric_columns == []


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["draft", "published"])
async def test_cube_with_invalid_metric_respects_publication_mode(
    client,
    session,
    current_user,
    mode,
):
    """Published cubes reject invalid metrics; drafts preserve the dependency."""
    metric_name = "default.num_repair_orders"
    metric = await Node.get_by_name(session, metric_name)
    metric.current.status = NodeStatus.INVALID
    await session.commit()

    namespace = "cube_invalid_metric"
    orchestrator = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(
            namespace=namespace,
            nodes=[
                CubeSpec(name="cube", metrics=[metric_name], dimensions=[], mode=mode),
            ],
        ),
        deployment_id=str(uuid4()),
        session=session,
        context=DeploymentContext(current_user=current_user),
    )
    if mode == "published":
        with pytest.raises(DJInvalidDeploymentConfig) as exc:
            await orchestrator.execute()
        assert any(
            error.code == ErrorCode.INVALID_CUBE and metric_name in error.message
            for error in exc.value.errors
        )
        saved = await session.scalar(
            select(Node).where(Node.name == f"{namespace}.cube"),
        )
        assert saved is None
    else:
        await orchestrator.execute()
        saved = await Node.get_by_name(session, f"{namespace}.cube")
        assert saved.current.mode.value == "draft"
        assert saved.current.status == NodeStatus.INVALID
        assert metric_name in [parent.name for parent in saved.current.parents]


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["draft", "published"])
async def test_copied_cube_rechecks_metrics_invalidated_during_copy(
    client,
    session,
    current_user,
    mode,
):
    """A legacy metric-reading transform invalidates copied descendants, including cubes."""
    source = "legacy_cube_source"
    target = "legacy_cube_copy"
    await DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(
            namespace=source,
            nodes=[
                MetricSpec(
                    name="base",
                    query="SELECT COUNT(*) FROM default.repair_orders",
                ),
                TransformSpec(
                    name="relation",
                    mode="draft",
                    query="SELECT 1 AS id FROM default.repair_orders",
                ),
                MetricSpec(
                    name="total",
                    mode="draft",
                    query="SELECT SUM(id) FROM ${prefix}relation",
                ),
                CubeSpec(name="cube", metrics=["${prefix}total"], mode=mode),
            ],
        ),
        deployment_id=str(uuid4()),
        session=session,
        context=DeploymentContext(current_user=current_user),
    ).execute()

    # Simulate a graph saved before metric inputs were forbidden. Every source
    # revision still says VALID; the copy must check its newly created parents.
    base = await Node.get_by_name(session, f"{source}.base")
    relation = await Node.get_by_name(session, f"{source}.relation")
    relation.current.query = f"SELECT 1 AS id FROM {source}.base"
    relation.current.parents = [base]
    await session.commit()

    if mode == "published":
        with pytest.raises(DJInvalidDeploymentConfig) as exc:
            await copy_nodes_to_namespace(session, source, target, current_user)
        assert any(
            error.code == ErrorCode.INVALID_CUBE and f"{target}.total" in error.message
            for error in exc.value.errors
        )
        copied_names = await session.scalars(
            select(Node.name).where(Node.namespace == target),
        )
        assert copied_names.all() == []
    else:
        results = await copy_nodes_to_namespace(session, source, target, current_user)
        assert {
            result.name: result.status.value
            for result in results
            if result.deploy_type == DeploymentResult.Type.NODE
        } == {
            f"{target}.base": "success",
            f"{target}.relation": "invalid",
            f"{target}.total": "invalid",
            f"{target}.cube": "invalid",
        }
        cube = await Node.get_by_name(session, f"{target}.cube")
        assert cube.current.status == NodeStatus.INVALID
        assert [parent.name for parent in cube.current.parents] == [f"{target}.total"]

    for name in ("base", "relation", "total", "cube"):
        original = await Node.get_by_name(session, f"{source}.{name}")
        assert original.current.status == NodeStatus.VALID


@pytest.mark.asyncio
async def test_deploy_join_link_on_invalid_draft(client, session, current_user):
    """An invalid draft retains its join link and reports that it may not work yet."""
    namespace = "aspirational_link"
    join_on = f"{namespace}.broken.hard_hat_id = default.hard_hat.hard_hat_id"
    orchestrator = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(
            namespace=namespace,
            nodes=[
                TransformSpec(
                    name="broken",
                    mode="draft",
                    query="SELECT missing_column FROM default.repair_orders",
                    dimension_links=[
                        DimensionJoinLinkSpec(
                            dimension_node="default.hard_hat",
                            join_on=join_on,
                        ),
                    ],
                ),
            ],
        ),
        deployment_id=str(uuid4()),
        session=session,
        context=DeploymentContext(current_user=current_user),
    )

    result = await orchestrator.execute()

    link_result = next(
        r for r in result.results if r.deploy_type == DeploymentResult.Type.LINK
    )
    assert link_result.status == DeploymentResult.Status.SUCCESS
    assert (
        f"[invalid] Node '{namespace}.broken' is INVALID — "
        "link may not function until the node is fixed"
    ) in link_result.message
    saved = await Node.get_by_name(session, f"{namespace}.broken")
    assert saved.current.status == NodeStatus.INVALID
    assert saved.current.mode.value == "draft"
    assert len(saved.current.dimension_links) == 1
    assert saved.current.dimension_links[0].join_sql == join_on
    assert saved.current.dimension_links[0].dimension.name == "default.hard_hat"


@pytest.mark.asyncio
async def test_deploy_reference_link_on_invalid_node(
    session,
    current_user,
    mock_deployment_context,
):
    """When a node is INVALID and the link spec is a REFERENCE (not JOIN),
    _deploy_link_spec returns a FAILED result (covers line 1381)."""
    invalid_node = MagicMock()
    invalid_node.name = "test.invalid_transform"
    invalid_node.current.status = NodeStatus.INVALID
    invalid_node.current.columns = []

    dimension_node = MagicMock()
    dimension_node.name = "test.some_dim"

    ref_link = DimensionReferenceLinkSpec(
        dimension="test.some_dim.id",
        node_column="fk_id",
    )
    ref_link.namespace = "test"

    transform_spec = TransformSpec(
        name="invalid_transform",
        namespace="test",
        query="SELECT bad_col FROM nonexistent",
    )

    orch = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
        deployment_id="ref-link-test",
        session=session,
        context=mock_deployment_context,
        dry_run=True,
    )
    orch.registry.nodes["test.invalid_transform"] = invalid_node
    orch.registry.nodes["test.some_dim"] = dimension_node

    result = await orch._process_node_dimension_link(
        node_spec=transform_spec,
        link_spec=ref_link,
    )

    assert result.status == DeploymentResult.Status.FAILED
    assert "INVALID" in result.message


@pytest.mark.asyncio
async def test_deploy_join_link_without_join_on(
    session,
    mock_deployment_context,
):
    """A join link with no join_on and a stray node_column is rejected, not written."""
    node = await Node.get_by_name(session, "default.repair_orders")
    dimension_node = await Node.get_by_name(session, "default.hard_hat")
    node.current.status = NodeStatus.INVALID

    link_spec = DimensionJoinLinkSpec(
        dimension_node="default.hard_hat",
        node_column="hard_hat_id",
    )
    link_spec.namespace = "default"
    source_spec = SourceSpec(
        name="repair_orders",
        namespace="default",
        catalog="default",
        schema="roads",
        table="repair_orders",
        columns=[],
    )

    orch = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
        deployment_id="join-link-test",
        session=session,
        context=mock_deployment_context,
        dry_run=True,
    )
    orch.registry.nodes[node.name] = node
    orch.registry.nodes[dimension_node.name] = dimension_node

    result = await orch._process_node_dimension_link(
        node_spec=source_spec,
        link_spec=link_spec,
    )
    # join_sql is NOT NULL, so a written link would fail here.
    await session.flush()

    assert result.status == DeploymentResult.Status.FAILED
    assert result.operation == DeploymentResult.Operation.CREATE
    assert result.name == "default.repair_orders -> default.hard_hat"
    assert result.message == (
        "Dimension link from default.repair_orders to default.hard_hat sets "
        "node_column, which only applies to reference links. Express the join "
        "in join_on instead.\n"
        "Dimension link from default.repair_orders to default.hard_hat has no "
        "join_on clause. Set join_on to the equality between this node's "
        "foreign key column(s) and the dimension's primary key."
    )


def test_cross_join_link_needs_no_join_on():
    """A CROSS join has no ON clause, so it is stored as-is."""
    link_spec = DimensionJoinLinkSpec(
        dimension_node="default.hard_hat",
        join_type=JoinType.CROSS,
    )
    problems = DeploymentOrchestrator._join_link_problems(
        link_spec,
        "default.repair_orders",
    )
    assert problems == []


@pytest.mark.asyncio
async def test_delete_nodes_bulk_deletes_existing_node(
    session,
    current_user,
    mock_deployment_context,
):
    """_delete_nodes bulk-deletes a deletable node via a single cascade DELETE
    (no per-node hard_delete_node loop). Downstream invalidation is handled
    separately by propagate_impact, so here we only assert the node is removed
    and the result is a successful DELETE."""
    orch = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
        deployment_id="delete-test",
        session=session,
        context=mock_deployment_context,
        dry_run=False,
    )
    # "default.hard_hat" is present in the pre-loaded roads example DB. Its
    # unparseable legacy query must not prevent deletion.
    spec = TransformSpec(
        name="hard_hat",
        namespace="default",
        query="SELECT (",
    )
    # No external references block the delete.
    with patch.object(orch, "_validate_node_deletion", AsyncMock(return_value={})):
        results = await orch._delete_nodes([spec])

    assert len(results) == 1
    assert results[0].status == DeploymentResult.Status.SUCCESS
    assert results[0].operation == DeploymentResult.Operation.DELETE
    assert results[0].name == "default.hard_hat"
    assert results[0].change_tier == "major"
    assert results[0].semantic_fingerprint is None

    # The node row is gone.
    gone = (
        await session.execute(
            select(Node).where(Node.name == "default.hard_hat"),
        )
    ).scalar_one_or_none()
    assert gone is None


@pytest.mark.asyncio
async def test_deleted_node_result_carries_its_prior_fingerprint(
    session,
    current_user,
    mock_deployment_context,
):
    """A full (non-dry-run) deployment that drops a previously-deployed node
    reports that node's DELETE result with the fingerprint it had *before*
    deletion, not None (``_delete_nodes`` attaches it directly)."""
    # Avoid a bare Mock() for context.request, which _apply_cube_materialization_swaps
    # tries to dict()-ify for forwarded headers.
    mock_deployment_context.request = None
    namespace = "delete_fingerprint_test"
    initial_spec = DeploymentSpec(
        namespace=namespace,
        nodes=[
            SourceSpec(
                name="base",
                catalog="default",
                schema_="test",
                table="base",
                columns=[ColumnSpec(name="id", type="int")],
            ),
            TransformSpec(
                name="derived",
                query="SELECT id FROM ${prefix}base",
            ),
        ],
    )
    orch = DeploymentOrchestrator(
        deployment_spec=initial_spec,
        deployment_id="delete-fingerprint-initial",
        session=session,
        context=mock_deployment_context,
        dry_run=False,
    )
    # `_update_deployment_status` opens its own DB session via
    # `session_context`, unrelated to this test's fingerprint assertions.
    with patch(
        "datajunction_server.api.deployments.InProcessExecutor.update_status",
        AsyncMock(),
    ):
        initial_result = await orch.execute()
    derived_result = next(
        result
        for result in initial_result.results
        if result.name == f"{namespace}.derived"
    )
    assert derived_result.semantic_fingerprint is not None

    # Redeploy without the transform: it must be deleted.
    without_transform = DeploymentSpec(
        namespace=namespace,
        nodes=[initial_spec.nodes[0]],
    )
    orch2 = DeploymentOrchestrator(
        deployment_spec=without_transform,
        deployment_id="delete-fingerprint-followup",
        session=session,
        context=mock_deployment_context,
        dry_run=False,
    )
    with (
        patch.object(orch2, "_validate_node_deletion", AsyncMock(return_value={})),
        patch(
            "datajunction_server.api.deployments.InProcessExecutor.update_status",
            AsyncMock(),
        ),
    ):
        followup_result = await orch2.execute()

    delete_result = next(
        result
        for result in followup_result.results
        if result.name == f"{namespace}.derived"
    )
    assert delete_result.operation == DeploymentResult.Operation.DELETE
    assert delete_result.semantic_fingerprint == derived_result.semantic_fingerprint


def test_apply_semantic_fingerprints_delete_branch_uses_current_snapshot(
    sample_deployment_spec,
    session,
    current_user,
    mock_deployment_context,
):
    """``_apply_semantic_fingerprints``'s DELETE branch (a node result whose
    operation is DELETE gets its fingerprint from ``_current_semantic_fingerprints``,
    not ``_proposed_semantic_fingerprints``) isn't reachable through the real
    deployment flow today -- ``_delete_nodes`` attaches the fingerprint to its
    own results directly, and runs *after* this method in ``_execute_deployment_plan``.
    Call it directly against a hand-built deployed_results list to cover it."""
    orch = DeploymentOrchestrator(
        deployment_spec=sample_deployment_spec,
        deployment_id="apply-fingerprints-delete-branch",
        session=session,
        context=mock_deployment_context,
    )
    fingerprint = SemanticFingerprint(version=1, digest="a" * 64)
    orch._current_semantic_fingerprints = {"ns.deleted_node": fingerprint}
    orch._proposed_semantic_fingerprints = {}
    orch.deployed_results = [
        DeploymentResult(
            name="ns.deleted_node",
            deploy_type=DeploymentResult.Type.NODE,
            status=DeploymentResult.Status.SUCCESS,
            operation=DeploymentResult.Operation.DELETE,
        ),
    ]

    orch._apply_semantic_fingerprints()

    assert orch.deployed_results[0].semantic_fingerprint == fingerprint


@pytest.mark.asyncio
@pytest.mark.parametrize(("dry_run", "expects_lock"), [(True, False), (False, True)])
async def test_validate_node_deletion_only_locks_wet_runs(
    current_user,
    mock_deployment_context,
    dry_run,
    expects_lock,
):
    session = AsyncMock()
    session.execute.return_value = []
    orch = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
        deployment_id="delete-lock-test",
        session=session,
        context=mock_deployment_context,
        dry_run=dry_run,
    )

    await orch._validate_node_deletion(
        [TransformSpec(name="target", query="SELECT 1")],
    )

    stmt = session.execute.await_args.args[0]
    assert (stmt._for_update_arg is not None) is expects_lock


@pytest.mark.asyncio
async def test_delete_nodes_reports_referenced_and_missing(
    session,
    mock_deployment_context,
):
    """A referenced node is FAILED (blocked); a deletable-but-absent node is
    FAILED (not found). Covers both non-success branches without a real delete."""
    orch = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
        deployment_id="delete-test-2",
        session=session,
        context=mock_deployment_context,
        dry_run=False,
    )
    referenced = Mock()
    referenced.rendered_name = "default.referenced"
    absent = Mock()
    absent.rendered_name = "default.does_not_exist"
    orch._current_semantic_fingerprints = {
        "default.referenced": SemanticFingerprint(digest="b" * 64),
        "default.does_not_exist": SemanticFingerprint(digest="c" * 64),
    }

    with patch.object(
        orch,
        "_validate_node_deletion",
        AsyncMock(return_value={"default.referenced": ["default.consumer"]}),
    ):
        results = await orch._delete_nodes([referenced, absent])

    by_name = {r.name: r for r in results}
    assert by_name["default.referenced"].status == DeploymentResult.Status.FAILED
    assert "referenced by" in by_name["default.referenced"].message
    assert by_name["default.does_not_exist"].status == DeploymentResult.Status.FAILED
    assert "not found" in by_name["default.does_not_exist"].message
    assert all(result.change_tier == "major" for result in results)
    assert by_name["default.referenced"].semantic_fingerprint.digest == "b" * 64


class TestGenerateChangelog:
    """Unit tests for DeploymentOrchestrator._generate_changelog."""

    @pytest.mark.asyncio
    async def test_no_changed_fields_with_dimension_links(
        self,
        session,
        mock_deployment_context,
    ):
        """When an existing node has the same spec but non-empty dimension_links,
        _generate_changelog covers all three false branches:
          3012->3017  (col_change_notes is empty)
          3017->3033  (changed_fields is empty)
          3038        (dimension_links non-empty → appends 'Updated dimension_links')
        """
        dim_link = DimensionJoinLinkSpec(dimension_node="default.some_dim")
        transform_spec = TransformSpec(
            name="test_node",
            namespace="default",
            query=" SELECT  id\nFROM default.source_table ",
            dimension_links=[dim_link],
        )
        # existing_spec is identical — diff() will return []
        existing_spec = TransformSpec(
            name="test_node",
            namespace="default",
            query="SELECT id FROM default.source_table",
            dimension_links=[dim_link],
        )

        # Mock the existing Node object
        mock_existing = MagicMock()
        mock_existing.current.columns = []
        mock_existing.to_spec = AsyncMock(return_value=existing_spec)

        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
            deployment_id="changelog-test",
            session=session,
            context=mock_deployment_context,
            dry_run=True,
        )
        orchestrator.registry.nodes["default.test_node"] = mock_existing

        result = NodeValidationResult(
            spec=transform_spec,
            status=None,
            inferred_columns=[],
            errors=[],
            dependencies=[],
        )

        (
            changelog,
            changed_fields,
            change_tier,
        ) = await orchestrator._generate_changelog(result)

        assert changed_fields == []
        assert changelog == ["└─ Updated dimension_links"]
        assert change_tier == ChangeTier.NONE

    @pytest.mark.asyncio
    async def test_source_column_type_change_is_major(self):
        existing_spec = SourceSpec(
            name="source",
            namespace="test",
            catalog="catalog",
            schema_="schema",
            table="table",
            columns=[ColumnSpec(name="id", type="bigint")],
        )
        proposed = existing_spec.model_copy(deep=True)
        proposed.columns[0].type = "string"
        existing = MagicMock()
        existing.current.columns = []
        existing.to_spec = AsyncMock(return_value=existing_spec)
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
            deployment_id="source-changelog",
            session=MagicMock(),
            context=MagicMock(),
        )
        orchestrator.registry.nodes["test.source"] = existing
        result = NodeValidationResult(
            spec=proposed,
            status=NodeStatus.VALID,
            inferred_columns=proposed.columns,
            errors=[],
            dependencies=[],
        )

        changelog, changed_fields, tier = await orchestrator._generate_changelog(
            result,
        )

        assert changed_fields == ["columns"]
        assert tier == ChangeTier.MAJOR
        assert changelog[-1] == "└─ Updated columns"

    @pytest.mark.asyncio
    async def test_source_without_declared_columns_uses_inferred_columns(self):
        source_spec = SourceSpec(
            name="source",
            namespace="test",
            catalog="catalog",
            schema_="schema",
            table="table",
            columns=[],
        )
        existing = MagicMock()
        existing.current.columns = []
        existing.to_spec = AsyncMock(return_value=source_spec)
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
            deployment_id="source-inferred-columns",
            session=MagicMock(),
            context=MagicMock(),
        )
        orchestrator.registry.nodes["test.source"] = existing
        result = NodeValidationResult(
            spec=source_spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="id", type="bigint")],
            errors=[],
            dependencies=[],
        )

        changelog, changed_fields, tier = await orchestrator._generate_changelog(
            result,
        )

        assert changed_fields == []
        assert tier == ChangeTier.NONE
        assert changelog == []

    @pytest.mark.asyncio
    async def test_cube_column_change_uses_role_qualified_identity(
        self,
        session,
        mock_deployment_context,
    ):
        """A property change on one role must compare with that same role."""
        cube_spec = CubeSpec(
            name="role_cube",
            namespace="default",
            metrics=["default.metric"],
            dimensions=["default.date.date_id[ship]"],
            columns=[
                ColumnSpec(
                    name="default.date.date_id[ship]",
                    description="new description",
                ),
            ],
        )
        existing_column = Column(
            name="default.date.date_id",
            dimension_column="[ship]",
            description="old description",
        )
        existing_revision = MagicMock(
            type=NodeType.CUBE,
            columns=[existing_column],
        )
        existing = MagicMock(current=existing_revision)
        existing.to_spec = AsyncMock(return_value=cube_spec)

        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
            deployment_id="role-changelog-test",
            session=session,
            context=mock_deployment_context,
            dry_run=True,
        )
        orchestrator.registry.nodes["default.role_cube"] = existing
        result = NodeValidationResult(
            spec=cube_spec,
            status=NodeStatus.VALID,
            inferred_columns=cube_spec.rendered_columns,
            errors=[],
            dependencies=[],
        )

        (
            changelog,
            changed_fields,
            change_tier,
        ) = await orchestrator._generate_changelog(result)

        assert changed_fields == []
        assert changelog == ["└─ Set properties for 1 columns"]
        assert change_tier == ChangeTier.NONE


@pytest.mark.asyncio
async def test_execute_deployment_plan_runs_inside_caller_savepoint(
    session,
    current_user: User,
):
    """``_execute_deployment_plan`` no longer owns the SAVEPOINT — it runs
    inside the caller's (``execute``'s) SAVEPOINT. This test ensures the
    method does not raise or commit on its own when invoked directly with
    an empty plan, i.e. it's still safe to call without wrapping."""
    context = MagicMock(autospec=DeploymentContext)
    context.current_user = current_user
    context.save_history = AsyncMock()

    orchestrator = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
        deployment_id="wet-run-test",
        session=session,
        context=context,
        dry_run=False,
    )

    plan = DeploymentPlan(
        to_deploy=[],
        to_skip=[],
        to_delete=[],
        existing_specs={},
        node_graph={},
        external_deps=set(),
    )

    # Should return a downstream list without raising.
    downstream = await orchestrator._execute_deployment_plan(plan)
    assert downstream == []


@pytest.mark.asyncio
async def test_update_deployment_status_dry_run_noop(
    session,
    current_user: User,
    mock_deployment_context,
):
    """_update_deployment_status returns immediately when dry_run=True.

    Covers orchestrator.py line 298: if self.dry_run: return
    """
    orchestrator = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace="test", nodes=[]),
        deployment_id="dry-run-status-test",
        session=session,
        context=mock_deployment_context,
        dry_run=True,
    )
    # Should return without calling InProcessExecutor (no error = success)
    await orchestrator._update_deployment_status()


@pytest.mark.asyncio
async def test_dry_run_rolls_back_setup_phase_writes(
    session,
    current_user: User,
    mock_deployment_context,
):
    """Regression: ``execute`` must wrap ``_setup_deployment_resources`` in the
    dry-run SAVEPOINT so setup-phase INSERTs (namespaces, tags, owners,
    catalogs, attributes) roll back. Without this, a dry-run on a never-seen
    namespace would persist a ``NodeNamespace`` row even though the rest of
    the deployment rolled back — which is how ``.dryrun``-style orphaned
    namespaces were leaking into the DB.
    """
    from datajunction_server.database.namespace import NodeNamespace

    namespace_name = "dryrun_savepoint_leak_test"
    orchestrator = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace=namespace_name, nodes=[]),
        deployment_id="dry-run-rollback-test",
        session=session,
        context=mock_deployment_context,
        dry_run=True,
    )
    await orchestrator.execute()

    # Namespace must NOT be persisted — the dry-run SAVEPOINT rolled it back.
    existing = (
        await session.execute(
            select(NodeNamespace).where(NodeNamespace.namespace == namespace_name),
        )
    ).scalar_one_or_none()
    assert existing is None, (
        f"dry-run left NodeNamespace({namespace_name!r}) persisted — "
        "setup-phase writes escaped the SAVEPOINT"
    )


class TestClassifyParents:
    """Unit tests for DeploymentOrchestrator._classify_parents.

    Covers parity gaps with the single-node validation path:
      - derived metrics drop non-metric resolutions and never emit MissingParent
      - regular queries emit MissingParent for unresolved ast.Table names
      - regular queries keep all resolved Node objects as parents regardless of type
    """

    @staticmethod
    def _make_node(name: str, node_type):
        from datajunction_server.models.node_type import NodeType as _NT

        node = MagicMock()
        node.name = name
        node.type = node_type if isinstance(node_type, _NT) else _NT(node_type)
        return node

    def test_regular_query_unresolved_names_become_missing_parents(self):
        """Transform whose ast.Table ref is absent from dependency_nodes emits a
        MissingParent entry, preserving the single-node path's behavior."""
        spec = TransformSpec(
            name="t",
            namespace="default",
            query="SELECT a FROM default.missing_src",
        )
        resolved, missing = DeploymentOrchestrator._classify_parents(
            spec,
            dep_names=["default.missing_src"],
            dependency_nodes={},
        )
        assert resolved == []
        assert missing == ["default.missing_src"]

    def test_regular_query_resolved_parents_kept_regardless_of_type(self):
        """A transform that references a source returns the source Node as a parent."""
        from datajunction_server.models.node_type import NodeType as _NT

        src = self._make_node("default.src", _NT.SOURCE)
        spec = TransformSpec(
            name="t",
            namespace="default",
            query="SELECT a FROM default.src",
        )
        resolved, missing = DeploymentOrchestrator._classify_parents(
            spec,
            dep_names=["default.src"],
            dependency_nodes={"default.src": src},
        )
        assert resolved == [src]
        assert missing == []

    def test_derived_metric_drops_non_metric_resolutions(self):
        """Derived metric that references a dim-attribute like `ns.dim.col` must
        not store the dim as a parent — dim-attribute refs aren't SQL parents."""
        from datajunction_server.models.node_type import NodeType as _NT

        metric_a = self._make_node("default.metric_a", _NT.METRIC)
        dim_x = self._make_node("default.dim_x", _NT.DIMENSION)
        spec = MetricSpec(
            name="derived",
            namespace="default",
            query="SELECT default.metric_a * 2 + default.dim_x.year",
        )
        # extract_node_graph emits both full id and parent-path candidates
        dep_names = [
            "default.metric_a",
            "default.dim_x.year",
            "default.dim_x",
        ]
        dependency_nodes = {
            "default.metric_a": metric_a,
            "default.dim_x": dim_x,
        }
        resolved, missing = DeploymentOrchestrator._classify_parents(
            spec,
            dep_names,
            dependency_nodes,
        )
        assert resolved == [metric_a]
        # Derived metrics never emit MissingParent rows — speculative prefix
        # candidates aren't genuine references.
        assert missing == []

    def test_derived_metric_never_emits_missing_parents(self):
        """Even when a derived metric's candidate resolves to nothing, no
        MissingParent is recorded (candidates are speculative prefix expansions)."""
        spec = MetricSpec(
            name="derived",
            namespace="default",
            query="SELECT default.metric_a / default.metric_b",
        )
        resolved, missing = DeploymentOrchestrator._classify_parents(
            spec,
            dep_names=["default.metric_a", "default.metric_b"],
            dependency_nodes={},
        )
        assert resolved == []
        assert missing == []

    def test_metric_with_from_clause_treated_as_regular(self):
        """A metric whose query has a FROM clause is NOT a derived metric and
        follows the regular-query path (emit MissingParent for unresolved refs)."""
        spec = MetricSpec(
            name="std_metric",
            namespace="default",
            query="SELECT SUM(amount) FROM default.missing_fact",
        )
        resolved, missing = DeploymentOrchestrator._classify_parents(
            spec,
            dep_names=["default.missing_fact"],
            dependency_nodes={},
        )
        assert resolved == []
        assert missing == ["default.missing_fact"]


class TestCreateOrUpdateDimensionJoinLink:
    """Tests for create_or_update_dimension_join_link idempotency."""

    @pytest.mark.asyncio
    async def test_exact_match_returns_refresh(
        self,
        session,
        mock_deployment_context,
    ):
        """When a dimension link already exists with identical fields,
        create_or_update_dimension_join_link should return REFRESH (noop)
        without modifying the link."""
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
            deployment_id="idempotency-test",
            session=session,
            context=mock_deployment_context,
        )

        # Create mock dimension node
        dim_node = MagicMock()
        dim_node.name = "default.date_dim"
        dim_node.id = 42

        # Create a mock node revision with an existing dimension link
        existing_link = MagicMock()
        existing_link.dimension = dim_node
        existing_link.role = None
        existing_link.join_sql = "t.date_id = default.date_dim.dateint"
        existing_link.join_type = JoinType.LEFT
        existing_link.join_cardinality = JoinCardinality.MANY_TO_ONE
        existing_link.default_value = None
        existing_link.default_values = None
        existing_link.spark_hints = None

        node_revision = MagicMock()
        node_revision.dimension_links = [existing_link]
        node_revision.name = "default.my_transform"

        link_input = JoinLinkInput(
            dimension_node="default.date_dim",
            join_on="t.date_id = default.date_dim.dateint",
            join_type=JoinType.LEFT,
        )

        result_link, activity = await orchestrator.create_or_update_dimension_join_link(
            node_revision=node_revision,
            dimension_node=dim_node,
            link_input=link_input,
            join_type=JoinType.LEFT,
        )

        assert activity == ActivityType.REFRESH
        assert result_link is existing_link

    @pytest.mark.asyncio
    async def test_multiple_links_same_dimension_no_role_idempotent(
        self,
        session,
        mock_deployment_context,
    ):
        """Two links to the same dimension with role=None but different join_sql
        should both return REFRESH on re-deploy (no reshuffling)."""
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
            deployment_id="multi-link-test",
            session=session,
            context=mock_deployment_context,
        )

        dim_node = MagicMock()
        dim_node.name = "default.date_dim"
        dim_node.id = 42

        # Two links to the same dimension, different join_sql, both role=None
        link_epoch = MagicMock()
        link_epoch.dimension = dim_node
        link_epoch.role = None
        link_epoch.join_sql = "t.epoch_date = default.date_dim.dateint"
        link_epoch.join_type = JoinType.INNER
        link_epoch.join_cardinality = JoinCardinality.MANY_TO_ONE
        link_epoch.default_value = None
        link_epoch.default_values = None
        link_epoch.spark_hints = None

        link_region = MagicMock()
        link_region.dimension = dim_node
        link_region.role = None
        link_region.join_sql = "t.region_date = default.date_dim.dateint"
        link_region.join_type = JoinType.INNER
        link_region.join_cardinality = JoinCardinality.MANY_TO_ONE
        link_region.default_value = None
        link_region.default_values = None
        link_region.spark_hints = None

        node_revision = MagicMock()
        node_revision.dimension_links = [link_epoch, link_region]
        node_revision.name = "default.my_transform"

        # Re-deploy first link (region_date)
        link_input_region = JoinLinkInput(
            dimension_node="default.date_dim",
            join_on="t.region_date = default.date_dim.dateint",
            join_type=JoinType.INNER,
        )
        result1, activity1 = await orchestrator.create_or_update_dimension_join_link(
            node_revision=node_revision,
            dimension_node=dim_node,
            link_input=link_input_region,
            join_type=JoinType.INNER,
        )
        assert activity1 == ActivityType.REFRESH
        assert result1 is link_region

        # Re-deploy second link (epoch_date)
        link_input_epoch = JoinLinkInput(
            dimension_node="default.date_dim",
            join_on="t.epoch_date = default.date_dim.dateint",
            join_type=JoinType.INNER,
        )
        result2, activity2 = await orchestrator.create_or_update_dimension_join_link(
            node_revision=node_revision,
            dimension_node=dim_node,
            link_input=link_input_epoch,
            join_type=JoinType.INNER,
        )
        assert activity2 == ActivityType.REFRESH
        assert result2 is link_epoch

    @pytest.mark.asyncio
    async def test_single_candidate_gets_updated(
        self,
        session,
        mock_deployment_context,
    ):
        """When there's exactly one link matching (dimension, role) but with
        different join_sql, it should be updated (not duplicated)."""
        orchestrator = DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(namespace="default", nodes=[]),
            deployment_id="update-test",
            session=session,
            context=mock_deployment_context,
        )

        dim_node = MagicMock()
        dim_node.name = "default.date_dim"
        dim_node.id = 42

        existing_link = MagicMock()
        existing_link.dimension = dim_node
        existing_link.role = None
        existing_link.join_sql = "t.old_date = default.date_dim.dateint"
        existing_link.join_type = JoinType.LEFT
        existing_link.join_cardinality = JoinCardinality.MANY_TO_ONE
        existing_link.default_value = None
        existing_link.default_values = None
        existing_link.spark_hints = None

        node_revision = MagicMock()
        node_revision.dimension_links = [existing_link]
        node_revision.name = "default.my_transform"

        link_input = JoinLinkInput(
            dimension_node="default.date_dim",
            join_on="t.new_date = default.date_dim.dateint",
            join_type=JoinType.LEFT,
        )

        result_link, activity = await orchestrator.create_or_update_dimension_join_link(
            node_revision=node_revision,
            dimension_node=dim_node,
            link_input=link_input,
            join_type=JoinType.LEFT,
        )

        assert activity == ActivityType.UPDATE
        assert result_link is existing_link
        assert existing_link.join_sql == "t.new_date = default.date_dim.dateint"


class TestSqlalchemyHelpers:
    """Coverage for the SQLAlchemy reflection helpers added for the system catalog."""

    def test_sqlalchemy_to_dj_type_known_types(self):
        """Each SQLAlchemy type maps to the expected DJ type string."""
        from sqlalchemy import (
            JSON,
            BigInteger,
            Boolean,
            Date,
            DateTime,
            Float,
            Integer,
            Interval,
            Numeric,
            SmallInteger,
            String,
            Text,
            Time,
        )
        from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID

        from datajunction_server.internal.deployment.orchestrator import (
            _sqlalchemy_to_dj_type,
        )

        cases = [
            (BigInteger(), "bigint"),
            (Integer(), "int"),
            (SmallInteger(), "int"),
            (Numeric(), "double"),
            (Float(), "double"),
            (Boolean(), "boolean"),
            (DateTime(), "timestamp"),
            (Date(), "date"),
            (Time(), "string"),
            (Interval(), "string"),
            (UUID(), "string"),
            (JSON(), "string"),
            (JSONB(), "string"),
            (Text(), "string"),
            (String(), "string"),
            (ARRAY(Integer()), "string"),
        ]
        for sa_type, expected in cases:
            assert _sqlalchemy_to_dj_type(sa_type) == expected, sa_type

    def test_sqlalchemy_to_dj_type_unknown_defaults_to_string(self):
        """Anything we don't recognize falls back to ``string``."""
        from datajunction_server.internal.deployment.orchestrator import (
            _sqlalchemy_to_dj_type,
        )

        class WeirdType:
            pass

        assert _sqlalchemy_to_dj_type(WeirdType()) == "string"

    @pytest.mark.asyncio
    async def test_reflect_columns_via_sqlalchemy_against_live_session(
        self,
        module__session,
    ):
        """
        Smoke-test ``_reflect_columns_via_sqlalchemy`` against the live test
        session. We point it at a known DJ metadata table (``node``) and
        verify it returns a non-empty list of Column objects with names.
        """
        from datajunction_server.internal.deployment.orchestrator import (
            _reflect_columns_via_sqlalchemy,
        )

        result = await _reflect_columns_via_sqlalchemy(
            module__session,
            [("dj_metadata", "public", "node")],
        )
        cols = result[("dj_metadata", "public", "node")]
        assert len(cols) > 0
        col_names = {c.name for c in cols}
        # ``node`` always has these regardless of schema drift.
        assert "id" in col_names
        assert "name" in col_names

    @pytest.mark.asyncio
    async def test_reflect_columns_via_sqlalchemy_handles_missing_table(
        self,
        module__session,
    ):
        """Reflection for a non-existent table returns an empty list (no raise)."""
        from datajunction_server.internal.deployment.orchestrator import (
            _reflect_columns_via_sqlalchemy,
        )

        result = await _reflect_columns_via_sqlalchemy(
            module__session,
            [("dj_metadata", "public", "no_such_table_xyz")],
        )
        assert result[("dj_metadata", "public", "no_such_table_xyz")] == []


@pytest.mark.asyncio
async def test_auto_register_sources_uses_sqlalchemy_for_system_catalog(
    session,
    current_user: User,
):
    """
    When the auto-register target is the system catalog, the orchestrator
    reflects via SQLAlchemy rather than the query service. Covers the
    system-catalog branch in ``_auto_register_sources``.
    """
    from datajunction_server.utils import get_settings

    settings = get_settings()
    system_catalog_name = settings.seed_setup.system_catalog_name

    # The system catalog is seeded by ``seed_default_catalogs`` at app
    # startup; if the test session hasn't been initialised that way, add it.
    existing = (
        await session.execute(
            select(Catalog).where(Catalog.name == system_catalog_name),
        )
    ).scalar_one_or_none()
    if existing is None:
        session.add(Catalog(name=system_catalog_name))
        await session.commit()

    # Query service client must exist (the branch is gated on it), but we
    # never hit its methods — the system-catalog branch reflects directly.
    mock_query_client = Mock()
    mock_query_client.get_columns_for_tables_batch = AsyncMock(
        side_effect=AssertionError(
            "Should not call query service for system catalog",
        ),
    )

    context = DeploymentContext(
        current_user=current_user,
        request=Mock(headers={}),
        query_service_client=mock_query_client,
        background_tasks=Mock(),
        cache=Mock(),
    )

    deployment_spec = DeploymentSpec(
        namespace="test_sys",
        nodes=[],
        auto_register_sources=True,
    )

    orchestrator = DeploymentOrchestrator(
        deployment_id="test-system-deployment",
        deployment_spec=deployment_spec,
        session=session,
        context=context,
    )

    # ``node`` is a well-known table in the DJ metadata DB; SQLAlchemy can
    # introspect it directly via the session.
    result = await orchestrator._auto_register_sources(
        [f"{system_catalog_name}.public.node"],
    )

    assert len(result) == 1
    spec = result[0]
    assert spec.name == f"{system_catalog_name}.public.node"
    assert spec.catalog == system_catalog_name
    col_names = {c.name for c in (spec.columns or [])}
    # ``node`` always has these columns.
    assert {"id", "name"} <= col_names
    # The query service must NOT have been called.
    mock_query_client.get_columns_for_tables_batch.assert_not_called()


# -------------------------------------------------------------------------
# Legacy/structured unit bridging in the orchestrator metric-deploy path.
# -------------------------------------------------------------------------


class TestReconcileMetricUnit:
    """
    Tests for `_resolve_metric_unit` and `_derive_legacy_unit_for_storage`.
    These bridge the legacy `MetricSpec.unit_enum` (from YAML `unit: dollar`
    or API `metric_metadata.unit`) and the structured `column.unit` so users
    on either input shape end up with consistent storage.

    Called as unbound methods with a MagicMock for self — the helpers don't
    touch self state, they just operate on the spec and column.
    """

    @staticmethod
    def _make_spec(unit: MetricUnit | dict | None = None) -> MetricSpec:
        kwargs: dict = {
            "name": "m",
            "namespace": "default",
            "query": "SELECT 1",
        }
        if unit is not None:
            kwargs["unit"] = unit
        return MetricSpec(**kwargs)

    @staticmethod
    def _resolve(spec: MetricSpec, column_unit: dict | None) -> dict | None:
        """Resolve and convert to canonical dict so tests can assert against
        plain dict literals. The resolver itself returns Unit; we coerce to
        dict here for assertion readability."""
        from datajunction_server.models.unit import unit_to_dict

        return unit_to_dict(
            DeploymentOrchestrator._resolve_metric_unit(
                MagicMock(),
                spec,
                column_unit,
            ),
        )

    def test_legacy_only_resolves_to_translated_dict(self):
        spec = self._make_spec(unit=MetricUnit.DOLLAR)
        assert self._resolve(spec, None) == {"kind": "currency", "code": "USD"}

    def test_structured_only_resolves_to_column_unit(self):
        spec = self._make_spec()  # no legacy unit
        assert self._resolve(spec, {"kind": "percentage"}) == {"kind": "percentage"}

    def test_both_set_structured_wins_and_warns(self, caplog):
        import logging

        spec = self._make_spec(unit=MetricUnit.DOLLAR)
        with caplog.at_level(
            logging.WARNING,
            logger="datajunction_server.internal.deployment.orchestrator",
        ):
            resolved = self._resolve(spec, {"kind": "currency", "code": "EUR"})
        assert resolved == {"kind": "currency", "code": "EUR"}
        assert any(
            "sets both metric_metadata.unit" in rec.message for rec in caplog.records
        )

    def test_neither_set_resolves_to_none(self):
        spec = self._make_spec()
        assert self._resolve(spec, None) is None

    def test_unknown_legacy_resolves_to_none(self):
        # MetricUnit.UNKNOWN translates to None — should not produce any unit.
        spec = self._make_spec(unit=MetricUnit.UNKNOWN)
        assert self._resolve(spec, None) is None

    def test_unitless_legacy_preserves_distinction(self):
        # UNITLESS → {kind: unitless} (explicitly no unit), not None.
        spec = self._make_spec(unit=MetricUnit.UNITLESS)
        assert self._resolve(spec, None) == {"kind": "unitless"}

    def test_metric_level_structured_overrides_legacy(self):
        spec = self._make_spec(unit={"kind": "currency", "code": "EUR"})
        spec.unit_enum = MetricUnit.DOLLAR  # ignored when structured is set
        assert self._resolve(spec, None) == {"kind": "currency", "code": "EUR"}

    def test_metric_level_structured_overrides_column_unit_with_warning(self, caplog):
        import logging

        spec = self._make_spec(unit={"kind": "currency", "code": "EUR"})
        with caplog.at_level(
            logging.WARNING,
            logger="datajunction_server.internal.deployment.orchestrator",
        ):
            resolved = self._resolve(spec, {"kind": "percentage"})
        assert resolved == {"kind": "currency", "code": "EUR"}
        assert any("metric-level value wins" in rec.message for rec in caplog.records)

    def test_metric_level_structured_matching_column_unit_no_warning(self, caplog):
        # When metric-level structured equals columns[].unit, no warning fires.
        import logging

        same = {"kind": "currency", "code": "USD"}
        spec = self._make_spec(unit=dict(same))
        with caplog.at_level(
            logging.WARNING,
            logger="datajunction_server.internal.deployment.orchestrator",
        ):
            resolved = self._resolve(spec, dict(same))
        assert resolved == same
        assert not any(
            "metric-level value wins" in rec.message for rec in caplog.records
        )

    def test_metric_level_structured_warns_when_combined_with_legacy(self, caplog):
        import logging

        spec = self._make_spec(unit=MetricUnit.DOLLAR)
        # Override the unit_structured field directly to simulate "both
        # fields set" — production code wouldn't normally set both at once,
        # but the resolver must handle it gracefully.
        from datajunction_server.models.unit import AtomicUnit, UnitKind

        spec.unit_structured = AtomicUnit(kind=UnitKind.CURRENCY, code="EUR")
        with caplog.at_level(
            logging.WARNING,
            logger="datajunction_server.internal.deployment.orchestrator",
        ):
            resolved = self._resolve(spec, None)
        assert resolved == {"kind": "currency", "code": "EUR"}
        assert any(
            "structured value wins" in rec.message and "legacy" in rec.message
            for rec in caplog.records
        )


class TestDeriveLegacyUnitForStorage:
    """
    Tests for `_derive_legacy_unit_for_storage`, the reverse half of the
    bridge: reads the canonical `column.unit` and returns the value to
    dual-write to `metricmetadata.unit`. Returns None when the structured
    value has no legacy equivalent.
    """

    @staticmethod
    def _spec(unit: MetricUnit | None = None) -> MetricSpec:
        kwargs: dict = {"name": "m", "namespace": "default", "query": "SELECT 1"}
        if unit is not None:
            kwargs["unit"] = unit
        return MetricSpec(**kwargs)

    @staticmethod
    def _col(unit: dict | None) -> Column:
        return Column(name="value", type=None, order=0, unit=unit)

    def test_structured_with_legacy_equivalent_returns_enum(self):
        col = self._col({"kind": "currency", "code": "USD"})
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(),
            col,
        )
        assert result == MetricUnit.DOLLAR

    def test_non_usd_currency_returns_none(self):
        col = self._col({"kind": "currency", "code": "EUR"})
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(),
            col,
        )
        assert result is None

    def test_compound_returns_none(self):
        col = self._col(
            {
                "numerator": {"kind": "count"},
                "denominator": {"kind": "time", "code": "s"},
            },
        )
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(),
            col,
        )
        assert result is None

    def test_data_size_returns_none(self):
        col = self._col({"kind": "data_size", "code": "MB"})
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(),
            col,
        )
        assert result is None

    def test_count_with_code_returns_none(self):
        col = self._col({"kind": "count", "code": "clicks"})
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(),
            col,
        )
        assert result is None

    def test_no_structured_falls_back_to_spec_legacy(self):
        # When column.unit is None, fall back to whatever the legacy spec
        # field held (covers the rare case where _reconcile didn't run).
        col = self._col(None)
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(unit=MetricUnit.HOUR),
            col,
        )
        assert result == MetricUnit.HOUR

    def test_no_structured_no_legacy_returns_none(self):
        col = self._col(None)
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(),
            col,
        )
        assert result is None

    def test_no_column_returns_spec_legacy(self):
        result = DeploymentOrchestrator._derive_legacy_unit_for_storage(
            MagicMock(),
            self._spec(unit=MetricUnit.SECOND),
            None,
        )
        assert result == MetricUnit.SECOND


class TestSwapCubeMaterializations:
    """
    Which cubes a version swap rebuilt, and so which start on an empty datasource.
    """

    @pytest.mark.asyncio
    async def test_a_swap_that_rebuilt_nothing(self, orchestrator):
        """
        A swap that supersedes without rebuilding keeps the datasource the cube
        already has, so the cube is not one a coverage backfill has to fill.
        """
        old_revision = MagicMock(name="old")
        new_revision = MagicMock()
        new_revision.name = "default.a_cube"
        swap = CubeMaterializationSwap(
            cube_name="default.a_cube",
            previous_version="v1.0",
            new_revision_id=7,
            new_version="v1.1",
            rebuilt_names=[],
            superseded=[],
        )
        with (
            patch(
                "datajunction_server.internal.deployment.orchestrator."
                "swap_cube_materializations",
                AsyncMock(return_value=swap),
            ),
            patch(
                "datajunction_server.internal.deployment.orchestrator."
                "is_non_trivial_cube_change",
                AsyncMock(return_value=False),
            ),
        ):
            await orchestrator._swap_cube_materializations(
                {"default.a_cube": old_revision},
                [new_revision],
            )

        assert orchestrator._rebuilt_cubes == set()
        assert orchestrator._cube_materialization_swaps == [swap]


class TestApplyCubeMaterializationSwaps:
    """
    Reporting on the query service's answer to a cube materialization push.

    The push happens after the deploy commits, and until it was reported a query
    service that rejected it left the deployment claiming success.
    """

    @staticmethod
    def _swap(
        cube_name: str,
        rebuilt_names: list[str],
        backfill: tuple[date, date] | None = None,
    ) -> CubeMaterializationSwap:
        return CubeMaterializationSwap(
            cube_name=cube_name,
            previous_version="v1.0",
            new_revision_id=7,
            new_version="v1.1",
            rebuilt_names=rebuilt_names,
            superseded=[],
            backfill=(
                CoverageBackfill(
                    span=backfill,
                    materialization_id=7,
                    column_name="date_id",
                )
                if backfill
                else None
            ),
        )

    @staticmethod
    def _result(name: str) -> DeploymentResult:
        """The success reconciliation appends before the push is attempted."""
        return DeploymentResult(
            name=name,
            deploy_type=DeploymentResult.Type.MATERIALIZATION,
            status=DeploymentResult.Status.SUCCESS,
            operation=DeploymentResult.Operation.CREATE,
            message="cube materialization on schedule @daily",
        )

    @pytest.mark.asyncio
    async def test_rejected_push_fails_the_reported_materialization(
        self,
        orchestrator,
    ):
        """
        A rejection turns the cube's already-reported success into a failure that
        repeats the query service's message word for word, while an unrelated cube
        that pushed cleanly keeps its success.
        """
        orchestrator.context.request = None
        rejection = (
            "User `dj` does not own data project `analytics`; Jenkins job "
            "`analytics-a_cube` cannot write `prodhive.analytics.a_cube`"
        )
        orchestrator._cube_materialization_swaps = [
            self._swap("default.a_cube", ["druid_cube__full__a_cube"]),
            self._swap("default.b_cube", ["druid_cube__full__b_cube"]),
        ]
        orchestrator.deployed_results = [
            self._result("default.a_cube"),
            self._result("default.b_cube"),
        ]

        with patch(
            "datajunction_server.internal.deployment.orchestrator."
            "apply_cube_materialization_swap",
            new=AsyncMock(
                side_effect=[
                    CubeMaterializationSwapOutcome(
                        cube_name="default.a_cube",
                        materialization_names=["druid_cube__full__a_cube"],
                        scheduled=False,
                        error=rejection,
                    ),
                    CubeMaterializationSwapOutcome(
                        cube_name="default.b_cube",
                        materialization_names=["druid_cube__full__b_cube"],
                        scheduled=True,
                    ),
                ],
            ),
        ):
            await orchestrator._apply_cube_materialization_swaps()

        assert orchestrator.deployed_results == [
            DeploymentResult(
                name="default.a_cube",
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.FAILED,
                operation=DeploymentResult.Operation.CREATE,
                message=(
                    "Cube `default.a_cube`: the query service rejected the request "
                    f"to schedule its materialization: {rejection}"
                ),
            ),
            self._result("default.b_cube"),
        ]

    @pytest.mark.asyncio
    async def test_rejected_push_matched_by_materialization_name(
        self,
        orchestrator,
    ):
        """
        A result recorded under the materialization's own name rather than the
        cube's is still the result the failure belongs on.
        """
        orchestrator.context.request = None
        orchestrator._cube_materialization_swaps = [
            self._swap("default.a_cube", ["druid_cube__full__a_cube"]),
        ]
        orchestrator.deployed_results = [self._result("druid_cube__full__a_cube")]

        with patch(
            "datajunction_server.internal.deployment.orchestrator."
            "apply_cube_materialization_swap",
            new=AsyncMock(
                return_value=CubeMaterializationSwapOutcome(
                    cube_name="default.a_cube",
                    materialization_names=["druid_cube__full__a_cube"],
                    scheduled=False,
                    error="unreachable",
                ),
            ),
        ):
            await orchestrator._apply_cube_materialization_swaps()

        assert orchestrator.deployed_results == [
            DeploymentResult(
                name="druid_cube__full__a_cube",
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.FAILED,
                operation=DeploymentResult.Operation.CREATE,
                message=(
                    "Cube `default.a_cube`: the query service rejected the request "
                    "to schedule its materialization: unreachable"
                ),
            ),
        ]

    @pytest.mark.asyncio
    async def test_rejected_push_with_nothing_to_correct_is_still_reported(
        self,
        orchestrator,
    ):
        """
        A revision swap the deployment never reported a materialization for -- a
        cube rebuilt because its definition moved, not because it declared a block
        -- gets a result of its own rather than being dropped.
        """
        orchestrator.context.request = None
        orchestrator._cube_materialization_swaps = [
            self._swap("default.a_cube", ["druid_cube__full__a_cube"]),
        ]
        node_result = DeploymentResult(
            name="default.a_cube",
            deploy_type=DeploymentResult.Type.NODE,
            status=DeploymentResult.Status.SUCCESS,
            operation=DeploymentResult.Operation.UPDATE,
            message="Updated cube (v1.1)",
        )
        orchestrator.deployed_results = [node_result]

        with patch(
            "datajunction_server.internal.deployment.orchestrator."
            "apply_cube_materialization_swap",
            new=AsyncMock(
                return_value=CubeMaterializationSwapOutcome(
                    cube_name="default.a_cube",
                    materialization_names=["druid_cube__full__a_cube"],
                    scheduled=False,
                    error="403 Forbidden",
                ),
            ),
        ):
            await orchestrator._apply_cube_materialization_swaps()

        assert orchestrator.deployed_results == [
            node_result,
            DeploymentResult(
                name="default.a_cube",
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.FAILED,
                operation=DeploymentResult.Operation.UNKNOWN,
                message=(
                    "Cube `default.a_cube`: the query service rejected the request "
                    "to schedule its materialization: 403 Forbidden"
                ),
            ),
        ]

    @pytest.mark.asyncio
    async def test_backfill_is_reported_with_its_run_count(self, orchestrator):
        """
        A launched backfill is reported with the runs it costs -- never capped, so
        a wide span still runs and a mistyped `from` is visible at deploy time
        rather than at billing time.
        """
        orchestrator.context.request = None
        orchestrator._cube_materialization_swaps = [
            self._swap(
                "default.a_cube",
                [],
                backfill=(date(2024, 1, 1), date(2024, 6, 30)),
            ),
        ]

        with patch(
            "datajunction_server.internal.deployment.orchestrator."
            "apply_cube_materialization_swap",
            new=AsyncMock(
                return_value=CubeMaterializationSwapOutcome(
                    cube_name="default.a_cube",
                    materialization_names=[],
                    scheduled=True,
                    backfill_span=(date(2024, 1, 1), date(2024, 6, 30)),
                ),
            ),
        ):
            await orchestrator._apply_cube_materialization_swaps()

        assert orchestrator.deployed_results == [
            DeploymentResult(
                name="default.a_cube",
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.SUCCESS,
                operation=DeploymentResult.Operation.CREATE,
                message="backfilling 2024-01-01 to 2024-06-30, 182 partition runs",
            ),
        ]
        assert orchestrator.warnings == []

    @pytest.mark.asyncio
    async def test_a_refused_backfill_is_warned_about(self, orchestrator):
        """
        A cube left with days it declares and does not hold is worth a warning of
        its own: the materialization is running, so nothing else says so.
        """
        orchestrator.context.request = None
        orchestrator._cube_materialization_swaps = [
            self._swap(
                "default.a_cube",
                [],
                backfill=(date(2024, 1, 1), date(2024, 6, 30)),
            ),
        ]

        with patch(
            "datajunction_server.internal.deployment.orchestrator."
            "apply_cube_materialization_swap",
            new=AsyncMock(
                return_value=CubeMaterializationSwapOutcome(
                    cube_name="default.a_cube",
                    materialization_names=[],
                    scheduled=True,
                    backfill_error="429 Too Many Requests",
                ),
            ),
        ):
            await orchestrator._apply_cube_materialization_swaps()

        assert orchestrator.deployed_results == []
        assert orchestrator.warnings == [
            DJError(
                code=ErrorCode.QUERY_SERVICE_ERROR,
                message=(
                    "Cube `default.a_cube`: the query service refused the "
                    "backfill: 429 Too Many Requests"
                ),
            ),
        ]

    @pytest.mark.asyncio
    async def test_an_unrecorded_backfill_is_warned_about(self, orchestrator):
        """
        The backfill is running, so it is reported as launched, but nothing wrote
        it down -- and the next deploy will ask for the same days again.
        """
        orchestrator.context.request = None
        orchestrator._cube_materialization_swaps = [
            self._swap(
                "default.a_cube",
                [],
                backfill=(date(2024, 1, 1), date(2024, 1, 2)),
            ),
        ]

        with patch(
            "datajunction_server.internal.deployment.orchestrator."
            "apply_cube_materialization_swap",
            new=AsyncMock(
                return_value=CubeMaterializationSwapOutcome(
                    cube_name="default.a_cube",
                    materialization_names=[],
                    scheduled=True,
                    backfill_span=(date(2024, 1, 1), date(2024, 1, 2)),
                    backfill_record_error="connection reset",
                ),
            ),
        ):
            await orchestrator._apply_cube_materialization_swaps()

        assert orchestrator.deployed_results == [
            DeploymentResult(
                name="default.a_cube",
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.SUCCESS,
                operation=DeploymentResult.Operation.CREATE,
                message="backfilling 2024-01-01 to 2024-01-02, 2 partition runs",
            ),
        ]
        assert orchestrator.warnings == [
            DJError(
                code=ErrorCode.QUERY_SERVICE_ERROR,
                message=(
                    "Cube `default.a_cube`: DJ could not record the backfill it "
                    "launched: connection reset"
                ),
            ),
        ]


class TestPlanCoverageBackfill:
    """
    Deciding what a cube's declared `coverage:` still owes it.

    A datasource this deploy minted is empty and needs the whole span; one the
    cube already has needs only the days before what availability reports.
    """

    @staticmethod
    async def _cube(
        session,
        current_user,
        min_temporal_partition: list[str] | None = None,
        partitioned: bool = True,
        name: str = "default.a_cube",
    ) -> tuple[NodeRevision, Materialization]:
        """A stored cube revision and the materialization it is served by."""
        columns = [
            Column(
                name="date_id",
                display_name="date_id",
                type=StringType(),
                partition=Partition(
                    type_=PartitionType.TEMPORAL,
                    granularity=Granularity.DAY,
                    format="yyyyMMdd",
                ),
                order=0,
            ),
        ]
        node = Node(
            name=name,
            type=NodeType.CUBE,
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        revision = NodeRevision(
            name=name,
            node=node,
            version="v1.0",
            type=NodeType.CUBE,
            created_by_id=current_user.id,
            columns=columns if partitioned else [],
            availability=(
                AvailabilityState(
                    catalog="default",
                    table="a_cube",
                    valid_through_ts=0,
                    min_temporal_partition=min_temporal_partition,
                )
                if min_temporal_partition is not None
                else None
            ),
        )
        materialization = Materialization(
            node_revision=revision,
            name="druid_cube__full__date_id",
            schedule="@daily",
            config={},
        )
        session.add(materialization)
        await session.commit()
        return revision, materialization

    @staticmethod
    async def _recorded(session, materialization: Materialization) -> list[list]:
        """The backfill specs stored against a materialization."""
        return list(
            (
                await session.execute(
                    select(Backfill.spec).where(
                        Backfill.materialization_id == materialization.id,
                    ),
                )
            )
            .scalars()
            .all(),
        )

    @staticmethod
    def _block(**coverage) -> MaterializationSpec:
        return MaterializationSpec(schedule="@daily", coverage=coverage)

    @staticmethod
    async def _plan(
        orchestrator,
        revision: NodeRevision,
        block: MaterializationSpec,
        materialization: Materialization,
        active_names: set[str],
        branch: bool = False,
    ) -> None:
        with patch(
            "datajunction_server.internal.deployment.orchestrator."
            "get_git_info_for_namespace",
            new=AsyncMock(return_value={"is_default_branch": not branch}),
        ):
            await orchestrator._plan_coverage_backfill(
                revision,
                block,
                materialization,
                active_names,
            )

    @staticmethod
    def _queued(orchestrator) -> list[CoverageBackfill | None]:
        return [swap.backfill for swap in orchestrator._cube_materialization_swaps]

    @staticmethod
    def _spans(orchestrator) -> list[tuple[date, date]]:
        return [swap.backfill.span for swap in orchestrator._cube_materialization_swaps]

    @pytest.mark.asyncio
    async def test_gap_before_the_covered_start(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """
        A cube that already holds data back to March is short everything the
        declared span asks for before it, and that is what gets queued.
        """
        revision, materialization = await self._cube(
            session,
            current_user,
            min_temporal_partition=["20250301"],
        )

        await self._plan(
            orchestrator,
            revision,
            self._block(**{"from": date(2024, 1, 1)}),
            materialization,
            {materialization.name},
        )

        assert self._queued(orchestrator) == [
            CoverageBackfill(
                span=(date(2024, 1, 1), date(2025, 2, 28)),
                materialization_id=materialization.id,
                column_name="date_id",
            ),
        ]
        # Nothing is written down until the launch lands.
        assert await self._recorded(session, materialization) == []

    @pytest.mark.asyncio
    async def test_nothing_missing_before_the_start(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """A cube already reaching back past what it declares owes nothing."""
        revision, materialization = await self._cube(
            session,
            current_user,
            min_temporal_partition=["20230101"],
        )

        await self._plan(
            orchestrator,
            revision,
            self._block(**{"from": date(2024, 1, 1)}),
            materialization,
            {materialization.name},
        )

        assert self._queued(orchestrator) == []
        assert await self._recorded(session, materialization) == []

    @pytest.mark.asyncio
    async def test_a_new_datasource_takes_the_whole_span(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """
        A materialization the cube did not have writes an empty datasource, so
        availability says nothing about it and the whole span is missing.
        """
        revision, materialization = await self._cube(
            session,
            current_user,
            min_temporal_partition=["20250301"],
        )

        await self._plan(
            orchestrator,
            revision,
            self._block(**{"from": date(2024, 1, 1), "to": date(2026, 1, 1)}),
            materialization,
            set(),
        )

        assert self._spans(orchestrator) == [(date(2024, 1, 1), date(2026, 1, 1))]

    @pytest.mark.asyncio
    async def test_a_rebuilt_cube_takes_the_whole_span(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """
        A cube rebuilt onto a new version writes a datasource named for it, so the
        availability its previous version posted describes a different table.
        """
        revision, materialization = await self._cube(
            session,
            current_user,
            min_temporal_partition=["20250301"],
        )
        orchestrator._rebuilt_cubes = {revision.name}

        await self._plan(
            orchestrator,
            revision,
            self._block(**{"from": date(2024, 1, 1), "to": date(2026, 1, 1)}),
            materialization,
            {materialization.name},
        )

        assert self._spans(orchestrator) == [(date(2024, 1, 1), date(2026, 1, 1))]

    @pytest.mark.asyncio
    async def test_a_recorded_span_is_not_asked_for_twice(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """
        Availability does not move until the backfill lands, so the next deploy
        sees the same gap. What DJ launched it does not ask for again.
        """
        revision, materialization = await self._cube(
            session,
            current_user,
            min_temporal_partition=["20250301"],
        )
        await record_backfill(
            session,
            coverage_backfill(
                materialization,
                revision.columns[0],
                (date(2024, 1, 1), date(2025, 2, 28)),
            ),
        )

        await self._plan(
            orchestrator,
            revision,
            self._block(**{"from": date(2024, 1, 1)}),
            materialization,
            {materialization.name},
        )

        assert self._queued(orchestrator) == []

    @pytest.mark.asyncio
    async def test_an_unlaunched_span_is_asked_again(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """
        A launch the query service refused writes nothing down, so the deploy
        after it queues the same days rather than skipping them forever.
        """
        revision, materialization = await self._cube(
            session,
            current_user,
            min_temporal_partition=["20250301"],
        )
        block = self._block(**{"from": date(2024, 1, 1)})

        await self._plan(
            orchestrator,
            revision,
            block,
            materialization,
            {materialization.name},
        )
        await self._plan(
            orchestrator,
            revision,
            block,
            materialization,
            {materialization.name},
        )

        span = (date(2024, 1, 1), date(2025, 2, 28))
        assert self._spans(orchestrator) == [span, span]

    @pytest.mark.asyncio
    async def test_a_branch_deploy_asks_for_nothing(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """
        A branch namespace previews what the push would give its author, and a
        preview does not spend hundreds of partition runs. The report says the
        backfill was skipped, so the author is not left guessing.
        """
        revision, materialization = await self._cube(
            session,
            current_user,
            min_temporal_partition=["20250301"],
        )

        await self._plan(
            orchestrator,
            revision,
            self._block(**{"from": date(2024, 1, 1)}),
            materialization,
            {materialization.name},
            branch=True,
        )

        assert self._queued(orchestrator) == []
        assert await self._recorded(session, materialization) == []
        assert orchestrator.deployed_results == [
            DeploymentResult(
                name="default.a_cube",
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.SKIPPED,
                operation=DeploymentResult.Operation.NOOP,
                message="no coverage backfill on a branch deploy",
            ),
        ]

    @pytest.mark.asyncio
    async def test_an_uncountable_window_is_warned_about(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """A window DJ cannot turn into days fills nothing, and says so."""
        revision, materialization = await self._cube(session, current_user)

        await self._plan(
            orchestrator,
            revision,
            self._block(window="6 MONTHS"),
            materialization,
            {materialization.name},
        )

        assert self._queued(orchestrator) == []
        assert orchestrator.warnings == [
            DJError(
                code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                message=(
                    "Cube `default.a_cube`: DJ counts a coverage window in days "
                    "or weeks only."
                ),
            ),
        ]

    @pytest.mark.asyncio
    async def test_no_coverage_and_no_axis_ask_for_nothing(
        self,
        orchestrator,
        session,
        current_user,
    ):
        """
        A block that declares no span asks for nothing, and neither does a cube
        with no single temporal partition to run a span over.
        """
        revision, materialization = await self._cube(session, current_user)

        await self._plan(
            orchestrator,
            revision,
            MaterializationSpec(schedule="@daily"),
            materialization,
            {materialization.name},
        )
        unpartitioned, _ = await self._cube(
            session,
            current_user,
            partitioned=False,
            name="default.no_axis_cube",
        )
        await self._plan(
            orchestrator,
            unpartitioned,
            self._block(**{"from": date(2024, 1, 1)}),
            materialization,
            {materialization.name},
        )

        assert self._queued(orchestrator) == []
        assert orchestrator.warnings == []
