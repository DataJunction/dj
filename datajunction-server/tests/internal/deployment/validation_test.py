"""
Tests for validate_query_node exception handling with real objects
"""

from unittest.mock import MagicMock, patch

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.database.catalog import Catalog
from datajunction_server.database.column import Column
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.user import OAuthProvider, User
from datajunction_server.errors import DJError, DJInvalidDeploymentConfig, ErrorCode
from datajunction_server.internal.deployment.type_inference import validate_node_query
from datajunction_server.internal.deployment.validation import (
    NodeSpecBulkValidator,
    NodeValidationResult,
    ValidationContext,
    _declared_link_keys,
    _reparse_column_types,
    bulk_validate_node_data,
    require_valid_published_nodes,
)
from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionJoinLinkSpec,
    DimensionReferenceLinkSpec,
    DimensionSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.models.dimensionlink import JoinType
from datajunction_server.models.node import (
    DimensionAttributeOutput,
    NodeStatus,
    NodeType,
)
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.types import IntegerType, MapType, StringType


@pytest_asyncio.fixture
async def user(session: AsyncSession) -> User:
    """Create a test user"""
    user = User(
        username="testuser",
        oauth_provider=OAuthProvider.BASIC,
    )
    session.add(user)
    await session.commit()
    return user


@pytest_asyncio.fixture
async def catalog(session: AsyncSession) -> Catalog:
    """Create a test catalog"""
    catalog = Catalog(
        name="test_catalog",
        engines=[],
    )
    session.add(catalog)
    await session.commit()
    return catalog


@pytest_asyncio.fixture
async def parent_node(
    session: AsyncSession,
    user: User,
    catalog: Catalog,
) -> Node:
    """Create a parent source node for dependencies"""
    node = Node(
        name="test.parent",
        type=NodeType.SOURCE,
        current_version="v1",
        created_by_id=user.id,
    )
    node_revision = NodeRevision(
        node=node,
        name=node.name,
        catalog_id=catalog.id,
        type=node.type,
        version="v1",
        columns=[
            Column(name="id", type=IntegerType(), order=0),
            Column(name="name", type=StringType(), order=1),
            Column(name="value", type=IntegerType(), order=2),
        ],
        created_by_id=user.id,
    )
    node.current = node_revision
    session.add(node_revision)
    await session.commit()
    return node


class TestValidateQuery:
    """Test validate_query_node exception handling with real database objects"""

    @pytest_asyncio.fixture
    async def validation_context(
        self,
        session: AsyncSession,
        parent_node: Node,
    ) -> ValidationContext:
        """Create a real ValidationContext with actual dependencies"""

        return ValidationContext(
            session=session,
            node_graph={"test.transform": ["test.parent"]},
            dependency_nodes={parent_node.name: parent_node},
        )

    @pytest.fixture
    def transform_spec(self) -> TransformSpec:
        """Create a test transform spec"""
        return TransformSpec(
            name="transform",
            query="SELECT id, name FROM test.parent",
            description="A test transform",
            mode="published",
        )

    @pytest.fixture
    def metric_spec(self) -> MetricSpec:
        """Create a test metric spec that will cause parsing issues"""
        return MetricSpec(
            name="metric",
            query="SELECT COUNT(*) FROM test.parent",
            description="A test metric",
            mode="published",
            required_dimensions=[
                "test.parent.id",
            ],  # This could cause validation issues
        )

    @pytest.mark.asyncio
    async def test_validate_query_node_parse_exception(
        self,
        validation_context: ValidationContext,
        transform_spec: TransformSpec,
    ):
        """Test that a query referencing a missing table produces errors"""
        bad_spec = TransformSpec(
            name="bad_transform",
            query="SELECT x FROM nonexistent.table",
            description="Bad transform",
            mode="published",
            primary_key=["id"],
        )
        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(bad_spec)
        assert result.spec == bad_spec
        assert result.status == NodeStatus.INVALID
        error_codes = [e.code for e in result.errors]
        assert ErrorCode.TYPE_INFERENCE in error_codes

    @pytest.mark.asyncio
    async def test_invalid_metric_query_result(
        self,
        validation_context: ValidationContext,
    ):
        """A metric whose query does not parse gives one SQL error result."""
        spec = MetricSpec(
            name="bad_metric",
            query="SELECT COUNT( FROM test.parent",
            mode="published",
        )
        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(spec)
        # Spec equality parses the query, which cannot parse here
        assert result.spec is spec
        assert result.status == NodeStatus.INVALID
        assert result.inferred_columns == []
        assert result.errors == [
            DJError(
                code=ErrorCode.INVALID_SQL_QUERY,
                message=(
                    "Error parsing SQL `SELECT COUNT( FROM test.parent`: "
                    "('Parse error 1:19:', "
                    "\"mismatched input 'test' expecting ')'\")"
                ),
            ),
        ]
        assert result.dependencies == []

    @pytest.mark.asyncio
    async def test_metric_validation_aliases_a_copy_without_serializing_sql(
        self,
        validation_context: ValidationContext,
    ):
        """Both parsing paths supply an aliased AST without mutating the spec."""
        spec = MetricSpec(
            name="metric",
            query="SELECT COUNT(*) FROM test.parent",
            mode="published",
        )
        original = spec.query_ast
        original_sql = str(original)
        validation_context.node_graph[spec.rendered_name] = ["test.parent"]
        validator = NodeSpecBulkValidator(validation_context)
        with (
            patch.object(
                NodeRevision,
                "format_metric_alias",
                wraps=NodeRevision.format_metric_alias,
            ) as serialize,
            patch.object(
                NodeRevision,
                "metric_alias_ast",
                wraps=NodeRevision.metric_alias_ast,
            ) as alias,
            patch(
                "datajunction_server.internal.deployment.validation.validate_node_query",
                wraps=validate_node_query,
            ) as infer,
        ):
            result = validator.validate_query_node(spec)
            alias.assert_called_once_with(
                spec.rendered_query,
                "metric",
                pre_parsed=original,
            )
            assert infer.call_args.args[0] == spec.rendered_query
            parsed = infer.call_args.kwargs["pre_parsed"]
            assert parsed is not original
            assert parsed.select.projection[0].alias.name == "metric"
            assert result.inferred_columns[0].name == "metric"
            assert str(original) == original_sql

            alias.reset_mock()
            with patch.object(MetricSpec, "query_ast", None):
                result = validator.validate_query_node(spec)
            alias.assert_called_once_with(
                spec.rendered_query,
                "metric",
                pre_parsed=None,
            )
            assert infer.call_args.args[0] == spec.rendered_query
            assert (
                infer.call_args.kwargs["pre_parsed"].select.projection[0].alias.name
                == "metric"
            )
            assert result.inferred_columns[0].name == "metric"
            serialize.assert_not_called()

    @pytest.mark.asyncio
    async def test_validate_query_node_later_exception(
        self,
        validation_context: ValidationContext,
        transform_spec: TransformSpec,
    ):
        """
        Test exception during later validation steps with real AST
        """
        validator = NodeSpecBulkValidator(validation_context)
        # mock _check_inferred_columns to raise an exception
        with patch.object(
            validator,
            "_check_inferred_columns",
            side_effect=ValueError("Column inference failed"),
        ):
            result = validator.validate_query_node(transform_spec)
            assert result.status == NodeStatus.INVALID
            assert len(result.errors) == 1
            assert result.errors[0].code == ErrorCode.INVALID_SQL_QUERY

    @pytest.mark.asyncio
    async def test_validate_query_node_validate_node_query_failure(
        self,
        validation_context: ValidationContext,
        transform_spec: TransformSpec,
    ):
        """Test exception during validate_node_query with real AST"""
        validator = NodeSpecBulkValidator(validation_context)

        with patch(
            "datajunction_server.internal.deployment.validation.validate_node_query",
            side_effect=RuntimeError("Unexpected validation failure"),
        ):
            result = validator.validate_query_node(transform_spec)

        assert result.status == NodeStatus.INVALID
        assert len(result.errors) == 1
        assert result.errors[0].code == ErrorCode.INVALID_SQL_QUERY
        assert "Unexpected validation failure" in result.errors[0].message

    @pytest.mark.asyncio
    async def test_validate_query_node_metric_validation_exception(
        self,
        validation_context: ValidationContext,
        metric_spec: MetricSpec,
    ):
        """Test exception during metric-specific validation"""

        # Parse the metric query

        # Create validator and patch metric validation to fail
        validator = NodeSpecBulkValidator(validation_context)

        with patch.object(
            validator,
            "_check_metric_query",
            side_effect=ValueError("Metric validation failed"),
        ):
            # This should hit the exception handler
            result = validator.validate_query_node(metric_spec)

        # Verify proper error handling
        assert result.status == NodeStatus.INVALID
        assert len(result.errors) == 1
        assert result.errors[0].code == ErrorCode.INVALID_SQL_QUERY
        assert "Metric validation failed" in result.errors[0].message

    @pytest.mark.asyncio
    async def test_validate_query_node_successful_path_for_comparison(
        self,
        validation_context: ValidationContext,
        transform_spec: TransformSpec,
    ):
        """Test the successful path to ensure our exception tests are meaningful"""

        # Create validator
        validator = NodeSpecBulkValidator(validation_context)

        # This should succeed (not hit exception handler)
        result = validator.validate_query_node(transform_spec)

        # Verify success (this ensures our exception tests are testing real failures)
        assert result.status in [
            NodeStatus.VALID,
            NodeStatus.INVALID,
        ]  # Could be invalid for other reasons
        assert result.spec == transform_spec
        # If it failed, it should be due to validation logic, not exceptions
        if result.status == NodeStatus.INVALID:
            # Should have specific validation errors, not generic exception errors
            for error in result.errors:
                assert (
                    error.code != ErrorCode.INVALID_SQL_QUERY
                    or "No columns could be inferred" in error.message
                )

    @pytest.mark.asyncio
    async def test_validate_query_node_flags_unmatched_declared_column(
        self,
        validation_context: ValidationContext,
    ):
        """A declared column that doesn't match any query output column is invalid.

        Otherwise its metadata (display_name/description) is silently dropped
        and the node churns a version bump on every redeploy.
        """
        spec = TransformSpec(
            name="transform",
            query="SELECT id, name FROM test.parent",
            description="A test transform",
            mode="published",
            columns=[
                ColumnSpec(name="id"),
                ColumnSpec(name="full_name", display_name="Full Name"),
            ],
        )
        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        error_codes = [e.code for e in result.errors]
        assert ErrorCode.INVALID_COLUMN in error_codes
        message = next(
            e.message for e in result.errors if e.code == ErrorCode.INVALID_COLUMN
        )
        assert "full_name" in message

    @pytest.mark.asyncio
    async def test_validate_query_node_flags_hardcoded_namespace(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Full validate_query_node path appends a hardcoded-namespace error.

        Exercises the error-append branch in validate_query_node (not just the
        helper) by running the whole validation flow on a transform whose raw
        query embeds the literal deployment namespace.
        """
        context = ValidationContext(
            session=session,
            node_graph={"test.transform": ["test.parent"]},
            dependency_nodes={parent_node.name: parent_node},
            deployment_namespace="test",
        )
        validator = NodeSpecBulkValidator(context)
        spec = TransformSpec(
            name="transform",
            query="SELECT id, name FROM test.parent",
            description="A transform with a hardcoded namespace reference",
            mode="published",
        )
        spec.namespace = "test"

        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        namespace_errors = [
            e for e in result.errors if e.code == ErrorCode.INVALID_NAMESPACE
        ]
        assert len(namespace_errors) == 1
        assert "${prefix}" in namespace_errors[0].message

    @pytest.mark.asyncio
    async def test_validate_query_node_with_skip_validation(
        self,
        validation_context: ValidationContext,
    ):
        """Test that specs with _skip_validation preserve their columns without re-inferring"""
        # Create a spec with _skip_validation flag set and pre-defined columns
        spec = TransformSpec(
            name="transform_from_git",
            query="SELECT id, name FROM test.parent",
            description="Transform copied from validated namespace",
            mode="published",
            columns=[
                ColumnSpec(name="id", type="int"),
                ColumnSpec(name="name", type="string"),
            ],
        )
        spec._skip_validation = True  # Set the private flag

        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(spec)

        # Should use the spec's columns directly without re-inference
        assert result.inferred_columns == spec.columns
        assert result.errors == []

    @pytest_asyncio.fixture
    async def invalid_parent_node(
        self,
        session: AsyncSession,
        user: User,
        catalog: Catalog,
    ) -> Node:
        """Create a transform node whose current revision is INVALID"""
        node = Node(
            name="test.invalid_parent",
            type=NodeType.TRANSFORM,
            current_version="v1",
            created_by_id=user.id,
        )
        node_revision = NodeRevision(
            node=node,
            name=node.name,
            catalog_id=catalog.id,
            type=node.type,
            version="v1",
            query="SELECT bad_col FROM nowhere",
            status=NodeStatus.INVALID,
            columns=[
                Column(name="bad_col", type=IntegerType(), order=0),
            ],
            created_by_id=user.id,
        )
        node.current = node_revision
        session.add(node_revision)
        await session.commit()
        return node

    @pytest.mark.asyncio
    async def test_invalid_parent_propagation(
        self,
        session: AsyncSession,
        user: User,
        catalog: Catalog,
        invalid_parent_node: Node,
    ):
        """Transform whose parent is INVALID should itself be INVALID with INVALID_PARENT error"""
        context = ValidationContext(
            session=session,
            node_graph={"test.child_transform": [invalid_parent_node.name]},
            dependency_nodes={invalid_parent_node.name: invalid_parent_node},
        )
        spec = TransformSpec(
            name="test.child_transform",
            query=f"SELECT bad_col FROM {invalid_parent_node.name}",
            description="Child of invalid parent",
            mode="published",
        )

        validator = NodeSpecBulkValidator(context)
        result = (await validator.validate([spec]))[0]

        assert result.status == NodeStatus.INVALID
        error_codes = [e.code for e in result.errors]
        assert ErrorCode.INVALID_PARENT in error_codes
        invalid_parent_err = next(
            e for e in result.errors if e.code == ErrorCode.INVALID_PARENT
        )
        assert invalid_parent_node.name in invalid_parent_err.message


class TestReparseColumnTypes:
    """Tests for _reparse_column_types helper (PR 2)."""

    def _make_node(self, columns: list) -> Node:
        """Build a minimal in-memory Node with a current revision."""
        node = Node(name="test.node", type=NodeType.SOURCE)
        revision = NodeRevision(
            name=node.name,
            type=node.type,
            version="v1",
            columns=columns,
        )
        node.current = revision
        return node

    def test_string_type_is_reparsed(self):
        """Column with a string type like 'MAP<string,bigint>' is parsed to MapType."""
        col = Column(name="tags", type="MAP<string, bigint>", order=0)
        node = self._make_node([col])
        _reparse_column_types({node.name: node})
        assert isinstance(col.type, MapType)

    def test_already_parsed_type_is_unchanged(self):
        """Column already holding a parsed type object is left alone."""
        col = Column(name="id", type=IntegerType(), order=0)
        original_type = col.type
        node = self._make_node([col])
        _reparse_column_types({node.name: node})
        assert col.type is original_type

    def test_unparseable_string_is_left_unchanged(self):
        """If parse_rule raises, the original type value is preserved."""
        col = Column(name="weird", type="NOT_A_VALID_TYPE_$$$$", order=0)
        node = self._make_node([col])
        _reparse_column_types({node.name: node})
        # Should not raise; type is still the original string
        assert col.type == "NOT_A_VALID_TYPE_$$$$"

    def test_node_without_current_is_skipped(self):
        """Node with no current revision doesn't cause an error."""
        node = Node(name="orphan", type=NodeType.SOURCE)
        node.current = None
        _reparse_column_types({node.name: node})  # Should not raise

    def test_empty_dict_is_noop(self):
        """Empty dependency_nodes dict is handled without error."""
        _reparse_column_types({})  # Should not raise


class TestBulkValidateSkipValidation:
    """Tests for the _skip_validation fast-path in bulk_validate_node_data."""

    def _make_node(self, name: str, columns: list) -> Node:
        node = Node(name=name, type=NodeType.SOURCE)
        revision = NodeRevision(
            name=name,
            type=node.type,
            version="v1",
            columns=columns,
        )
        node.current = revision
        return node

    @pytest.mark.asyncio
    async def test_skip_validation_specs_bypass_parsing(
        self,
        session: AsyncSession,
    ):
        """Specs with _skip_validation=True return pre-existing columns without SQL parsing."""
        spec = TransformSpec(
            name="test.copy_node",
            query="SELECT id, name FROM test.parent",
            description="Copied node",
            mode="published",
            columns=[
                ColumnSpec(name="id", type="int"),
                ColumnSpec(name="name", type="string"),
            ],
        )
        spec._skip_validation = True

        results = await bulk_validate_node_data(
            node_specs=[spec],
            node_graph={"test.copy_node": []},
            session=session,
            dependency_nodes={},
        )

        assert len(results) == 1
        assert results[0].status == NodeStatus.VALID
        assert results[0].inferred_columns == spec.columns

    @pytest.mark.asyncio
    async def test_mixed_specs_skip_and_validate(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Specs with and without _skip_validation are handled in the same batch."""
        skip_spec = TransformSpec(
            name="test.skip_node",
            query="SELECT id FROM test.parent",
            description="Copied",
            mode="published",
            columns=[ColumnSpec(name="id", type="int")],
        )
        skip_spec._skip_validation = True

        normal_spec = TransformSpec(
            name="test.normal_node",
            query="SELECT id FROM test.parent",
            description="Normal node",
            mode="published",
            columns=[ColumnSpec(name="id", type="int")],
        )

        results = await bulk_validate_node_data(
            node_specs=[skip_spec, normal_spec],
            node_graph={
                "test.skip_node": ["test.parent"],
                "test.normal_node": [],
            },
            session=session,
            dependency_nodes={parent_node.name: parent_node},
        )

        assert len(results) == 2
        # skip_spec result uses pre-existing columns
        skip_result = next(r for r in results if r.spec.name == "test.skip_node")
        assert skip_result.inferred_columns == skip_spec.columns

    @pytest.mark.asyncio
    async def test_validate_without_parsing_directly(
        self,
        session: AsyncSession,
    ):
        """_validate_without_parsing returns VALID result with spec columns."""
        spec = TransformSpec(
            name="test.direct",
            query="SELECT id FROM nowhere",
            description="Direct",
            mode="published",
            columns=[ColumnSpec(name="id", type="bigint")],
        )
        spec._skip_validation = True

        context = ValidationContext(
            session=session,
            node_graph={"test.direct": []},
            dependency_nodes={},
        )
        validator = NodeSpecBulkValidator(context)
        result = validator._validate_without_parsing(spec)

        assert result.status == NodeStatus.VALID
        assert result.inferred_columns == spec.columns
        assert result.errors == []


class TestPrimaryKeyCheck:
    """Tests for the primary key checks in _check_primary_key."""

    @pytest.fixture
    def validation_context(
        self,
        session: AsyncSession,
        parent_node: Node,
    ) -> ValidationContext:
        """A context whose only dependency is the shared test.parent source node."""
        return ValidationContext(
            session=session,
            node_graph={
                "test.customers": ["test.parent"],
                "test.orders": ["test.parent"],
            },
            dependency_nodes={parent_node.name: parent_node},
        )

    @pytest.mark.asyncio
    async def test_dimension_without_primary_key_is_invalid(
        self,
        validation_context: ValidationContext,
    ):
        """A dimension that declares no primary key at all fails validation."""
        spec = DimensionSpec(
            name="test.customers",
            query="SELECT id, name FROM test.parent",
            description="Customers",
            mode="published",
        )
        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [e.code for e in result.errors] == [ErrorCode.INVALID_SQL_QUERY]
        assert "has no primary key" in result.errors[0].message
        assert "Add a primary_key" in result.errors[0].message

    @pytest.mark.asyncio
    async def test_dimension_with_primary_key_is_valid(
        self,
        validation_context: ValidationContext,
    ):
        """A dimension whose primary key names a real column validates cleanly."""
        spec = DimensionSpec(
            name="test.customers",
            query="SELECT id, name FROM test.parent",
            description="Customers",
            mode="published",
            primary_key=["id"],
        )
        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(spec)

        assert result.errors == []
        assert result.status == NodeStatus.VALID

    @pytest.mark.asyncio
    async def test_dimension_primary_key_column_not_inferred_is_invalid(
        self,
        validation_context: ValidationContext,
    ):
        """A primary key naming a column the query does not select still fails."""
        spec = DimensionSpec(
            name="test.customers",
            query="SELECT id, name FROM test.parent",
            description="Customers",
            mode="published",
            primary_key=["customer_id"],
        )
        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [e.code for e in result.errors] == [ErrorCode.INVALID_SQL_QUERY]
        assert "['customer_id']" in result.errors[0].message
        assert (
            "were not found in the list of available columns"
            in result.errors[0].message
        )

    @pytest.mark.asyncio
    async def test_transform_without_primary_key_is_valid(
        self,
        validation_context: ValidationContext,
    ):
        """Only dimensions are required to have one; transforms are unaffected."""
        spec = TransformSpec(
            name="test.orders",
            query="SELECT id, value FROM test.parent",
            description="Orders",
            mode="published",
        )
        validator = NodeSpecBulkValidator(validation_context)
        result = validator.validate_query_node(spec)

        assert result.errors == []
        assert result.status == NodeStatus.VALID


class TestRequiredDimensions:
    """Tests for required_dimensions validation (PR 3)."""

    # ------------------------------------------------------------------ helpers

    def _make_dim_node(
        self,
        name: str,
        col_names: list[str],
    ) -> Node:
        node = Node(name=name, type=NodeType.DIMENSION)
        revision = NodeRevision(
            name=name,
            type=NodeType.DIMENSION,
            version="v1",
            columns=[
                Column(name=c, type=StringType(), order=i)
                for i, c in enumerate(col_names)
            ],
        )
        node.current = revision
        return node

    def _make_context(
        self,
        session: AsyncSession,
        parent_node: Node,
    ) -> ValidationContext:
        dep_nodes = {parent_node.name: parent_node}
        return ValidationContext(
            session=session,
            node_graph={"test.metric": [parent_node.name]},
            dependency_nodes=dep_nodes,
        )

    # ------------------------------------------------------------------ unit tests (no DB query needed)

    @pytest.mark.asyncio
    async def test_valid_full_path_in_dependency_nodes(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """required_dimensions full-path column found in dependency_nodes → VALID."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(*) FROM test.parent",
            required_dimensions=["test.dim.dateint"],
        )
        validator = NodeSpecBulkValidator(context)
        # Pre-populate as if _prefetch_required_dimension_nodes ran
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}

        parsed_ast = parse(spec.rendered_query)
        spec._query_ast = parsed_ast
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.VALID
        error_codes = [e.code for e in result.errors]
        assert ErrorCode.INVALID_COLUMN not in error_codes

    @pytest.mark.asyncio
    async def test_invalid_column_not_found_on_dim_node(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """required_dimensions full-path column absent from dim node → INVALID."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(*) FROM test.parent",
            required_dimensions=["test.dim.nonexistent_col"],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        err = next(e for e in result.errors if e.code == ErrorCode.INVALID_COLUMN)
        assert err.debug is not None
        assert "test.dim.nonexistent_col" in err.debug["invalid_required_dimensions"]

    @pytest.mark.asyncio
    async def test_invalid_dim_node_not_found(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """required_dimensions references a dim node that doesn't exist → INVALID."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(*) FROM test.parent",
            required_dimensions=["ghost.dim.col"],
        )
        validator = NodeSpecBulkValidator(context)
        # _all_dim_nodes has no entry for "ghost.dim"
        validator._all_dim_nodes = dict(context.dependency_nodes)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        err = next(e for e in result.errors if e.code == ErrorCode.INVALID_COLUMN)
        assert err.debug is not None
        assert "ghost.dim.col" in err.debug["invalid_required_dimensions"]

    @pytest.mark.asyncio
    async def test_valid_short_name_in_parent_columns(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """required_dimensions short name found in parent columns → VALID."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            # "value" is a column on parent_node (IntegerType)
            required_dimensions=["value"],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = dict(context.dependency_nodes)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.VALID
        error_codes = [e.code for e in result.errors]
        assert ErrorCode.INVALID_COLUMN not in error_codes

    @pytest.mark.asyncio
    async def test_invalid_short_name_not_in_parent_columns(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """required_dimensions short name absent from all parent columns → INVALID."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(*) FROM test.parent",
            required_dimensions=["no_such_col"],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = dict(context.dependency_nodes)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        err = next(e for e in result.errors if e.code == ErrorCode.INVALID_COLUMN)
        assert err.debug is not None
        assert "no_such_col" in err.debug["invalid_required_dimensions"]

    @pytest.mark.asyncio
    async def test_valid_reaggregate_dimension_full_path(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """reaggregate.rules[].dimension full-path column found in dim nodes is valid."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            reaggregate={
                "rules": [
                    {
                        "dimension": "test.dim.dateint",
                        "fn": "last_value",
                    },
                ],
            },
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.VALID
        error_codes = [e.code for e in result.errors]
        assert ErrorCode.INVALID_COLUMN not in error_codes

    @pytest.mark.asyncio
    async def test_reaggregate_on_derived_metric_is_invalid(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Deployment validation rejects metric-level policy on derived metrics."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT test.base_metric * 2",
            reaggregate={
                "rules": [
                    {
                        "dimension": "test.date.date_id",
                        "fn": "last_value",
                    },
                ],
            },
        )
        validator = NodeSpecBulkValidator(context)

        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        error = next(
            error for error in result.errors if error.code == ErrorCode.INVALID_METRIC
        )
        assert "only supported on base metrics" in error.message

    @pytest.mark.asyncio
    async def test_fixed_grain_on_derived_metric_is_invalid(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Deployment validation rejects a derived metric's fixed grain."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT test.base_metric * 2",
            fixed_grain=[],
        )
        validator = NodeSpecBulkValidator(context)

        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        error = next(
            error for error in result.errors if error.code == ErrorCode.INVALID_METRIC
        )
        assert "only supported on base metrics" in error.message

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "dimension",
        ["test.dim.nonexistent_col", "value"],
    )
    async def test_invalid_reaggregate_dimension_column(
        self,
        session: AsyncSession,
        parent_node: Node,
        dimension: str,
    ):
        """Reaggregate dimensions must be qualified and resolve to a column."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            reaggregate={
                "rules": [
                    {
                        "dimension": dimension,
                        "fn": "last_value",
                    },
                ],
            },
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        err = next(e for e in result.errors if e.code == ErrorCode.INVALID_COLUMN)
        assert err.debug is not None
        assert dimension in err.debug["invalid_reaggregate_dimensions"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "spec_fields",
        [
            {"required_dimensions": ["test.dim.dateint[order]"]},
            {"fixed_grain": ["test.dim.dateint[order]"]},
            {
                "reaggregate": {
                    "rules": [
                        {"dimension": "test.dim.dateint[order]", "fn": "last_value"},
                    ],
                },
            },
        ],
        ids=["required-dimensions", "fixed-grain", "reaggregate"],
    )
    @pytest.mark.parametrize(
        "pending_roles,expected_status",
        [
            ({"test.parent": {("test.dim", "order")}}, NodeStatus.VALID),
            ({"test.parent": {("test.dim", "ship")}}, NodeStatus.INVALID),
            ({}, NodeStatus.INVALID),
        ],
        ids=["declared-role", "other-role", "no-link"],
    )
    async def test_role_checked_against_links_declared_in_deployment(
        self,
        session: AsyncSession,
        parent_node: Node,
        spec_fields: dict,
        pending_roles: dict,
        expected_status: NodeStatus,
    ):
        """A role resolves through links this deployment declares but hasn't saved."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        context.deployment_link_roles = pending_roles
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            **spec_fields,
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}
        result = validator.validate_query_node(spec)

        assert result.status == expected_status

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "entry,attribute",
        [
            ({"dimension": "test.dim.dateint[order]"}, "test.dim.dateint[order]"),
            (
                {
                    "dimension": "test.dim.dateint",
                    "default": "test.dim.dateint[order] = 1",
                },
                "test.dim.dateint[order]",
            ),
            (
                {"dimension": "test.dim.dateint", "default": "test.dim.dateint = 1"},
                None,
            ),
        ],
        ids=["dimension-role", "default-role", "no-role"],
    )
    @pytest.mark.parametrize(
        "pending_roles,role_valid",
        [
            ({"test.parent": {("test.dim", "order")}}, True),
            ({"test.parent": {("test.dim", "ship")}}, False),
        ],
        ids=["declared-role", "other-role"],
    )
    async def test_filter_requirement_role_checked(
        self,
        session: AsyncSession,
        parent_node: Node,
        entry: dict,
        attribute: str | None,
        pending_roles: dict,
        role_valid: bool,
    ):
        """A filter requirement role must match a link from a parent."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        context.deployment_link_roles = pending_roles
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[entry],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}

        errors = validator._check_filter_requirements(spec)

        if role_valid or attribute is None:
            assert errors == []
        else:
            assert errors == [
                DJError(
                    code=ErrorCode.INVALID_COLUMN,
                    message=(
                        "Node definition declares filter requirements that "
                        "name attributes that could not be resolved."
                    ),
                    debug={"invalid_filter_requirement_attributes": [attribute]},
                ),
            ]

    @pytest.mark.parametrize(
        "base_parents,expected_error",
        [
            ({"test.base_metric": ["test.parent"]}, None),
            ({}, "invalid_required_dimensions"),
        ],
        ids=["through-metric-parent", "metric-parent-not-unwound"],
    )
    def test_role_on_derived_metric_checked_through_its_metric_parent(
        self,
        session: AsyncSession,
        parent_node: Node,
        base_parents: dict,
        expected_error: str | None,
    ):
        """A derived metric's role resolves through links on the nodes beneath its metric parents."""
        base_metric = _make_metric_node("test.base_metric")
        context = ValidationContext(
            session=session,
            node_graph={"test.derived": [base_metric.name]},
            dependency_nodes={
                parent_node.name: parent_node,
                base_metric.name: base_metric,
            },
            deployment_link_roles={"test.parent": {("test.dim", "order")}},
        )
        spec = MetricSpec(
            name="test.derived",
            query="SELECT test.base_metric * 2",
            required_dimensions=["test.dim.dateint[order]"],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {
            **context.dependency_nodes,
            "test.dim": self._make_dim_node("test.dim", ["dateint"]),
        }
        validator._base_parents = base_parents

        error = validator._check_required_dimensions(spec)

        if expected_error is None:
            assert error is None
        else:
            assert error is not None
            assert error.debug == {
                "invalid_required_dimensions": ["test.dim.dateint[order]"],
            }

    @pytest.mark.asyncio
    async def test_valid_fixed_grain_dimension(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """A fixed grain naming a real dimension column resolves."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            fixed_grain=["test.dim.dateint"],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.VALID
        assert ErrorCode.INVALID_COLUMN not in [e.code for e in result.errors]

    @pytest.mark.asyncio
    async def test_global_fixed_grain_has_nothing_to_resolve(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """`[]` is a declaration, not an omission -- and names no dimension."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            fixed_grain=[],
        )
        validator = NodeSpecBulkValidator(context)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.VALID
        assert ErrorCode.INVALID_COLUMN not in [e.code for e in result.errors]

    @pytest.mark.asyncio
    async def test_fixed_grain_dimension_off_the_query_graph_resolves(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """A grain may name a dimension that is not one of the query's parents.

        Such a node is not in `dependency_nodes`, so it has to be prefetched by
        name or a valid dimension is reported as an invalid column.
        """
        dim_node = self._make_dim_node("test.offgraph_dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            fixed_grain=["test.offgraph_dim.dateint"],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {
            **context.dependency_nodes,
            "test.offgraph_dim": dim_node,
        }
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.VALID
        assert ErrorCode.INVALID_COLUMN not in [e.code for e in result.errors]

    @pytest.mark.asyncio
    async def test_invalid_fixed_grain_dimension(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """An unresolvable grain fails at deploy time, not at some later query."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            fixed_grain=["test.dim.nonexistent_col"],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        err = next(e for e in result.errors if e.code == ErrorCode.INVALID_COLUMN)
        assert err.debug is not None
        assert "test.dim.nonexistent_col" in err.debug["invalid_fixed_grain_dimensions"]

    @pytest.mark.asyncio
    async def test_invalid_filter_requirement_dimension(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """An unresolvable filter requirement fails at deploy time."""
        dim_node = self._make_dim_node("test.dim", ["dateint"])
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[{"dimension": "test.dim.nonexistent_col"}],
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = {**context.dependency_nodes, "test.dim": dim_node}
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [(e.code, e.debug) for e in result.errors] == [
            (
                ErrorCode.INVALID_COLUMN,
                {"invalid_filter_requirement_attributes": ["test.dim.nonexistent_col"]},
            ),
        ]

    @pytest.mark.asyncio
    async def test_fixed_grain_shape_rejected_at_deploy_time(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """A non-mergeable aggregate with a fixed grain fails at deploy
        time too, not only when the metric is later created via the API."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(DISTINCT id) FROM test.parent",
            fixed_grain=[],
        )
        validator = NodeSpecBulkValidator(context)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        err = next(e for e in result.errors if e.code == ErrorCode.INVALID_METRIC)
        assert "Unsupported fixed_grain metric shape" in err.message

    @pytest.mark.asyncio
    async def test_invalid_reaggregate_function(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """unsupported dimension-specific reaggregate functions are invalid."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            reaggregate={
                "rules": [
                    {
                        "dimension": "test.parent.id",
                        "fn": "sum",
                    },
                ],
            },
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = dict(context.dependency_nodes)
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        err = next(
            e
            for e in result.errors
            if e.code == ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION
        )
        assert err.debug == {"invalid_reaggregate_functions": ["sum"]}

    @pytest.mark.asyncio
    async def test_no_required_dimensions_is_noop(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Spec with no required_dimensions produces no INVALID_COLUMN error."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(*) FROM test.parent",
        )
        validator = NodeSpecBulkValidator(context)
        validator._all_dim_nodes = dict(context.dependency_nodes)
        result = validator.validate_query_node(spec)

        error_codes = [e.code for e in result.errors]
        assert ErrorCode.INVALID_COLUMN not in error_codes

    # ------------------------------------------------------------------ DB-fetch path

    @pytest_asyncio.fixture
    async def dim_node_in_db(
        self,
        session: AsyncSession,
        user: User,
        catalog: Catalog,
    ) -> Node:
        """A dimension node that exists in the DB but is NOT in dependency_nodes."""
        node = Node(
            name="test.external_dim",
            type=NodeType.DIMENSION,
            current_version="v1",
            created_by_id=user.id,
        )
        revision = NodeRevision(
            node=node,
            name=node.name,
            catalog_id=catalog.id,
            type=node.type,
            version="v1",
            columns=[Column(name="region", type=StringType(), order=0)],
            created_by_id=user.id,
        )
        node.current = revision
        session.add(revision)
        await session.commit()
        return node

    @pytest.mark.asyncio
    async def test_prefetch_fetches_dim_node_from_db(
        self,
        session: AsyncSession,
        parent_node: Node,
        dim_node_in_db: Node,
    ):
        """_prefetch_required_dimension_nodes fetches a node not in dependency_nodes."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(*) FROM test.parent",
            required_dimensions=["test.external_dim.region"],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])

        assert "test.external_dim" in validator._all_dim_nodes
        fetched = validator._all_dim_nodes["test.external_dim"]
        assert fetched.current is not None
        col_names = {c.name for c in fetched.current.columns}
        assert "region" in col_names

    @pytest.mark.asyncio
    async def test_prefetch_fetches_fixed_grain_dim_node_from_db(
        self,
        session: AsyncSession,
        parent_node: Node,
        dim_node_in_db: Node,
    ):
        """A grain may name a dimension that is not one of the query's parents.

        Such a node is absent from `dependency_nodes`, so it has to be fetched
        by name or the grain is reported as an invalid column.
        """
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            # A bare column resolves on the parent and names no node to fetch;
            # a qualified path does. Both shapes are legal in one grain.
            fixed_grain=["value", "test.external_dim.region"],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])

        assert "test.external_dim" in validator._all_dim_nodes

    @pytest.mark.asyncio
    async def test_filter_default_dimension_is_prefetched(
        self,
        session: AsyncSession,
        parent_node: Node,
        dim_node_in_db: Node,
    ):
        """A default may also name a dimension node that no entry names."""
        context = self._make_context(session, parent_node)
        context.dependency_nodes["test.dim"] = self._make_dim_node(
            "test.dim",
            ["dateint"],
        )
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[
                {
                    "dimension": "test.dim.dateint",
                    "default": (
                        "test.dim.dateint = 1 AND test.external_dim.region = 'x'"
                    ),
                },
            ],
        )
        context.deployment_links = _join_links(
            {
                "test.parent": {("test.dim", None), ("test.external_dim", None)},
            },
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        await validator._prefetch_filter_reachability([spec])
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.VALID
        assert result.errors == []

    @pytest.mark.asyncio
    async def test_filter_requirement_prefetch_skips_bare_column(
        self,
        session: AsyncSession,
        parent_node: Node,
        dim_node_in_db: Node,
    ):
        """A bare column names no dimension node, so only qualified ones are fetched."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[{"dimension": ["value", "test.external_dim.region"]}],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])

        assert "test.external_dim" in validator._all_dim_nodes
        assert "value" not in validator._all_dim_nodes

    @pytest.mark.asyncio
    async def test_filter_default_dimension_missing(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """A default naming a node that does not exist is unresolved."""
        context = self._make_context(session, parent_node)
        context.dependency_nodes["test.dim"] = self._make_dim_node(
            "test.dim",
            ["dateint"],
        )
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[
                {
                    "dimension": "test.dim.dateint",
                    "default": (
                        "test.dim.dateint = 1 AND test.absent_dim.region = 'x'"
                    ),
                },
            ],
        )
        context.deployment_links = _join_links(
            {
                "test.parent": {("test.dim", None), ("test.absent_dim", None)},
            },
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        await validator._prefetch_filter_reachability([spec])
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [(e.code, e.message, e.debug) for e in result.errors] == [
            (
                ErrorCode.INVALID_COLUMN,
                "Node definition declares filter requirements that name "
                "attributes that could not be resolved.",
                {"invalid_filter_requirement_attributes": ["test.absent_dim.region"]},
            ),
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "entry,links,invalid",
        [
            (
                {"dimension": "test.external_dim.region"},
                {"test.parent": {("test.dim", None)}},
                ["test.external_dim.region"],
            ),
            (
                {
                    "dimension": "test.dim.dateint",
                    "default": "test.dim.dateint = 1 OR test.external_dim.region = 'x'",
                },
                {"test.parent": {("test.dim", None)}},
                ["test.external_dim.region"],
            ),
            (
                {"dimension": "test.external_dim.region[home]"},
                {"test.parent": {("test.external_dim", "home")}},
                [],
            ),
            # No role matches only a role-free link.
            (
                {"dimension": "test.external_dim.region"},
                {"test.parent": {("test.external_dim", "home")}},
                ["test.external_dim.region"],
            ),
            (
                {"dimension": "test.external_dim.region"},
                {
                    "test.parent": {("test.dim", None)},
                    "test.dim": {("test.external_dim", None)},
                },
                [],
            ),
            ({"dimension": "test.parent.value"}, {}, []),
        ],
        ids=[
            "unlinked",
            "unlinked-default",
            "one-hop",
            "one-hop-no-role",
            "two-hops",
            "own-table",
        ],
    )
    async def test_filter_attribute_must_be_reachable(
        self,
        session: AsyncSession,
        parent_node: Node,
        dim_node_in_db: Node,
        entry: dict,
        links: dict,
        invalid: list[str],
    ):
        """An attribute without a role must be on a node links reach."""
        context = self._make_context(session, parent_node)
        context.dependency_nodes["test.dim"] = self._make_dim_node(
            "test.dim",
            ["dateint"],
        )
        context.deployment_links = _join_links(links)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[entry],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        await validator._prefetch_parent_dimension_links([spec])
        await validator._prefetch_filter_reachability([spec])
        result = validator.validate_query_node(spec)

        assert [(e.code, e.message, e.debug) for e in result.errors] == (
            [
                (
                    ErrorCode.INVALID_COLUMN,
                    "Node definition declares filter requirements that name "
                    "attributes that could not be resolved.",
                    {"invalid_filter_requirement_attributes": invalid},
                ),
            ]
            if invalid
            else []
        )

    @pytest.mark.asyncio
    async def test_filter_attribute_in_both_lists(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """The both-lists rule applies at deploy time."""
        context = self._make_context(session, parent_node)
        context.dependency_nodes["test.dim"] = self._make_dim_node(
            "test.dim",
            ["dateint"],
        )
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[{"dimension": "test.dim.dateint"}],
            recommended_filters=[{"dimension": "test.dim.dateint"}],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [(e.code, e.message) for e in result.errors] == [
            (
                ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                "Metric `test.metric` lists test.dim.dateint in both "
                "required_filters and recommended_filters.",
            ),
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "entry,attributes",
        [
            (
                {"dimension": "test.dim.dateint", "default": "test.dim.other = 1"},
                "test.dim.dateint",
            ),
            (
                {
                    "dimension": ["test.dim.dateint[order]", "test.dim.other"],
                    "default": "test.dim.dateint[ship] = 1",
                },
                "test.dim.dateint[order], test.dim.other",
            ),
        ],
        ids=["other-attribute", "other-role"],
    )
    async def test_filter_default_on_other_attribute(
        self,
        session: AsyncSession,
        parent_node: Node,
        entry: dict,
        attributes: str,
    ):
        """A default must filter on one of its entry's attributes."""
        context = self._make_context(session, parent_node)
        context.dependency_nodes["test.dim"] = self._make_dim_node(
            "test.dim",
            ["dateint", "other"],
        )
        context.deployment_link_roles = {
            "test.parent": {("test.dim", "order"), ("test.dim", "ship")},
        }
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[entry],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [(e.code, e.message) for e in result.errors] == [
            (
                ErrorCode.INVALID_COLUMN,
                "Metric `test.metric` has a default filter that does not "
                f"filter on {attributes}: {entry['default']}",
            ),
        ]

    @pytest.mark.asyncio
    async def test_filter_default_does_not_parse(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """An unparseable default is rejected at deploy time."""
        context = self._make_context(session, parent_node)
        context.dependency_nodes["test.dim"] = self._make_dim_node(
            "test.dim",
            ["dateint"],
        )
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[
                {"dimension": "test.dim.dateint", "default": "dateint = ="},
            ],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [(e.code, e.message) for e in result.errors] == [
            (
                ErrorCode.INVALID_SQL_QUERY,
                "Metric `test.metric` has a default filter that does not "
                "parse: dateint = =",
            ),
        ]

    @pytest.mark.asyncio
    async def test_filter_default_with_bare_column(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """A default must name columns in node.column form."""
        context = self._make_context(session, parent_node)
        context.dependency_nodes["test.dim"] = self._make_dim_node(
            "test.dim",
            ["dateint"],
        )
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[
                {"dimension": "test.dim.dateint", "default": "dateint = 20250101"},
            ],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [(e.code, e.message) for e in result.errors] == [
            (
                ErrorCode.INVALID_COLUMN,
                "Metric `test.metric` has a default filter with columns not "
                "in node.column form (dateint): dateint = 20250101",
            ),
        ]

    @pytest.mark.asyncio
    async def test_filter_bare_dimension(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """An entry attribute must be in node.column form."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            required_filters=[{"dimension": "value"}],
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])
        result = validator.validate_query_node(spec)

        assert result.status == NodeStatus.INVALID
        assert [(e.code, e.message) for e in result.errors] == [
            (
                ErrorCode.INVALID_COLUMN,
                "Metric `test.metric` has a filter requirement on value, "
                "which is not in node.column form.",
            ),
        ]

    @pytest.mark.asyncio
    async def test_prefetch_fetches_reaggregate_dim_node_from_db(
        self,
        session: AsyncSession,
        parent_node: Node,
        dim_node_in_db: Node,
    ):
        """_prefetch_required_dimension_nodes includes reaggregate dimensions."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            reaggregate={
                "rules": [
                    {
                        "dimension": "test.external_dim.region",
                        "fn": "last_value",
                    },
                ],
            },
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])

        assert "test.external_dim" in validator._all_dim_nodes
        fetched = validator._all_dim_nodes["test.external_dim"]
        assert fetched.current is not None
        assert {c.name for c in fetched.current.columns} == {"region"}

    @pytest.mark.asyncio
    async def test_prefetch_skips_short_reaggregate_dimension(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Short-form reaggregate dimensions do not trigger dimension-node prefetch."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT SUM(value) FROM test.parent",
            reaggregate={
                "rules": [
                    {
                        "dimension": "value",
                        "fn": "last_value",
                    },
                ],
            },
        )
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_required_dimension_nodes([spec])

        assert set(validator._all_dim_nodes.keys()) == set(
            context.dependency_nodes.keys(),
        )

    @pytest.mark.asyncio
    async def test_prefetch_with_no_required_dimensions(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """_prefetch_required_dimension_nodes with specs lacking required_dimensions is a noop."""
        context = self._make_context(session, parent_node)
        spec = MetricSpec(
            name="test.metric",
            query="SELECT COUNT(*) FROM test.parent",
        )
        validator = NodeSpecBulkValidator(context)
        await validator._prefetch_required_dimension_nodes([spec])

        # _all_dim_nodes is just a copy of dependency_nodes
        assert set(validator._all_dim_nodes.keys()) == set(
            context.dependency_nodes.keys(),
        )


# ---------------------------------------------------------------------------
# Helpers shared by TestCrossFactDimensions
# ---------------------------------------------------------------------------


def _join_links(
    pairs: dict[str, set[tuple[str, str | None]]],
) -> dict[str, list[DimensionJoinLinkSpec]]:
    """Join link specs for (dimension node, role) pairs, keyed by node."""
    return {
        node: [
            DimensionJoinLinkSpec(
                dimension_node=dimension,
                join_on=f"{node}.id = {dimension}.id",
                role=role,
            )
            for dimension, role in sorted(links, key=str)
        ]
        for node, links in pairs.items()
    }


@pytest.mark.parametrize(
    "join_on,keys",
    [
        ("test.parent.day = test.dim.dateint", frozenset({"test.dim.dateint"})),
        ("test.parent.day = = test.dim.dateint", frozenset()),
    ],
    ids=["parses", "does-not-parse"],
)
def test_declared_link_keys(join_on: str, keys: frozenset[str]):
    """A declared join that cannot be read has no keys."""
    link = DimensionJoinLinkSpec(dimension_node="test.dim", join_on=join_on)
    assert _declared_link_keys("test.parent", link) == keys


def _dim(name: str) -> DimensionAttributeOutput:
    """Build a minimal DimensionAttributeOutput with the given name."""
    return DimensionAttributeOutput(
        name=name,
        node_name=None,
        node_display_name=None,
        properties=None,
        type=None,
        path=[],
    )


def _make_metric_node(name: str) -> Node:
    """Build an in-memory METRIC Node (no DB record needed)."""
    node = Node(name=name, type=NodeType.METRIC)
    revision = NodeRevision(name=name, type=NodeType.METRIC, version="v1")
    node.current = revision
    return node


class TestCrossFactDimensions:
    """Tests for cross-fact derived metric shared-dimension check (PR 4)."""

    def _make_context(
        self,
        session: AsyncSession,
        parent_node: Node,
        base_metric_a: Node,
        base_metric_b: Node,
    ) -> ValidationContext:
        dep_nodes = {
            parent_node.name: parent_node,
            base_metric_a.name: base_metric_a,
            base_metric_b.name: base_metric_b,
        }
        return ValidationContext(
            session=session,
            node_graph={
                "test.derived": [base_metric_a.name, base_metric_b.name],
            },
            dependency_nodes=dep_nodes,
        )

    # ------------------------------------------------------------------ unit tests (direct method calls)
    # These tests call _check_cross_fact_dimensions directly to isolate the logic
    # from extract_dependencies, which requires real DB-backed nodes.

    def test_shared_dimension_is_valid(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Cross-fact derived metric whose base metrics share a dimension → None."""
        ma = _make_metric_node("test.metric_a")
        mb = _make_metric_node("test.metric_b")
        context = self._make_context(session, parent_node, ma, mb)
        spec = MetricSpec(
            name="test.derived",
            query="SELECT test_metric_a + test_metric_b FROM test.metric_a, test.metric_b",
        )
        validator = NodeSpecBulkValidator(context)
        validator._metric_dimensions = {
            ma.name: {"date_id", "region"},
            mb.name: {"date_id", "country"},
        }

        assert validator._check_cross_fact_dimensions(spec) is None

    def test_no_shared_dimension_is_invalid(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Cross-fact derived metric whose base metrics share no dimension → DJError."""
        ma = _make_metric_node("test.metric_a")
        mb = _make_metric_node("test.metric_b")
        context = self._make_context(session, parent_node, ma, mb)
        spec = MetricSpec(
            name="test.derived",
            query="SELECT test_metric_a + test_metric_b FROM test.metric_a, test.metric_b",
        )
        validator = NodeSpecBulkValidator(context)
        validator._metric_dimensions = {
            ma.name: {"date_id", "region"},
            mb.name: {"country", "city"},
        }

        err = validator._check_cross_fact_dimensions(spec)
        assert err is not None
        assert err.code == ErrorCode.INVALID_PARENT
        assert ma.name in err.message
        assert mb.name in err.message

    def test_single_metric_parent_skipped(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Derived metric with only one metric parent is not cross-fact — returns None."""
        ma = _make_metric_node("test.metric_a")
        dep_nodes = {parent_node.name: parent_node, ma.name: ma}
        context = ValidationContext(
            session=session,
            node_graph={"test.derived": [ma.name]},
            dependency_nodes=dep_nodes,
        )
        spec = MetricSpec(
            name="test.derived",
            query="SELECT test_metric_a * 2 FROM test.metric_a",
        )
        validator = NodeSpecBulkValidator(context)
        validator._metric_dimensions = {ma.name: {"date_id"}}

        assert validator._check_cross_fact_dimensions(spec) is None

    def test_missing_prefetch_entry_skips_check(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """If only one base metric has a prefetched entry (e.g. other is new), skip."""
        ma = _make_metric_node("test.metric_a")
        mb = _make_metric_node("test.metric_b")
        context = self._make_context(session, parent_node, ma, mb)
        spec = MetricSpec(
            name="test.derived",
            query="SELECT test_metric_a + test_metric_b FROM test.metric_a, test.metric_b",
        )
        validator = NodeSpecBulkValidator(context)
        # Only metric_a was prefetched; metric_b has no DB record yet
        validator._metric_dimensions = {ma.name: {"date_id"}}

        assert validator._check_cross_fact_dimensions(spec) is None

    def test_non_metric_spec_skipped(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Non-metric spec always returns None."""
        context = ValidationContext(
            session=session,
            node_graph={},
            dependency_nodes={},
        )
        spec = TransformSpec(
            name="test.transform",
            query="SELECT id FROM test.parent",
        )
        validator = NodeSpecBulkValidator(context)
        assert validator._check_cross_fact_dimensions(spec) is None

    def test_pending_links_suppress_false_negative(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Shared dimension reachable only via links created in the SAME deploy.

        Dimension links are deployed after nodes (orchestrator: _deploy_nodes runs
        before _deploy_links), so at validation time get_dimensions can only see
        each base metric's parent-local columns — no shared dimension yet. The
        check must not emit a false negative when the pending links in this deploy
        would establish a common dimension node.
        """
        num = _make_metric_node("test.fd_num")  # parent transform test.fd_fact
        den = _make_metric_node("test.fd_den")  # parent dimension test.fd_dim
        context = ValidationContext(
            session=session,
            node_graph={
                "test.fd_ratio": [num.name, den.name],
                "test.fd_num": ["test.fd_fact"],
                "test.fd_den": ["test.fd_dim"],
            },
            dependency_nodes={num.name: num, den.name: den},
            # Dimension links declared in THIS deploy: both parents link the
            # conformed date dim, so the base metrics can share it once the
            # links land.
            deployment_link_targets={
                "test.fd_fact": {"test.dt_date_d_v2", "test.fd_dim"},
                "test.fd_dim": {"test.dt_date_d_v2"},
            },
        )
        spec = MetricSpec(
            name="test.fd_ratio",
            query="SELECT test_fd_num / test_fd_den FROM test.fd_num, test.fd_den",
        )
        validator = NodeSpecBulkValidator(context)
        # Committed graph (links not created yet): each base metric only sees its
        # own parent's local/PK columns — no shared dimension at column level.
        validator._metric_dimensions = {
            num.name: {"test.fd_fact.account_id", "test.fd_fact.dateint"},
            den.name: {
                "test.fd_dim.account_id",
                "test.fd_dim.dateint",
                "test.fd_dim.plan",
            },
        }

        assert validator._check_cross_fact_dimensions(spec) is None

    def test_pending_links_unrelated_still_invalid(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Fail-open must not disable the check: base metrics that cannot share a
        dimension even with the deploy's pending links still fail."""
        ma = _make_metric_node("test.metric_a")  # parent test.fact_a
        mb = _make_metric_node("test.metric_b")  # parent test.fact_b
        context = ValidationContext(
            session=session,
            node_graph={
                "test.derived": [ma.name, mb.name],
                "test.metric_a": ["test.fact_a"],
                "test.metric_b": ["test.fact_b"],
            },
            dependency_nodes={ma.name: ma, mb.name: mb},
            # Pending links go to different dimension nodes — no common dimension.
            deployment_link_targets={
                "test.fact_a": {"test.dim_a"},
                "test.fact_b": {"test.dim_b"},
            },
        )
        spec = MetricSpec(
            name="test.derived",
            query="SELECT test_metric_a + test_metric_b FROM test.metric_a, test.metric_b",
        )
        validator = NodeSpecBulkValidator(context)
        validator._metric_dimensions = {
            ma.name: {"test.fact_a.x"},
            mb.name: {"test.fact_b.y"},
        }

        err = validator._check_cross_fact_dimensions(spec)
        assert err is not None
        assert err.code == ErrorCode.INVALID_PARENT

    # ------------------------------------------------------------------ prefetch tests

    @pytest.mark.asyncio
    async def test_prefetch_looks_up_all_base_metrics_in_one_batch(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """_prefetch_metric_dimensions makes one batched lookup for all base metrics."""
        ma = _make_metric_node("test.metric_a")
        mb = _make_metric_node("test.metric_b")
        context = self._make_context(session, parent_node, ma, mb)

        spec = MetricSpec(
            name="test.derived",
            query="SELECT test_metric_a + test_metric_b FROM test.metric_a, test.metric_b",
        )
        validator = NodeSpecBulkValidator(context)

        dim_map = {
            ma.name: [_dim("date_id"), _dim("region")],
            mb.name: [_dim("date_id"), _dim("country")],
        }

        async def fake_get_metrics_dimensions(session, metric_nodes, **kwargs):
            return {node.name: dim_map[node.name] for node in metric_nodes}

        with patch(
            "datajunction_server.internal.deployment.validation.get_metrics_dimensions",
            side_effect=fake_get_metrics_dimensions,
        ) as mock_get_dims:
            await validator._prefetch_metric_dimensions([spec])

        assert mock_get_dims.call_count == 1
        assert {n.name for n in mock_get_dims.call_args.args[1]} == {ma.name, mb.name}
        assert validator._metric_dimensions == {
            ma.name: {"date_id", "region"},
            mb.name: {"date_id", "country"},
        }

    @pytest.mark.asyncio
    async def test_prefetch_deduplicates_base_metrics(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Two derived metrics sharing the same base metrics → each base metric looked up once."""
        ma = _make_metric_node("test.metric_a")
        mb = _make_metric_node("test.metric_b")
        dep_nodes = {
            parent_node.name: parent_node,
            ma.name: ma,
            mb.name: mb,
        }
        context = ValidationContext(
            session=session,
            node_graph={
                "test.derived1": [ma.name, mb.name],
                "test.derived2": [ma.name, mb.name],
            },
            dependency_nodes=dep_nodes,
        )
        specs = [
            MetricSpec(
                name="test.derived1",
                query="SELECT test_metric_a + test_metric_b FROM test.metric_a, test.metric_b",
            ),
            MetricSpec(
                name="test.derived2",
                query="SELECT test_metric_a - test_metric_b FROM test.metric_a, test.metric_b",
            ),
        ]
        validator = NodeSpecBulkValidator(context)

        async def fake_get_metrics_dimensions(session, metric_nodes, **kwargs):
            return {node.name: [_dim("date_id")] for node in metric_nodes}

        with patch(
            "datajunction_server.internal.deployment.validation.get_metrics_dimensions",
            side_effect=fake_get_metrics_dimensions,
        ) as mock_get_dims:
            await validator._prefetch_metric_dimensions(specs)

        assert sorted(n.name for n in mock_get_dims.call_args.args[1]) == [
            ma.name,
            mb.name,
        ]

    @pytest.mark.asyncio
    async def test_prefetch_skips_non_cross_fact_metrics(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Metrics with ≤1 metric parent don't trigger a prefetch."""
        ma = _make_metric_node("test.metric_a")
        dep_nodes = {parent_node.name: parent_node, ma.name: ma}
        context = ValidationContext(
            session=session,
            node_graph={"test.simple_derived": [ma.name]},
            dependency_nodes=dep_nodes,
        )
        spec = MetricSpec(
            name="test.simple_derived",
            query="SELECT test_metric_a * 2 FROM test.metric_a",
        )
        validator = NodeSpecBulkValidator(context)

        with patch(
            "datajunction_server.internal.deployment.validation.get_metrics_dimensions",
        ) as mock_get_dims:
            await validator._prefetch_metric_dimensions([spec])

        mock_get_dims.assert_not_called()
        assert validator._metric_dimensions == {}


# ---------------------------------------------------------------------------
# TestDimLinkValidation — Step B: _validate_dimension_link_specs
# ---------------------------------------------------------------------------


def _make_validator(session: AsyncSession) -> NodeSpecBulkValidator:
    """Build a minimal NodeSpecBulkValidator for unit-testing _validate_dimension_link_specs."""
    context = ValidationContext(
        session=session,
        node_graph={},
        dependency_nodes={},
    )
    return NodeSpecBulkValidator(context)


def _make_source_result(
    node_name: str,
    col_names: list[str],
    join_on: str,
    dim_name: str,
) -> NodeValidationResult:
    """Build a NodeValidationResult for a source node with one dimension link."""
    spec = SourceSpec(
        name=node_name.split(".")[-1],
        catalog="default",
        schema_="s",
        table="t",
        columns=[ColumnSpec(name=c, type="int") for c in col_names],
        dimension_links=[
            DimensionJoinLinkSpec(
                dimension_node=dim_name,
                join_on=join_on,
            ),
        ],
    )
    spec.namespace = ".".join(node_name.split(".")[:-1]) or node_name
    return NodeValidationResult(
        spec=spec,
        status=NodeStatus.VALID,
        inferred_columns=[ColumnSpec(name=c, type="int") for c in col_names],
        errors=[],
        dependencies=[],
    )


class TestDimLinkValidation:
    """Unit tests for NodeSpecBulkValidator._validate_dimension_link_specs (Step B)."""

    def test_valid_dim_link_no_errors(self, session: AsyncSession):
        """A well-formed join_on with known columns produces no errors."""
        validator = _make_validator(session)
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id", "dim_id"],
            join_on="test.facts.dim_id = test.dim.dim_id",
            dim_name="test.dim",
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    def test_invalid_join_on_sql_raises_error(self, session: AsyncSession):
        """Unparseable join_on SQL produces an INVALID_SQL_QUERY error."""
        validator = _make_validator(session)
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id", "dim_id"],
            join_on="NOT VALID SQL !!!",
            dim_name="test.dim",
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(e.code == ErrorCode.INVALID_SQL_QUERY for e in result.errors)
        assert any("test.dim" in e.message for e in result.errors)

    def test_join_on_column_not_on_node_raises_error(self, session: AsyncSession):
        """join_on referencing a nonexistent column on this node produces an INVALID_COLUMN error."""
        validator = _make_validator(session)
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id", "dim_id"],
            join_on="test.facts.nonexistent_fk = test.dim.dim_id",
            dim_name="test.dim",
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_COLUMN and "nonexistent_fk" in e.message
            for e in result.errors
        )

    def test_join_on_external_node_column_is_invalid(self, session: AsyncSession):
        """join_on referencing an unknown table is flagged as INVALID_SQL_QUERY."""
        validator = _make_validator(session)
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id", "dim_id"],
            # Column belongs to 'external.other' — neither node nor dim → invalid
            join_on="external.other.some_col = test.dim.dim_id",
            dim_name="test.dim",
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_SQL_QUERY and "external.other" in e.message
            for e in result.errors
        )

    def test_join_on_no_criteria_skips_column_check(self, session: AsyncSession):
        """When parse_join_sql returns a tree where the first join has criteria=None,
        the column-reference block is skipped (e.g. a USING-style or cross-join).
        """
        validator = _make_validator(session)
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id", "dim_id"],
            join_on="test.facts.dim_id = test.dim.dim_id",
            dim_name="test.dim",
        )

        # Build a fake tree whose single join extension has criteria=None.
        mock_join = MagicMock()
        mock_join.criteria = None
        mock_relation = MagicMock()
        mock_relation.extensions = [mock_join]
        fake_tree = MagicMock()
        fake_tree.select.from_.relations.__getitem__.return_value = mock_relation

        with patch(
            "datajunction_server.internal.deployment.validation.DimensionLink.parse_join_sql",
            return_value=fake_tree,
        ):
            validator._validate_dimension_link_specs([result])

        # No errors: criteria=None makes line 225 falsy → column check skipped
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    def test_join_link_with_no_join_on_is_invalid(self, session: AsyncSession):
        """A join link must carry join_on: a spec says nothing about which column is
        the foreign key, so an absent clause would build a cross join."""
        validator = _make_validator(session)
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="id", type="int")],
            dimension_links=[DimensionJoinLinkSpec(dimension_node="test.dim")],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="id", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert "has no join_on clause" in result.errors[0].message

    def test_cross_join_link_with_no_join_on_is_valid(self, session: AsyncSession):
        """A CROSS join has no ON clause by definition, so join_on stays optional."""
        validator = _make_validator(session)
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="id", type="int")],
            dimension_links=[
                DimensionJoinLinkSpec(
                    dimension_node="test.dim",
                    join_type=JoinType.CROSS,
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="id", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    def test_join_link_with_node_column_is_invalid(self, session: AsyncSession):
        """node_column belongs to reference links; on a join link nothing reads it."""
        validator = _make_validator(session)
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="dim_id", type="int")],
            dimension_links=[
                DimensionJoinLinkSpec(
                    dimension_node="test.dim",
                    node_column="dim_id",
                    join_on="test.facts.dim_id = test.dim.id",
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="dim_id", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert "only applies to reference links" in result.errors[0].message

    def test_reference_link_is_skipped(self, session: AsyncSession):
        """A DimensionReferenceLinkSpec is silently skipped (no join_on to validate)."""
        validator = _make_validator(session)
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="dim_id", type="int")],
            dimension_links=[
                DimensionReferenceLinkSpec(
                    dimension="test.dim.id",
                    node_column="dim_id",
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="dim_id", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    def test_non_linkable_spec_is_skipped(self, session: AsyncSession):
        """MetricSpec (not LinkableNodeSpec) is silently skipped."""
        validator = _make_validator(session)
        metric_spec = MetricSpec(
            name="test.cnt",
            query="SELECT count(1) FROM test.facts",
        )
        metric_spec.namespace = "test"
        result = NodeValidationResult(
            spec=metric_spec,
            status=NodeStatus.VALID,
            inferred_columns=[],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.VALID
        assert result.errors == []


class TestDimLinkJoinColumnWithoutNamespace:
    """Tests for join_on columns without a table namespace (line 230 coverage)."""

    def test_join_on_col_without_namespace_is_skipped(self, session: AsyncSession):
        """A column in join_on without a table-qualified reference (no namespace) is skipped
        without raising an error (line 230 - the continue branch)."""
        validator = _make_validator(session)
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id", "dim_id"],
            # 'unqualified_col' has no namespace (no table prefix) — should be skipped
            join_on="test.facts.dim_id = test.dim.dim_id AND unqualified_col = 1",
            dim_name="test.dim",
        )
        validator._validate_dimension_link_specs([result])
        # The unqualified column should be skipped without causing an error
        assert result.status == NodeStatus.VALID
        assert result.errors == []


# ---------------------------------------------------------------------------
# TestDimLinkValidationExtended — dim node type, self-join, dim-side columns,
# reference links, and _prefetch_dimension_link_nodes
# ---------------------------------------------------------------------------


def _make_dim_node_for_link(
    name: str,
    col_names: list[str],
    node_type=NodeType.DIMENSION,
) -> Node:
    """Build an in-memory Node to use as a dimension link target."""
    node = Node(name=name, type=node_type)
    revision = NodeRevision(
        name=name,
        type=node_type,
        version="v1",
        columns=[
            Column(name=c, type=StringType(), order=i) for i, c in enumerate(col_names)
        ],
    )
    node.current = revision
    return node


class TestDimLinkValidationExtended:
    """Tests for the dim-node-aware checks added to _validate_join_link and
    _validate_reference_link."""

    # ------------------------------------------------------------------ join link

    def test_dim_node_wrong_type_is_invalid(self, session: AsyncSession):
        """Dim node that is not DIMENSION type produces an INVALID_SQL_QUERY error."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link(
            "test.not_a_dim",
            ["id"],
            node_type=NodeType.TRANSFORM,
        )
        validator._dim_link_nodes = {"test.not_a_dim": dim_node}
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id"],
            join_on="test.facts.id = test.not_a_dim.id",
            dim_name="test.not_a_dim",
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_SQL_QUERY
            and "not a dimension node" in e.message
            for e in result.errors
        )

    def test_dim_node_not_found_skips_dim_side_checks(self, session: AsyncSession):
        """If the dim node is not in _dim_link_nodes (newly deployed), skip dim-side checks."""
        validator = _make_validator(session)
        # _dim_link_nodes is empty — dim node not yet in DB
        validator._dim_link_nodes = {}
        result = _make_source_result(
            node_name="test.facts",
            col_names=["id"],
            join_on="test.facts.id = test.new_dim.id",
            dim_name="test.new_dim",
        )
        validator._validate_dimension_link_specs([result])
        # Syntax is valid and node-side column exists — should pass
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    def test_self_join_without_role_is_invalid(self, session: AsyncSession):
        """Self-join (node_name == dim_name) without a role produces an INVALID_SQL_QUERY error."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link("test.self_dim", ["id", "manager_id"])
        validator._dim_link_nodes = {"test.self_dim": dim_node}
        spec = SourceSpec(
            name="self_dim",
            catalog="default",
            schema_="s",
            table="t",
            columns=[
                ColumnSpec(name="id", type="int"),
                ColumnSpec(name="manager_id", type="int"),
            ],
            dimension_links=[
                DimensionJoinLinkSpec(
                    dimension_node="test.self_dim",
                    join_on="test.self_dim.manager_id = test.self_dim.id",
                    # no role — should fail
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[
                ColumnSpec(name="id", type="int"),
                ColumnSpec(name="manager_id", type="int"),
            ],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_SQL_QUERY and "role" in e.message
            for e in result.errors
        )

    def test_dim_side_column_not_found_is_invalid(self, session: AsyncSession):
        """Column on dim side of join_on that doesn't exist on dim node → INVALID_COLUMN."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link("test.dim", ["real_id"])
        validator._dim_link_nodes = {"test.dim": dim_node}
        validator._dim_link_col_names = {"test.dim": {"real_id"}}
        result = _make_source_result(
            node_name="test.facts",
            col_names=["fk"],
            join_on="test.facts.fk = test.dim.nonexistent_pk",
            dim_name="test.dim",
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_COLUMN and "nonexistent_pk" in e.message
            for e in result.errors
        )

    def test_dim_side_column_valid_with_loaded_dim_node(self, session: AsyncSession):
        """When dim node is loaded, a valid dim-side column produces no errors."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link("test.dim", ["dim_id"])
        validator._dim_link_nodes = {"test.dim": dim_node}
        validator._dim_link_col_names = {"test.dim": {"dim_id"}}
        result = _make_source_result(
            node_name="test.facts",
            col_names=["fk"],
            join_on="test.facts.fk = test.dim.dim_id",
            dim_name="test.dim",
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    # ------------------------------------------------------------------ reference link

    def test_reference_link_valid(self, session: AsyncSession):
        """A valid reference link (dim attribute and node column both exist) passes."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link("test.dim", ["region"])
        validator._dim_link_nodes = {"test.dim": dim_node}
        validator._dim_link_col_names = {"test.dim": {"region"}}
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="region_id", type="int")],
            dimension_links=[
                DimensionReferenceLinkSpec(
                    dimension="test.dim.region",
                    node_column="region_id",
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="region_id", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    def test_reference_link_attribute_not_on_dim_is_invalid(
        self,
        session: AsyncSession,
    ):
        """Reference link pointing to a column that doesn't exist on the dim → INVALID_COLUMN."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link("test.dim", ["real_col"])
        validator._dim_link_nodes = {"test.dim": dim_node}
        validator._dim_link_col_names = {"test.dim": {"real_col"}}
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="fk", type="int")],
            dimension_links=[
                DimensionReferenceLinkSpec(
                    dimension="test.dim.missing_col",
                    node_column="fk",
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="fk", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_COLUMN and "missing_col" in e.message
            for e in result.errors
        )

    def test_reference_link_node_column_not_found_is_invalid(
        self,
        session: AsyncSession,
    ):
        """Reference link node_column that doesn't exist on the node → INVALID_COLUMN."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link("test.dim", ["region"])
        validator._dim_link_nodes = {"test.dim": dim_node}
        validator._dim_link_col_names = {"test.dim": {"region"}}
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="real_col", type="int")],
            dimension_links=[
                DimensionReferenceLinkSpec(
                    dimension="test.dim.region",
                    node_column="nonexistent",
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="real_col", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_COLUMN and "nonexistent" in e.message
            for e in result.errors
        )

    def test_reference_link_dim_wrong_type_is_invalid(self, session: AsyncSession):
        """Reference link whose dim node is not type DIMENSION → INVALID_SQL_QUERY."""
        validator = _make_validator(session)
        dim_node = _make_dim_node_for_link(
            "test.not_dim",
            ["col"],
            node_type=NodeType.TRANSFORM,
        )
        validator._dim_link_nodes = {"test.not_dim": dim_node}
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="fk", type="int")],
            dimension_links=[
                DimensionReferenceLinkSpec(
                    dimension="test.not_dim.col",
                    node_column="fk",
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="fk", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.INVALID
        assert any(
            e.code == ErrorCode.INVALID_SQL_QUERY
            and "not a dimension node" in e.message
            for e in result.errors
        )

    def test_reference_link_dim_not_found_skips_dim_side_checks(
        self,
        session: AsyncSession,
    ):
        """Reference link whose dim node is not in _dim_link_nodes skips dim-side checks."""
        validator = _make_validator(session)
        validator._dim_link_nodes = {}
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="fk", type="int")],
            dimension_links=[
                DimensionReferenceLinkSpec(
                    dimension="test.new_dim.col",
                    node_column="fk",
                ),
            ],
        )
        spec.namespace = "test"
        result = NodeValidationResult(
            spec=spec,
            status=NodeStatus.VALID,
            inferred_columns=[ColumnSpec(name="fk", type="int")],
            errors=[],
            dependencies=[],
        )
        validator._validate_dimension_link_specs([result])
        assert result.status == NodeStatus.VALID
        assert result.errors == []

    # ------------------------------------------------------------------ prefetch

    @pytest.mark.asyncio
    async def test_prefetch_dimension_link_nodes_fetches_from_db(
        self,
        session: AsyncSession,
        user: User,
        catalog: Catalog,
    ):
        """_prefetch_dimension_link_nodes fetches a dim node not in dependency_nodes."""
        # Create a real dimension node in DB
        dim_node = Node(
            name="test.linked_dim",
            type=NodeType.DIMENSION,
            current_version="v1",
            created_by_id=user.id,
        )
        revision = NodeRevision(
            node=dim_node,
            name=dim_node.name,
            catalog_id=catalog.id,
            type=dim_node.type,
            version="v1",
            columns=[Column(name="dim_col", type=StringType(), order=0)],
            created_by_id=user.id,
        )
        dim_node.current = revision
        session.add(revision)
        await session.commit()

        context = ValidationContext(
            session=session,
            node_graph={},
            dependency_nodes={},
        )
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="fk", type="int")],
            dimension_links=[
                DimensionJoinLinkSpec(
                    dimension_node="test.linked_dim",
                    join_on="test.facts.fk = test.linked_dim.dim_col",
                ),
            ],
        )
        spec.namespace = "test"
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_dimension_link_nodes([spec])

        assert "test.linked_dim" in validator._dim_link_nodes
        fetched = validator._dim_link_nodes["test.linked_dim"]
        assert fetched.current is not None
        assert any(c.name == "dim_col" for c in fetched.current.columns)
        assert "dim_col" in validator._dim_link_col_names.get("test.linked_dim", set())

    @pytest.mark.asyncio
    async def test_prefetch_dimension_link_nodes_no_links_is_noop(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """_prefetch_dimension_link_nodes with specs having no dimension_links is a noop."""
        context = ValidationContext(
            session=session,
            node_graph={},
            dependency_nodes={parent_node.name: parent_node},
        )
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="id", type="int")],
        )
        spec.namespace = "test"
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_dimension_link_nodes([spec])

        # No dimension links → early return, _dim_link_nodes stays empty
        assert validator._dim_link_nodes == {}
        assert validator._dim_link_col_names == {}

    @pytest.mark.asyncio
    async def test_prefetch_dimension_link_nodes_already_in_dep_nodes(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """Dim node already in dependency_nodes is not re-fetched from DB."""
        dim_node = _make_dim_node_for_link("test.existing_dim", ["id"])
        context = ValidationContext(
            session=session,
            node_graph={},
            dependency_nodes={dim_node.name: dim_node},
        )
        spec = SourceSpec(
            name="facts",
            catalog="default",
            schema_="s",
            table="t",
            columns=[ColumnSpec(name="fk", type="int")],
            dimension_links=[
                DimensionJoinLinkSpec(
                    dimension_node="test.existing_dim",
                    join_on="test.facts.fk = test.existing_dim.id",
                ),
            ],
        )
        spec.namespace = "test"
        validator = NodeSpecBulkValidator(context)

        await validator._prefetch_dimension_link_nodes([spec])

        # Should use the pre-existing node object (same identity)
        assert validator._dim_link_nodes["test.existing_dim"] is dim_node
        # Column names should be pre-computed for the dim link target
        assert "id" in validator._dim_link_col_names.get("test.existing_dim", set())


class TestToColumnSpecsPreservesMetadata:
    """Test _to_column_specs preserving display_name/description when type is None."""

    @pytest.mark.asyncio
    async def test_inferred_type_used_when_spec_type_is_none(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """
        When a spec column has display_name and description but type=None,
        _to_column_specs should use the inferred type while preserving metadata.
        """
        # Create a transform spec with columns that have metadata but no explicit type
        spec = TransformSpec(
            name="transform",
            query="SELECT id, name FROM test.parent",
            description="A test transform",
            mode="published",
            columns=[
                ColumnSpec(
                    name="id",
                    type=None,
                    display_name="User ID",
                    description="The primary identifier",
                ),
                ColumnSpec(
                    name="name",
                    type=None,
                    display_name="User Name",
                    description="The user's full name",
                ),
            ],
        )

        context = ValidationContext(
            session=session,
            node_graph={"test.transform": ["test.parent"]},
            dependency_nodes={parent_node.name: parent_node},
        )
        validator = NodeSpecBulkValidator(context)

        # Inferred output columns from SQL parsing (simulating what type inference returns)
        output_columns = [
            ("id", IntegerType()),
            ("name", StringType()),
        ]
        result = validator._to_column_specs(output_columns, spec)

        # The inferred type should be used
        assert result[0].type == str(IntegerType())
        assert result[1].type == str(StringType())

        # Metadata should be preserved
        assert result[0].display_name == "User ID"
        assert result[0].description == "The primary identifier"
        assert result[1].display_name == "User Name"
        assert result[1].description == "The user's full name"

    @pytest.mark.asyncio
    async def test_explicit_type_takes_precedence(
        self,
        session: AsyncSession,
        parent_node: Node,
    ):
        """When a spec column has an explicit type, it takes precedence over inferred."""
        spec = TransformSpec(
            name="transform",
            query="SELECT id FROM test.parent",
            description="A test transform",
            mode="published",
            columns=[
                ColumnSpec(
                    name="id",
                    type="bigint",
                    display_name="User ID",
                    description="The primary identifier",
                ),
            ],
        )

        context = ValidationContext(
            session=session,
            node_graph={"test.transform": ["test.parent"]},
            dependency_nodes={parent_node.name: parent_node},
        )
        validator = NodeSpecBulkValidator(context)

        output_columns = [("id", IntegerType())]
        result = validator._to_column_specs(output_columns, spec)

        # Explicit type should win
        assert result[0].type == "bigint"
        assert result[0].display_name == "User ID"


class TestHardcodedNamespaceRefCheck:
    """Tests for _check_hardcoded_namespace_ref."""

    def _make_validator(self, deployment_namespace, node_graph, dependency_nodes=None):
        context = ValidationContext(
            session=MagicMock(),
            node_graph=node_graph,
            dependency_nodes=dependency_nodes or {},
            deployment_namespace=deployment_namespace,
        )
        return NodeSpecBulkValidator(context)

    def test_hardcoded_self_ref_produces_error(self):
        """A raw query embedding the literal deployment namespace is flagged."""
        validator = self._make_validator(
            deployment_namespace="myteam.feature_branch",
            node_graph={},
        )
        spec = MetricSpec(
            name="total_revenue",
            query="SELECT SUM(revenue) FROM myteam.feature_branch.transforms.revenue_fact",
            mode="published",
        )
        spec.namespace = "myteam.feature_branch"

        error = validator._check_hardcoded_namespace_ref(spec)

        assert error is not None
        assert error.code == ErrorCode.INVALID_NAMESPACE
        assert "myteam.feature_branch" in error.message
        assert "${prefix}" in error.message

    def test_prefix_based_ref_is_allowed(self):
        """A query using ${prefix} renders to the namespace but is NOT flagged."""
        validator = self._make_validator(
            deployment_namespace="myteam.feature_branch",
            node_graph={},
        )
        spec = MetricSpec(
            name="total_revenue",
            query="SELECT SUM(revenue) FROM ${prefix}transforms.revenue_fact",
            mode="published",
        )
        spec.namespace = "myteam.feature_branch"

        error = validator._check_hardcoded_namespace_ref(spec)

        assert error is None

    def test_cross_namespace_ref_is_allowed(self):
        """A reference to a different namespace is fine — not flagged."""
        validator = self._make_validator(
            deployment_namespace="myteam.feature_branch",
            node_graph={},
        )
        spec = MetricSpec(
            name="total_revenue",
            query="SELECT SUM(x) FROM shared.transforms.revenue_fact",
            mode="published",
        )
        spec.namespace = "myteam.feature_branch"

        error = validator._check_hardcoded_namespace_ref(spec)

        assert error is None

    def test_namespace_prefix_substring_not_flagged(self):
        """A namespace that is a string prefix of another isn't falsely matched."""
        validator = self._make_validator(
            deployment_namespace="team_a",
            node_graph={},
        )
        spec = MetricSpec(
            name="m",
            query="SELECT SUM(x) FROM team_abc.transforms.t",
            mode="published",
        )
        spec.namespace = "team_a"

        error = validator._check_hardcoded_namespace_ref(spec)

        assert error is None

    def test_no_deployment_namespace_skips_check(self):
        """When deployment_namespace is None (e.g. REST API path), check is skipped."""
        validator = self._make_validator(
            deployment_namespace=None,
            node_graph={},
        )
        spec = MetricSpec(
            name="my_metric",
            query="SELECT SUM(x) FROM ns.transforms.t",
            mode="published",
        )
        error = validator._check_hardcoded_namespace_ref(spec)

        assert error is None

    def test_no_hardcoded_refs_no_error(self):
        """A query that doesn't mention the namespace → no error."""
        validator = self._make_validator(
            deployment_namespace="myteam.feature_branch",
            node_graph={},
        )
        spec = MetricSpec(
            name="my_metric",
            query="SELECT SUM(x) FROM other.ns.transforms.t",
            mode="published",
        )
        error = validator._check_hardcoded_namespace_ref(spec)

        assert error is None


@pytest.mark.parametrize("mode", ["draft", "published"])
@pytest.mark.parametrize(
    "code",
    [None, ErrorCode.TYPE_INFERENCE, ErrorCode.INVALID_CUBE],
)
def test_publication_policy_is_independent_of_error_kind(mode, code):
    errors = [DJError(code=code, message="Invalid definition")] if code else []
    result = NodeValidationResult(
        spec=TransformSpec(name="test.invalid", query="SELECT 1", mode=mode),
        status=NodeStatus.INVALID,
        inferred_columns=[],
        errors=errors,
        dependencies=[],
    )
    if mode == "draft":
        require_valid_published_nodes([result])
        return

    with pytest.raises(DJInvalidDeploymentConfig) as exc:
        require_valid_published_nodes([result])
    assert [error.code for error in exc.value.errors] == ([code] if code else [])
    if code:
        assert exc.value.errors[0].message == "test.invalid: Invalid definition"
    assert "test.invalid" in exc.value.message


async def test_copied_invalid_status_is_preserved(session):
    spec = TransformSpec(
        name="test.invalid_copy",
        query="This copied SQL must not be parsed",
        mode="draft",
        columns=[ColumnSpec(name="id", type="int")],
    )
    spec._skip_validation = True
    spec._source_status = NodeStatus.INVALID
    results = await bulk_validate_node_data([spec], {spec.name: []}, session, {})
    assert results[0].status == NodeStatus.INVALID
    assert results[0].inferred_columns == spec.columns
    assert results[0].errors == []


def test_publication_errors_identify_each_node():
    error = DJError(
        code=ErrorCode.TYPE_INFERENCE,
        message="Unable to infer column type",
        debug={"column": "amount"},
        context="SELECT amount",
    )
    results = [
        NodeValidationResult(
            spec=TransformSpec(name=name, query="SELECT amount"),
            status=NodeStatus.INVALID,
            inferred_columns=[],
            errors=[error],
            dependencies=[],
        )
        for name in ("test.first", "test.second")
    ]
    with pytest.raises(DJInvalidDeploymentConfig) as exc:
        require_valid_published_nodes(results)
    assert [item.message for item in exc.value.errors] == [
        "test.first: Unable to infer column type",
        "test.second: Unable to infer column type",
    ]
    assert all(item.debug == error.debug for item in exc.value.errors)
    assert all(item.context == error.context for item in exc.value.errors)
    assert error.message == "Unable to infer column type"


@pytest.mark.parametrize("source_status", [NodeStatus.VALID, NodeStatus.INVALID])
async def test_copied_source_does_not_require_query_output(session, source_status):
    spec = SourceSpec(
        name="test.empty_source",
        mode="draft",
        catalog="default",
        schema_="test",
        table="facts",
        columns=[],
    )
    spec._skip_validation = True
    spec._source_status = source_status
    results = await bulk_validate_node_data([spec], {spec.name: []}, session, {})
    assert results[0].status == source_status
    assert results[0].errors == []


async def test_copied_metric_requires_exported_columns(session):
    spec = MetricSpec(
        name="test.empty_metric",
        query="This copied SQL must not be parsed",
    )
    spec._skip_validation = True
    results = await bulk_validate_node_data([spec], {spec.name: []}, session, {})
    assert results[0].status == NodeStatus.INVALID
    assert any(
        error.code == ErrorCode.INVALID_SQL_QUERY
        and error.message == "No columns could be inferred from the SQL query."
        for error in results[0].errors
    )


@pytest.mark.parametrize("spec_type", [TransformSpec, DimensionSpec])
async def test_copied_relation_with_unloaded_parent_is_invalid(session, spec_type):
    spec = spec_type(
        name="test.child",
        query="SELECT id FROM test.unloaded_parent",
        columns=[ColumnSpec(name="id", type="int")],
        primary_key=["id"],
    )
    spec._skip_validation = True
    spec._source_status = NodeStatus.VALID
    results = await bulk_validate_node_data(
        [spec],
        {spec.name: ["test.unloaded_parent"]},
        session,
        {},
    )
    assert results[0].status == NodeStatus.INVALID
    assert any(
        error.code == ErrorCode.MISSING_PARENT
        and "test.unloaded_parent" in error.message
        for error in results[0].errors
    )
    with pytest.raises(DJInvalidDeploymentConfig):
        require_valid_published_nodes(results)
