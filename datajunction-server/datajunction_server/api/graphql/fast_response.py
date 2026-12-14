"""
SPIKE (prototype): answer planner-supported GraphQL queries without running the
graphql-core executor.

The (already parsed and validated) selection set is compiled once into generated
Python that turns the planner's ``PlannedRow`` output into the response dict.
Anything not supported, and any exception, falls back to the normal executor.
"""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from graphql import (
    FieldNode,
    FragmentDefinitionNode,
    FragmentSpreadNode,
    GraphQLEnumType,
    GraphQLObjectType,
    GraphQLScalarType,
    GraphQLSchema,
    InlineFragmentNode,
    OperationType,
    specified_rules,
)
from graphql import parse as graphql_parse
from graphql.execution.values import get_argument_values, get_variable_values
from graphql.language import OperationDefinitionNode
from graphql.type import (
    get_nullable_type,
    is_list_type,
    is_non_null_type,
)
from strawberry.schema.schema import validate_document
from strawberry.types import ExecutionResult
from strawberry.types.nodes import SelectedField

from datajunction_server.api.graphql.planner import Decline, PlannedRow

logger = logging.getLogger(__name__)

# Fields whose Strawberry resolver only reshapes what the planner fetched.
_ATTRIBUTE_RESOLVERS = {
    ("NodeRevision", "catalog"),
    ("NodeRevision", "columns"),
    ("NodeRevision", "dimension_links"),
}
# Fields read differently from ``obj.<python_name>``.
_READERS = {
    ("Node", "git_info"): "getattr(o, '_resolved_git_info', None)",
    ("NodeRevision", "primary_key"): "[c.name for c in o.primary_key()]",
}
_CACHE_LIMIT = 256


class NullViolation(Exception):
    """A non-null field was null; null propagation is left to the executor."""


def _null() -> None:
    raise NullViolation


@dataclass
class RootField:
    """A root query field the fast path can serve."""

    resolver: Callable  # called as resolver(info=..., **kwargs)
    plan: Callable  # raises ``Decline`` when the planner would not serve it
    arguments: dict[str, str]  # GraphQL argument name -> resolver keyword


@dataclass
class FastInfo:
    """The slice of Strawberry's ``Info`` the resolver and planner read."""

    context: Any
    selected_fields: list[SelectedField]


@dataclass
class Compiled:
    """A compiled operation."""

    operation: OperationDefinitionNode
    root: RootField
    root_node: FieldNode
    response_key: str
    selected: SelectedField
    build: Callable[[Any], Any]
    argument_names: list[str] = field(default_factory=list)


class _Compiler:
    """Turns one operation's selection set into generated builder functions."""

    def __init__(self, schema: GraphQLSchema, fragments: dict):
        self.schema = schema
        self.fragments = fragments
        self.namespace: dict[str, Any] = {"_null": _null}
        self.source: list[str] = []
        self.count = 0

    def name(self, prefix: str, value: Any) -> str:
        self.count += 1
        key = f"{prefix}{self.count}"
        self.namespace[key] = value
        return key

    def collect(self, selection_set, gtype: GraphQLObjectType, out: dict) -> None:
        """Flatten fragments in selection order; decline what is not simple."""
        for sel in selection_set.selections:
            if sel.directives:
                raise Decline("directive")
            if isinstance(sel, FieldNode):
                key = sel.alias.value if sel.alias else sel.name.value
                if key in out:
                    raise Decline("repeated response key")
                out[key] = sel
                continue
            if isinstance(sel, FragmentSpreadNode):
                fragment = self.fragments[sel.name.value]
                condition = fragment.type_condition
                body = fragment.selection_set
            else:
                assert isinstance(sel, InlineFragmentNode)
                condition = sel.type_condition
                body = sel.selection_set
            if condition is not None and condition.name.value != gtype.name:
                raise Decline("fragment type condition")  # pragma: no cover
            self.collect(body, gtype, out)

    def leaf(self, gtype, v: str) -> str:
        if isinstance(gtype, GraphQLEnumType):
            names = self.name(
                "_e",
                {value.value: key for key, value in gtype.values.items()},
            )
            return f"({names}[{v}] if {v} in {names} else {self.name('_s', gtype.serialize)}({v}))"
        assert isinstance(gtype, GraphQLScalarType)
        serialize = self.name("_s", gtype.serialize)
        exact = {"String": "str", "Boolean": "bool", "Int": "int"}.get(gtype.name)
        if exact:
            return f"({v} if type({v}) is {exact} else {serialize}({v}))"
        return f"{serialize}({v})"

    def value(self, gtype, v: str, depth: int, selection_set) -> str:
        non_null = is_non_null_type(gtype)
        base = get_nullable_type(gtype)
        if is_list_type(base):
            item = f"x{depth}"
            inner = self.value(base.of_type, item, depth + 1, selection_set)
            inner = f"[{inner} for {item} in {v}]"
        elif isinstance(base, GraphQLObjectType):
            inner = f"{self.object(base, selection_set)}({v})"
        elif isinstance(base, (GraphQLEnumType, GraphQLScalarType)):
            inner = self.leaf(base, v)
        else:
            raise Decline("abstract type")  # pragma: no cover
        if non_null:
            return f"({inner} if {v} is not None else _null())"
        return f"(None if {v} is None else {inner})"

    def object(self, gtype: GraphQLObjectType, selection_set) -> str:
        """Generate ``def _bN(o)`` returning the response dict for one object."""
        if selection_set is None:
            raise Decline("object without selection")  # pragma: no cover
        fields: dict[str, FieldNode] = {}
        self.collect(selection_set, gtype, fields)
        self.count += 1
        fn = f"_b{self.count}"
        lines = [f"def {fn}(o):"]
        items = []
        for i, (key, node) in enumerate(fields.items()):
            name = node.name.value
            if name == "__typename":
                items.append(f"{key!r}: {gtype.name!r}")
                continue
            fdef = gtype.fields.get(name)
            if fdef is None or node.arguments:
                raise Decline("unknown field or nested argument")  # pragma: no cover
            python_name = fdef.extensions["strawberry-definition"].python_name
            ident = (gtype.name, python_name)
            default = getattr(fdef.resolve, "_is_default", False)
            if not default and ident not in _ATTRIBUTE_RESOLVERS | _READERS.keys():
                raise Decline("custom resolver")  # pragma: no cover
            if python_name == "total_count":
                raise Decline("totalCount runs a separate query")
            reader = _READERS.get(ident, f"o.{python_name}")
            lines.append(f"    v{i} = {reader}")
            expr = self.value(fdef.type, f"v{i}", 0, node.selection_set)
            lines.append(f"    r{i} = {expr}")
            items.append(f"{key!r}: r{i}")
        lines.append("    return {" + ", ".join(items) + "}")
        self.source.append("\n".join(lines))
        return fn

    def build(self, gtype, selection_set) -> Callable:
        """The root value builder."""
        expr = self.value(gtype, "v", 0, selection_set)
        self.source.append(f"def _root(v):\n    return {expr}")
        exec("\n\n".join(self.source), self.namespace)  # noqa: S102
        return self.namespace["_root"]


class FastResponder:
    """Serves supported operations from planner output; declines everything else."""

    def __init__(
        self,
        schema: GraphQLSchema,
        roots: dict[str, RootField],
        slow_ms: float = 500.0,
    ):
        self.schema = schema
        self.roots = roots
        self.slow_ms = slow_ms
        self.cache: dict[tuple, Compiled | None] = {}
        self.served = 0

    # -- compile ------------------------------------------------------------------

    def compiled(self, query: str, operation_name: str | None) -> Compiled | None:
        """The compiled operation, or ``None`` if it must use the executor."""
        key = (query, operation_name)
        if key not in self.cache:
            if len(self.cache) >= _CACHE_LIMIT:
                self.cache.clear()
            try:
                self.cache[key] = self._compile(query, operation_name)
            except Exception as reason:  # parse errors, declines, anything odd
                logger.debug("graphql fast path declined: %r", reason)
                self.cache[key] = None
        return self.cache[key]

    def _compile(self, query: str, operation_name: str | None) -> Compiled:
        document = graphql_parse(query)
        if validate_document(self.schema, document, tuple(specified_rules)):
            raise Decline("invalid document")
        operations = [
            d for d in document.definitions if isinstance(d, OperationDefinitionNode)
        ]
        if operation_name is None and len(operations) == 1:
            operation = operations[0]
        else:
            matching = [
                o for o in operations if o.name and o.name.value == operation_name
            ]
            if len(matching) != 1:
                raise Decline("operation not found")
            operation = matching[0]
        if operation.operation != OperationType.QUERY:  # pragma: no cover
            raise Decline("not a query")
        fragments = {
            d.name.value: d
            for d in document.definitions
            if isinstance(d, FragmentDefinitionNode)
        }
        selections = operation.selection_set.selections
        if len(selections) != 1 or not isinstance(selections[0], FieldNode):
            raise Decline("not a single root field")
        root_node = selections[0]
        root = self.roots.get(root_node.name.value)
        if root is None or root_node.directives:
            raise Decline("unsupported root field")
        names = [a.name.value for a in root_node.arguments]
        if not set(names) <= set(root.arguments):
            raise Decline("unsupported argument")
        root_def = self.schema.query_type.fields[root_node.name.value]  # type: ignore[union-attr]

        compiler = _Compiler(self.schema, fragments)
        selected = _selected_field(root_node, root_def.type, compiler)
        build = compiler.build(root_def.type, root_node.selection_set)
        info = FastInfo(context=None, selected_fields=[selected])
        root.plan(info)  # raises Decline if the planner would not serve it
        return Compiled(
            operation=operation,
            root=root,
            root_node=root_node,
            response_key=root_node.alias.value
            if root_node.alias
            else root_node.name.value,
            selected=selected,
            build=build,
            argument_names=names,
        )

    # -- serve --------------------------------------------------------------------

    async def serve(self, request_data: Any, context: Any) -> ExecutionResult | None:
        """The result, or ``None`` to use the executor. Never raises."""
        settings = context["settings"]
        if not (settings.graphql_fast_response and settings.graphql_query_planner):
            return None
        if request_data.query is None:  # pragma: no cover
            return None
        compiled = self.compiled(request_data.query, request_data.operation_name)
        if compiled is None:
            return None
        try:
            data = await self._run(compiled, request_data.variables or {}, context)
        except (Decline, NullViolation) as reason:
            logger.debug("graphql fast path fell back: %r", reason)
            return None
        except Exception as exc:
            logger.warning("graphql fast path failed, using the executor: %r", exc)
            return None
        self.served += 1
        return ExecutionResult(data=data, errors=None)

    async def _run(self, compiled: Compiled, variables: dict, context: Any) -> dict:
        coerced = get_variable_values(
            self.schema,
            compiled.operation.variable_definitions or (),
            variables,
        )
        if isinstance(coerced, list):
            raise Decline("variable errors")
        root_def = self.schema.query_type.fields[compiled.root_node.name.value]  # type: ignore[union-attr]
        values = get_argument_values(root_def, compiled.root_node, coerced)
        kwargs = {
            compiled.root.arguments[name]: values[name]
            for name in compiled.argument_names
            if name in values
        }
        info = FastInfo(context=context, selected_fields=[compiled.selected])
        start = time.monotonic()
        result = await compiled.root.resolver(info=info, **kwargs)
        # The resolver falls back to ORM objects when the planner declines late.
        edges = getattr(result, "edges", None)
        if edges and not isinstance(edges[0].node, PlannedRow):
            raise Decline("planner declined")  # pragma: no cover
        data = {compiled.response_key: compiled.build(result)}
        elapsed = (time.monotonic() - start) * 1000
        if elapsed >= self.slow_ms:
            logger.warning(
                "[GQL] slow_resolver path=%s elapsed_ms=%.1f",
                [compiled.response_key],
                elapsed,
            )
        return data


def _selected_field(node: FieldNode, gtype, compiler: _Compiler) -> SelectedField:
    """Build the planner's view of ``node`` from the flattened selection."""
    named = get_nullable_type(gtype)
    while is_list_type(named):
        named = get_nullable_type(named.of_type)
    selections: list[SelectedField] = []
    if node.selection_set is not None:
        assert isinstance(named, GraphQLObjectType)
        flat: dict[str, FieldNode] = {}
        compiler.collect(node.selection_set, named, flat)
        for key, child in flat.items():
            name = child.name.value
            if name == "__typename":
                continue
            fdef = named.fields.get(name)
            if fdef is None or child.arguments:
                raise Decline("unknown field or nested argument")
            selections.append(_selected_field(child, fdef.type, compiler))
    return SelectedField(
        name=node.name.value,
        directives={},
        arguments={},
        selections=selections,  # type: ignore[arg-type]
        alias=node.alias.value if node.alias else None,
    )
