"""
Helper methods for namespaces endpoints.
"""

import logging
import os
import re
import textwrap
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from io import StringIO
from typing import cast

from ruamel.yaml import YAML
from ruamel.yaml.comments import Comment, CommentedMap, CommentedSeq
from sqlalchemy import bindparam, delete, func, or_, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload
from yamlfix import fix_code
from yamlfix.model import YamlfixConfig, YamlNodeStyle

from datajunction_server.api.helpers import get_node_namespace
from datajunction_server.database.deployment import Deployment
from datajunction_server.database.history import History
from datajunction_server.database.namespace import NodeNamespace
from datajunction_server.database.node import Column, Node, NodeRevision
from datajunction_server.database.rbac import Role, RoleAssignment, RoleScope
from datajunction_server.database.user import PrincipalKind, User
from datajunction_server.errors import (
    DJActionNotAllowedException,
    DJAlreadyExistsException,
    DJDoesNotExistException,
    DJInvalidInputException,
)
from datajunction_server.internal.access.authorization import (
    AccessChecker,
    AccessDenialMode,
    AuthContext,
)
from datajunction_server.internal.history import ActivityType, EntityType
from datajunction_server.internal.materializations import (
    collect_materialization_teardowns,
    stop_materialization_workflows,
)
from datajunction_server.internal.namespace_locks import (
    lock_namespace_boundary_lifecycle,
)
from datajunction_server.internal.nodes import get_single_cube_revision_metadata
from datajunction_server.models.access import (
    ResourceAction,
    namespace_boundary_scope_targets,
)
from datajunction_server.models.deployment import (
    CubeSpec,
    DeploymentSourceType,
    GitDeploymentSource,
    LocalDeploymentSource,
    MetricSpec,
    NamespaceSourcesResponse,
    NodeSpec,
)
from datajunction_server.models.dimensionlink import LinkType
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.models.namespace import (
    BranchInfo,
    HardDeleteResponse,
    ImpactedNode,
    ImpactedNodes,
    NamespaceProvisionResponse,
    NamespaceWriteResult,
    NamespaceWriteStatus,
)
from datajunction_server.models.node import NodeMinimumDetail
from datajunction_server.models.node_type import NodeType
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.sql.dag import topological_sort
from datajunction_server.typing import UTCDatetime
from datajunction_server.utils import SEPARATOR

logger = logging.getLogger(__name__)

# A list of namespace names that cannot be used because they are
# part of a list of reserved SQL keywords
RESERVED_NAMESPACE_NAMES = [
    "user",
]


async def get_nodes_in_namespace(
    session: AsyncSession,
    namespace: str,
    node_type: NodeType | None = None,
    include_deactivated: bool = False,
) -> list[NodeMinimumDetail]:
    """
    Gets a list of node names in the namespace
    """
    return await NodeNamespace.list_nodes(
        session,
        namespace,
        node_type=node_type,
        include_deactivated=include_deactivated,
    )


async def get_nodes_in_namespace_detailed(
    session: AsyncSession,
    namespace: str,
    node_type: NodeType | None = None,
) -> list[Node]:
    """
    Gets a list of node names (w/ full details) in the namespace
    """
    await get_node_namespace(session, namespace)
    list_nodes_query = (
        select(Node)
        .where(
            or_(
                Node.namespace.like(f"{namespace}.%"),
                Node.namespace == namespace,
            ),
            Node.current_version == NodeRevision.version,
            Node.name == NodeRevision.name,
            Node.type == node_type if node_type else True,  # type: ignore
            Node.deactivated_at.is_(None),
        )
        .options(
            joinedload(Node.current).options(
                *NodeRevision.default_load_options(),
                selectinload(NodeRevision.cube_elements),  # Needed for cube exports
            ),
            joinedload(Node.tags),
        )
    )
    return (await session.execute(list_nodes_query)).unique().scalars().all()


async def list_namespaces_in_hierarchy(
    session: AsyncSession,
    namespace: str,
) -> list[NodeNamespace]:
    """
    Get all namespaces in hierarchy under the specified namespace
    """
    statement = select(NodeNamespace).where(
        or_(
            NodeNamespace.namespace.startswith(
                f"{namespace}.",
                autoescape=True,
            ),
            NodeNamespace.namespace == namespace,
        ),
    )
    namespaces = (await session.execute(statement)).scalars().all()
    if len(namespaces) == 0:
        raise DJDoesNotExistException(
            message=(f"Namespace `{namespace}` does not exist."),
            http_status_code=404,
        )
    return namespaces


async def mark_namespace_deactivated(
    session: AsyncSession,
    namespace: NodeNamespace,
    current_user: User,
    save_history: Callable,
    message: str | None = None,
):
    """
    Deactivates the node namespace and updates history indicating so
    """
    now = datetime.now(UTC)
    namespace.deactivated_at = UTCDatetime(
        year=now.year,
        month=now.month,
        day=now.day,
        hour=now.hour,
        minute=now.minute,
        second=now.second,
    )
    await save_history(
        event=History(
            entity_type=EntityType.NAMESPACE,
            entity_name=namespace.namespace,
            node=None,
            activity_type=ActivityType.DELETE,
            details={"message": message or ""},
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()


async def mark_namespace_restored(
    session: AsyncSession,
    namespace: NodeNamespace,
    current_user: User,
    save_history: Callable,
    message: str | None = None,
):
    """
    Restores the node namespace and updates history indicating so
    """
    namespace.deactivated_at = None  # type: ignore
    await save_history(
        event=History(
            entity_type=EntityType.NAMESPACE,
            entity_name=namespace.namespace,
            node=None,
            activity_type=ActivityType.RESTORE,
            details={"message": message or ""},
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()


def validate_namespace(namespace: str):
    """
    Validate that the namespace parts are valid (i.e., cannot start with numbers or be empty)
    """
    parts = namespace.split(SEPARATOR)
    for part in parts:
        if (
            not part
            or not re.match("^[a-zA-Z][a-zA-Z0-9_]*$", part)
            or part in RESERVED_NAMESPACE_NAMES
        ):
            raise DJInvalidInputException(
                f"{namespace} is not a valid namespace. Namespace parts cannot start with numbers"
                f", be empty, or use the reserved keyword [{', '.join(RESERVED_NAMESPACE_NAMES)}]",
            )


def get_parent_namespaces(namespace: str):
    """
    Return a list of all parent namespaces
    """
    parts = namespace.split(SEPARATOR)
    return [SEPARATOR.join(parts[0:i]) for i in range(len(parts)) if parts[0:i]]


async def namespaces_to_authorize(
    session: AsyncSession,
    namespace: str,
    include_parents: bool,
) -> list[str]:
    """
    The namespaces a create request would create or reactivate.

    ``namespace`` is always included: even when it already exists the request can
    reactivate it, so a grant on an ancestor is never a substitute for one on the
    namespace itself. Ancestors that already exist are excluded, since they are
    not mutated -- requiring one would reject a caller whose grant is scoped below
    it (``finance.*`` does not match ``finance``).
    """
    if not include_parents:
        return [namespace]

    parents = get_parent_namespaces(namespace)
    existing = set(
        (
            await session.execute(
                select(NodeNamespace.namespace).where(
                    NodeNamespace.namespace.in_(parents),
                ),
            )
        )
        .scalars()
        .all(),
    )
    return [parent for parent in parents if parent not in existing] + [namespace]


# The branch taken as the default when no row in the git chain has
# ``default_branch``. Git roots made before that column existed, a
# ``PATCH /namespaces/{ns}/git`` without it, and a namespace that a first CI
# push stamps all have none. Without this, the namespace that tracks ``main``
# deploys as a feature branch: a one-day backfill and no coverage backfill.
ASSUMED_DEFAULT_BRANCH = "main"


def resolve_git_info_from_map(
    namespace: str,
    ns_map: dict,
) -> dict | None:
    """
    Resolve git info for a namespace using a pre-loaded map of NodeNamespace rows.

    The map must contain all string ancestors of ``namespace`` (and their FK-hop
    parents if applicable) — callers are responsible for pre-loading these rows.
    This is the pure resolution logic extracted from ``get_git_info_for_namespace``
    so it can be shared with batch DataLoader callers.
    """
    ancestor_names = get_parent_namespaces(namespace) + [namespace]
    reversed_names = list(reversed(ancestor_names))

    branch_ns = next(
        (ns_map[n] for n in reversed_names if ns_map.get(n) and ns_map[n].git_branch),
        None,
    )

    # Rows git config resolves from, most specific first.
    # A pre-loaded FK parent outside the hierarchy leads.
    candidates: list[NodeNamespace] = []
    if (
        branch_ns
        and branch_ns.parent_namespace
        and branch_ns.parent_namespace not in ancestor_names
        and branch_ns.parent_namespace in ns_map
    ):
        candidates.append(ns_map[branch_ns.parent_namespace])
    candidates.extend(ns_map[n] for n in reversed_names if ns_map.get(n))

    config_ns = next((ns for ns in candidates if ns.github_repo_path), None)

    if not config_ns:
        return None

    branch = branch_ns.git_branch if branch_ns else None
    # The default branch may sit on another row.
    default_branch = next(
        (ns.default_branch for ns in candidates if ns.default_branch),
        None,
    )
    # Effective git_only cascades: any ancestor (or the namespace itself)
    # with git_only=True locks all descendants. Without this the UI would
    # treat a child namespace as editable when its parent is locked,
    # while the backend's check_namespace_not_git_only correctly rejects
    # the mutation — desynced UX.
    effective_git_only = any(
        ns_map[n].git_only for n in ancestor_names if ns_map.get(n)
    )
    return {
        "repo": config_ns.github_repo_path,
        "branch": branch,
        "default_branch": default_branch,
        "path": config_ns.git_path,
        "is_default_branch": (
            branch is None  # root namespace — no branch means it IS the default
            or branch == (default_branch or ASSUMED_DEFAULT_BRANCH)
        ),
        "parent_namespace": branch_ns.parent_namespace if branch_ns else None,
        "git_only": effective_git_only,
        # The namespace that owns the repo path. Lets callers tell apart
        # the git root from descendants that inherit it.
        "git_root_namespace": config_ns.namespace,
        # Name of the branch namespace this lookup resolves through. Equals
        # ``namespace`` when called against the branch itself, or the
        # ancestor branch namespace when called against a descendant. The UI
        # uses this to show branch-scoped controls (Git Settings, Sync to
        # Git, Create PR) on every page under the branch, while still being
        # able to distinguish "this IS the branch" from "this is INSIDE the
        # branch."
        "branch_namespace": branch_ns.namespace if branch_ns else None,
    }


async def get_git_info_for_namespace(
    session: AsyncSession,
    namespace: str,
    *,
    active_only: bool = False,
) -> dict | None:
    """
    Return git repository info for a namespace.

    Algorithm:
    1. Batch-load all string ancestors (e.g. ``projectx``, ``projectx.feature_one``
       for ``projectx.feature_one.cubes``) and find the nearest one with
       ``git_branch`` set — that is the branch namespace.
    2. If the branch namespace has ``parent_namespace`` set, do one FK hop to
       load the git root (which carries ``github_repo_path`` / ``git_path``).
       Otherwise, look for ``github_repo_path`` among the string ancestors
       (self-contained root case).
    3. Take ``default_branch`` from the first row that has one, in the same
       order — branch namespaces carry the repo path but not the default branch.
    """
    git_info = await get_git_info_for_namespaces(
        session,
        [namespace],
        active_only=active_only,
    )
    return git_info[namespace]


async def get_git_info_for_namespaces(
    session: AsyncSession,
    namespaces: list[str],
    *,
    active_only: bool = False,
) -> dict[str, dict | None]:
    """
    Return git repository info for many namespaces in at most two queries.

    Loads every ancestor in one query, then the git roots that branch
    namespaces link to outside their own hierarchy in a second.
    """
    ancestors = {
        namespace: get_parent_namespaces(namespace) + [namespace]
        for namespace in namespaces
    }
    all_names = {name for names in ancestors.values() for name in names}
    stmt = select(NodeNamespace).where(NodeNamespace.namespace.in_(all_names))
    if active_only:
        stmt = stmt.where(NodeNamespace.deactivated_at.is_(None))
    rows = (await session.execute(stmt)).scalars().all()
    ns_map = {ns.namespace: ns for ns in rows}

    missing_parents: set[str] = set()
    for names in ancestors.values():
        for name in reversed(names):
            row = ns_map.get(name)
            if row and row.git_branch:
                if row.parent_namespace and row.parent_namespace not in ns_map:
                    missing_parents.add(row.parent_namespace)
                break
    if missing_parents:
        parent_stmt = select(NodeNamespace).where(
            NodeNamespace.namespace.in_(missing_parents),
        )
        if active_only:
            parent_stmt = parent_stmt.where(NodeNamespace.deactivated_at.is_(None))
        parent_rows = (await session.execute(parent_stmt)).scalars().all()
        ns_map.update({ns.namespace: ns for ns in parent_rows})

    return {
        namespace: resolve_git_info_from_map(namespace, ns_map)
        for namespace in namespaces
    }


async def create_namespace(
    session: AsyncSession,
    namespace: str,
    current_user: User,
    save_history: Callable,
    include_parents: bool = True,
    is_governed_boundary: bool = False,
) -> list[str]:
    """
    Creates a namespace entry in the database table.
    """
    logger.info("Creating namespace `%s` and any parent namespaces", namespace)

    validate_namespace(namespace)
    parents = (
        get_parent_namespaces(namespace) + [namespace]
        if include_parents
        else [namespace]
    )
    history_events = []
    for parent_namespace in parents:
        if not await get_node_namespace(  # pragma: no cover
            session=session,
            namespace=parent_namespace,
            raise_if_not_exists=False,
        ):
            logger.info("Created namespace `%s`", parent_namespace)
            node_namespace = NodeNamespace(
                namespace=parent_namespace,
                is_governed_boundary=(
                    is_governed_boundary and parent_namespace == namespace
                ),
            )
            session.add(node_namespace)
            history_events.append(
                History(
                    entity_type=EntityType.NAMESPACE,
                    entity_name=namespace,
                    node=None,
                    activity_type=ActivityType.CREATE,
                    user=current_user.username,
                ),
            )
    for event in history_events:
        await save_history(
            event=event,
            session=session,
        )
    await session.commit()
    return parents


def _namespace_boundary_scopes(
    namespace: str,
    action: ResourceAction,
) -> list[RoleScope]:
    return [
        RoleScope(
            action=action,
            scope_type=scope_type,
            scope_value=scope_value,
        )
        for scope_type, scope_value in namespace_boundary_scope_targets(namespace)
    ]


def _matches_creator_owned_pattern(
    namespace: str,
    patterns: Sequence[str],
) -> bool:
    return any(
        namespace == pattern
        or (
            pattern.endswith(f"{SEPARATOR}*")
            and namespace.startswith(pattern.removesuffix("*"))
        )
        for pattern in patterns
    )


async def _validate_namespace_creation_parent(
    session: AsyncSession,
    namespace: str,
) -> None:
    """Reject direct child creation under a Git root."""
    parent = namespace.rsplit(SEPARATOR, 1)[0] if SEPARATOR in namespace else None
    if parent:
        parent_ns = await NodeNamespace.get(session, parent, raise_if_not_exists=False)
        if parent_ns and parent_ns.github_repo_path and parent_ns.git_branch is None:
            raise DJInvalidInputException(
                message=(
                    f"Cannot create namespace '{namespace}' under git root '{parent}'. "
                    "Create a new branch under this namespace instead."
                ),
            )


async def _overlapping_namespace_boundary(
    session: AsyncSession,
    namespace: str,
) -> str | None:
    """Return a governed ancestor or descendant boundary."""
    ancestor_names = get_parent_namespaces(namespace)
    descendant_boundary = NodeNamespace.namespace.startswith(
        f"{namespace}.",
        autoescape=True,
    )
    overlap_filter = (
        or_(NodeNamespace.namespace.in_(ancestor_names), descendant_boundary)
        if ancestor_names
        else descendant_boundary
    )
    return await session.scalar(
        select(NodeNamespace.namespace)
        .where(
            NodeNamespace.is_governed_boundary.is_(True),
            overlap_filter,
        )
        .limit(1),
    )


def _role_creation_history(role: Role, current_user: User) -> History:
    return History(
        entity_type=EntityType.ROLE,
        entity_name=role.name,
        activity_type=ActivityType.CREATE,
        user=current_user.username,
        post={
            "id": role.id,
            "name": role.name,
            "description": role.description,
            "scopes": [
                {
                    "action": scope.action.value,
                    "scope_type": scope.scope_type.value,
                    "scope_value": scope.scope_value,
                }
                for scope in role.scopes
            ],
        },
    )


def _assignment_creation_history(
    *,
    principal: User,
    role: Role,
    current_user: User,
) -> History:
    return History(
        entity_type=EntityType.ROLE_ASSIGNMENT,
        entity_name=f"{principal.username}:{role.name}",
        activity_type=ActivityType.CREATE,
        user=current_user.username,
        post={
            "principal_id": principal.id,
            "principal_username": principal.username,
            "role_id": role.id,
            "role_name": role.name,
            "granted_by_id": current_user.id,
            "expires_at": None,
        },
    )


async def _stage_creator_owner_role(
    *,
    session: AsyncSession,
    namespace: str,
    current_user: User,
    creator_owned_namespace_patterns: Sequence[str],
) -> bool:
    if not _matches_creator_owned_pattern(
        namespace,
        creator_owned_namespace_patterns,
    ):
        return False

    if await _overlapping_namespace_boundary(
        session,
        namespace,
    ):
        return False
    if current_user.kind != PrincipalKind.USER:
        raise DJInvalidInputException(
            message="Only user principals can own creator-owned namespaces",
        )

    owner_role_name = f"namespace:{namespace}:owners"
    if await Role.get_by_name(session, owner_role_name, include_deleted=True):
        raise DJAlreadyExistsException(
            message=f"Role `{owner_role_name}` already exists",
        )
    owner_role = Role(
        name=owner_role_name,
        description=f"Creator ownership for namespace boundary {namespace}",
        created_by_id=current_user.id,
        scopes=_namespace_boundary_scopes(namespace, ResourceAction.MANAGE),
    )
    session.add(owner_role)
    await session.flush()
    session.add_all(
        [
            RoleAssignment(
                principal_id=current_user.id,
                role_id=owner_role.id,
                granted_by_id=current_user.id,
            ),
            _role_creation_history(owner_role, current_user),
            _assignment_creation_history(
                principal=current_user,
                role=owner_role,
                current_user=current_user,
            ),
        ],
    )
    return True


async def provision_namespace_boundary(
    *,
    session: AsyncSession,
    namespace: str,
    current_user: User,
    owner_group: str,
    deployer_service_accounts: list[str],
) -> NamespaceProvisionResponse:
    """
    Create a namespace boundary and its RBAC assignments in one transaction.

    The caller authorizes the role scopes before calling this function. The
    provisioner only accepts a group owner and service-account deployers, so it
    never promotes the creator's WRITE access into MANAGE.
    """
    validate_namespace(namespace)
    await lock_namespace_boundary_lifecycle(session)
    existing_namespace = await NodeNamespace.get(
        session,
        namespace,
        raise_if_not_exists=False,
    )
    if existing_namespace:
        if existing_namespace.deactivated_at:
            raise DJAlreadyExistsException(
                message=(
                    f"Node namespace `{namespace}` is deactivated. Restore it through "
                    f"`POST /namespaces/{namespace}/restore/`."
                ),
            )
        raise DJAlreadyExistsException(
            message=f"Node namespace `{namespace}` already exists",
        )
    await _validate_namespace_creation_parent(session, namespace)
    if overlapping_boundary := await _overlapping_namespace_boundary(
        session,
        namespace,
    ):
        raise DJInvalidInputException(
            message=(
                f"Namespace boundary `{namespace}` overlaps governed boundary "
                f"`{overlapping_boundary}`. Nested governed boundaries are not supported."
            ),
        )

    principal_names = [owner_group, *deployer_service_accounts]
    if len(set(principal_names)) != len(principal_names):
        raise DJInvalidInputException("Owner and deployer principals must be unique")
    principals = await User.get_by_usernames(session, principal_names, options=[])
    owner = principals[0]
    deployers = principals[1:]
    if owner.kind != PrincipalKind.GROUP:
        raise DJInvalidInputException(
            message=f"Owner principal `{owner_group}` must be a group",
        )
    invalid_deployers = [
        principal.username
        for principal in deployers
        if principal.kind != PrincipalKind.SERVICE_ACCOUNT
    ]
    if invalid_deployers:
        raise DJInvalidInputException(
            message=(
                "Deployer principals must be service accounts: "
                + ", ".join(invalid_deployers)
            ),
        )

    owner_role_name = f"namespace:{namespace}:owners"
    role_names = [owner_role_name]
    deployer_role_name: str | None = None
    if deployers:
        deployer_role_name = f"namespace:{namespace}:deployers"
        role_names.append(deployer_role_name)
    for role_name in role_names:
        if await Role.get_by_name(session, role_name):
            raise DJAlreadyExistsException(message=f"Role `{role_name}` already exists")

    session.add(NodeNamespace(namespace=namespace, is_governed_boundary=True))
    session.add(
        History(
            entity_type=EntityType.NAMESPACE,
            entity_name=namespace,
            node=None,
            activity_type=ActivityType.CREATE,
            user=current_user.username,
        ),
    )
    owner_role = Role(
        name=owner_role_name,
        description=f"Owner group for namespace boundary {namespace}",
        created_by_id=current_user.id,
        scopes=_namespace_boundary_scopes(namespace, ResourceAction.MANAGE),
    )
    session.add(owner_role)
    await session.flush()
    owner_assignment = RoleAssignment(
        principal_id=owner.id,
        role_id=owner_role.id,
        granted_by_id=current_user.id,
    )
    session.add_all(
        [
            owner_assignment,
            _role_creation_history(owner_role, current_user),
            _assignment_creation_history(
                principal=owner,
                role=owner_role,
                current_user=current_user,
            ),
        ],
    )

    if deployer_role_name:
        deployer_role = Role(
            name=deployer_role_name,
            description=f"Deployment access for namespace boundary {namespace}",
            created_by_id=current_user.id,
            scopes=_namespace_boundary_scopes(namespace, ResourceAction.DELETE),
        )
        session.add(deployer_role)
        await session.flush()
        deployer_assignments = [
            RoleAssignment(
                principal_id=deployer.id,
                role_id=deployer_role.id,
                granted_by_id=current_user.id,
            )
            for deployer in deployers
        ]
        session.add_all(
            [
                *deployer_assignments,
                _role_creation_history(deployer_role, current_user),
                *[
                    _assignment_creation_history(
                        principal=deployer,
                        role=deployer_role,
                        current_user=current_user,
                    )
                    for deployer in deployers
                ],
            ],
        )

    await session.commit()
    return NamespaceProvisionResponse(
        namespace=namespace,
        owner_role=owner_role_name,
        deployer_role=deployer_role_name,
    )


async def create_or_reactivate_namespace(
    namespace: str,
    *,
    include_parents: bool,
    session: AsyncSession,
    current_user: User,
    save_history: Callable,
    creator_owned_namespace_patterns: Sequence[str],
) -> NamespaceWriteResult:
    """
    Create or reactivate a node namespace.

    Shared by the create-namespace endpoint and the internal register_table /
    register_view callers. Returns what happened so the API layer can shape the
    response; callers that only need the namespace to exist can ignore it.
    Access control is enforced by each caller, not here, so this must only be
    reached from a path that has already authorized the write.
    """
    validate_namespace(namespace)
    if _matches_creator_owned_pattern(
        namespace,
        creator_owned_namespace_patterns,
    ):
        await lock_namespace_boundary_lifecycle(session)
    if node_namespace := await NodeNamespace.get(
        session,
        namespace,
        raise_if_not_exists=False,
    ):  # pragma: no cover
        if node_namespace.deactivated_at:
            node_namespace.deactivated_at = None
            session.add(node_namespace)
            await session.commit()
            return NamespaceWriteResult(
                status=NamespaceWriteStatus.REACTIVATED,
                namespaces=[namespace],
            )
        return NamespaceWriteResult(
            status=NamespaceWriteStatus.ALREADY_EXISTS,
            namespaces=[namespace],
        )
    await _validate_namespace_creation_parent(session, namespace)
    is_governed_boundary = await _stage_creator_owner_role(
        session=session,
        namespace=namespace,
        current_user=current_user,
        creator_owned_namespace_patterns=creator_owned_namespace_patterns,
    )

    created_namespaces = await create_namespace(
        session=session,
        namespace=namespace,
        include_parents=include_parents,
        current_user=current_user,
        save_history=save_history,
        is_governed_boundary=is_governed_boundary,
    )
    return NamespaceWriteResult(
        status=NamespaceWriteStatus.CREATED,
        namespaces=created_namespaces,
    )


async def hard_delete_nodes(
    session: AsyncSession,
    node_ids: list[int],
    current_user: User,
) -> ImpactedNodes:
    """
    Bulk hard-delete a set of nodes by id, attributing downstream + dimension-link
    impact and staging history, then removing the nodes in a single statement.

    FK ``ON DELETE CASCADE`` removes all child rows (revisions, columns, links,
    availability, materializations) and the ``noderelationship`` edges — fast as
    long as every cascade-target FK is indexed (see ``add_missing_fk_indexes``).
    Instead of an O(N) per-node downstream BFS, impact is computed with two bulk
    recursive CTEs.

    Does NOT commit — the caller owns the transaction (the namespace hard-delete
    endpoint, or a deployment SAVEPOINT). Shared by ``hard_delete_namespace`` and
    the deployment orchestrator so both apply identical semantics.
    """
    impacted_downstreams: dict[str, list[str]] = defaultdict(list)
    impacted_links: dict[str, list[str]] = defaultdict(list)
    if not node_ids:
        return ImpactedNodes(downstreams=[], links=[])

    node_rows = (
        await session.execute(
            select(Node.id, Node.name, Node.type)
            .where(Node.id.in_(node_ids))
            .order_by(Node.name),
        )
    ).all()
    node_id_to_name = {row.id: row.name for row in node_rows}
    dimension_ids = [row.id for row in node_rows if row.type == NodeType.DIMENSION]

    # Transitive downstream attribution: a downstream node D is "caused by" every
    # deleted ancestor X with a path X -> ... -> D in the noderelationship graph.
    downstream_rows = await session.execute(
        text(
            """
            WITH RECURSIVE descendants(deleted_id, current_id) AS (
                SELECT id, id FROM node WHERE id IN :deleted_ids
              UNION
                SELECT d.deleted_id, n.id
                FROM descendants d
                JOIN noderelationship rel ON rel.parent_id = d.current_id
                JOIN noderevision nr ON nr.id = rel.child_id
                JOIN node n
                  ON n.id = nr.node_id
                 AND n.current_version = nr.version
                WHERE n.deactivated_at IS NULL
            )
            SELECT DISTINCT d.deleted_id, n.name
            FROM descendants d
            JOIN node n ON n.id = d.current_id
            WHERE d.current_id NOT IN :deleted_ids
            """,
        ).bindparams(bindparam("deleted_ids", expanding=True)),
        {"deleted_ids": node_ids},
    )
    downstream_pairs: dict[str, list[int]] = defaultdict(list)
    for parent_id, child_name in downstream_rows.all():
        downstream_pairs[child_name].append(parent_id)
    for child_name, parent_ids in downstream_pairs.items():
        ordered = sorted(parent_ids, key=lambda pid: node_id_to_name[pid])
        impacted_downstreams[child_name] = [node_id_to_name[pid] for pid in ordered]

    if dimension_ids:
        # Consumers (transitively) of any deleted dimension via column /
        # dimension-link edges that aren't themselves being deleted.
        link_rows = await session.execute(
            text(
                """
                WITH RECURSIVE
                edges(node_revision_id, dimension_id) AS (
                    SELECT node_revision_id, dimension_id
                    FROM "column"
                    WHERE dimension_id IS NOT NULL
                  UNION ALL
                    SELECT node_revision_id, dimension_id
                    FROM dimensionlink
                ),
                dim_graph(deleted_dim_id, reachable_dim_id) AS (
                    SELECT id, id FROM node WHERE id IN :deleted_dim_ids
                  UNION
                    SELECT dg.deleted_dim_id, n.id
                    FROM dim_graph dg
                    JOIN edges e ON e.dimension_id = dg.reachable_dim_id
                    JOIN noderevision nr ON nr.id = e.node_revision_id
                    JOIN node n
                      ON n.id = nr.node_id
                     AND n.current_version = nr.version
                    WHERE n.type = 'DIMENSION'
                      AND n.deactivated_at IS NULL
                )
                SELECT DISTINCT dg.deleted_dim_id, consumer.name
                FROM dim_graph dg
                JOIN edges e ON e.dimension_id = dg.reachable_dim_id
                JOIN noderevision nr ON nr.id = e.node_revision_id
                JOIN node consumer
                  ON consumer.id = nr.node_id
                 AND consumer.current_version = nr.version
                WHERE consumer.deactivated_at IS NULL
                  AND consumer.id NOT IN :deleted_node_ids
                """,
            ).bindparams(
                bindparam("deleted_dim_ids", expanding=True),
                bindparam("deleted_node_ids", expanding=True),
            ),
            {"deleted_dim_ids": dimension_ids, "deleted_node_ids": node_ids},
        )
        link_pairs: dict[str, list[int]] = defaultdict(list)
        for dim_id, consumer_name in link_rows.all():
            link_pairs[consumer_name].append(dim_id)
        for consumer_name, dim_ids in link_pairs.items():
            ordered = sorted(set(dim_ids), key=lambda d: node_id_to_name[d])
            impacted_links[consumer_name] = [node_id_to_name[d] for d in ordered]

    # Stage history without committing (caller commits atomically). Notifications
    # are intentionally skipped on bulk hard-delete.
    for impacted_node, causes in impacted_downstreams.items():
        session.add(
            History(
                entity_type=EntityType.DEPENDENCY,
                entity_name=impacted_node,
                activity_type=ActivityType.DELETE,
                user=current_user.username,
                details={"caused_by": causes},
            ),
        )
    for impacted_node, causes in impacted_links.items():
        session.add(
            History(
                entity_type=EntityType.DEPENDENCY,
                entity_name=impacted_node,
                activity_type=ActivityType.DELETE,
                user=current_user.username,
                details={"caused_by": causes},
            ),
        )

    await session.execute(delete(Node).where(Node.id.in_(node_ids)))

    return ImpactedNodes(
        downstreams=[
            ImpactedNode(name=downstream, caused_by=caused_by)
            for downstream, caused_by in impacted_downstreams.items()
        ],
        links=[
            ImpactedNode(name=linked, caused_by=caused_by)
            for linked, caused_by in impacted_links.items()
        ],
    )


async def authorize_namespace_deletions(
    session: AsyncSession,
    namespaces: Sequence[str],
    current_user: User,
    *,
    include_descendants: bool = False,
    lock_lifecycle: bool = True,
) -> None:
    """Require management grants for governed boundaries removed by a deletion."""
    if not namespaces:
        return
    if lock_lifecycle:
        await lock_namespace_boundary_lifecycle(session)
    targets = [NodeNamespace.namespace.in_(namespaces)]
    if include_descendants:
        targets.extend(
            NodeNamespace.namespace.startswith(f"{namespace}.", autoescape=True)
            for namespace in namespaces
        )
    governed_boundaries = (
        (
            await session.execute(
                select(NodeNamespace.namespace)
                .where(NodeNamespace.is_governed_boundary.is_(True), or_(*targets))
                .order_by(NodeNamespace.namespace),
            )
        )
        .scalars()
        .all()
    )
    if governed_boundaries:
        checker = AccessChecker(await AuthContext.from_user(session, current_user))
        checker.add_namespaces(list(governed_boundaries), ResourceAction.MANAGE)
        await checker.check(
            on_denied=AccessDenialMode.RAISE,
            require_explicit_grant=True,
        )


async def hard_delete_namespace(
    session: AsyncSession,
    namespace: str,
    current_user: User,
    save_history: Callable,
    cascade: bool = False,
    query_service_client: QueryServiceClient | None = None,
    request_headers: dict[str, str] | None = None,
) -> HardDeleteResponse:
    """
    Hard delete a node namespace.

    Materializations under the namespace are read before the delete and their
    workflows stopped after the commit: the rows naming those workflows go away with
    the nodes, so a namespace deleted without this leaves the query service running
    jobs no one can find again, let alone stop.
    """
    await authorize_namespace_deletions(
        session,
        [namespace],
        current_user,
        include_descendants=True,
    )
    node_rows = (
        await session.execute(
            select(Node.id, Node.name, Node.type)
            .where(
                or_(
                    Node.namespace.startswith(f"{namespace}.", autoescape=True),
                    Node.namespace == namespace,
                ),
            )
            .order_by(Node.name),
        )
    ).all()
    node_names = [row.name for row in node_rows]
    node_ids = [row.id for row in node_rows]

    if not cascade and node_names:
        raise DJActionNotAllowedException(
            message=(
                f"Cannot hard delete namespace `{namespace}` as there are still the "
                f"following nodes under it: `{node_names}`. Set `cascade` to true to "
                "additionally hard delete the above nodes in this namespace. WARNING:"
                " this action cannot be undone."
            ),
        )
    teardowns = await collect_materialization_teardowns(session, node_names)
    impacted = await hard_delete_nodes(session, node_ids, current_user)

    # Delete namespaces in the same transaction so the whole operation is
    # atomic.
    namespaces = await list_namespaces_in_hierarchy(session, namespace)
    deleted_namespaces = [ns.namespace for ns in namespaces]

    # Nullify ``parent_namespace`` on any namespaces that reference one of
    # the to-be-deleted namespaces — e.g., sibling branches whose name
    # doesn't start with ``namespace`` but that point to it as parent.
    # Without this the namespace delete trips the self-FK.
    await session.execute(
        update(NodeNamespace)
        .where(NodeNamespace.parent_namespace.in_(deleted_namespaces))
        .where(~NodeNamespace.namespace.in_(deleted_namespaces))
        .values(parent_namespace=None),
    )

    for _namespace in namespaces:
        await session.delete(_namespace)

    await session.commit()

    materialization_failures = stop_materialization_workflows(
        query_service_client,
        teardowns,
        request_headers=request_headers,
    )

    return HardDeleteResponse(
        deleted_namespaces=deleted_namespaces,
        deleted_nodes=node_names,
        impacted=impacted,
        materialization_failures=materialization_failures,
    )


def _get_dir_and_filename(
    node_name: str,
    node_type: str,
    namespace_requested: str,
) -> tuple[str, str, str]:
    """
    Get the directory, filename, and build name for a node
    """
    dot_split = node_name.replace(f"{namespace_requested}.", "").split(".")
    filename = f"{dot_split[-1]}.{node_type}.yaml"
    directory = os.path.sep.join(dot_split[:-1])
    build_name = (
        f"{SEPARATOR.join(dot_split[:-1])}.{dot_split[-1]}"
        if directory
        else dot_split[-1]
    )
    return filename, directory, build_name


def _non_primary_key_attributes(column: Column):
    """
    Returns all non-PK column attributes for a column, sorted alphabetically.
    """
    return sorted(
        attr.attribute_type.name
        for attr in column.attributes
        if attr.attribute_type.name not in ("primary_key",)
    )


def _attributes_config(column: Column):
    """
    Returns a project config definition for a partition on a column
    """
    non_pk_attributes = _non_primary_key_attributes(column)
    if non_pk_attributes:
        return {"attributes": non_pk_attributes}
    return {}


def _partition_config(column: Column):
    """
    Returns a project config definition for a partition on a column
    """
    if column.partition:
        return {
            "partition": {
                "format": column.partition.format,
                "granularity": column.partition.granularity,
                "type_": column.partition.type_,
            },
        }
    return {}


def _source_project_config(node: Node, namespace_requested: str) -> dict:
    """
    Returns a project config definition for a source node
    """
    filename, directory, build_name = _get_dir_and_filename(
        node_name=node.name,
        node_type=node.type,
        namespace_requested=namespace_requested,
    )
    return {
        "filename": filename,
        "directory": directory,
        "build_name": build_name,
        "display_name": node.current.display_name,
        "description": node.current.description,
        "table": f"{node.current.catalog}.{node.current.schema_}.{node.current.table}",
        "columns": [
            {
                "name": column.name,
                "type": str(column.type),
                **_attributes_config(column),
                **_partition_config(column),
            }
            for column in node.current.columns
        ],
        "primary_key": [pk.name for pk in node.current.primary_key()],
        "dimension_links": _dimension_links_config(node),
        "tags": [tag.name for tag in node.tags],
    }


def _transform_project_config(node: Node, namespace_requested: str) -> dict:
    """
    Returns a project config definition for a transform node
    """
    filename, directory, build_name = _get_dir_and_filename(
        node_name=node.name,
        node_type=node.type,
        namespace_requested=namespace_requested,
    )
    return {
        "filename": filename,
        "directory": directory,
        "build_name": build_name,
        "display_name": node.current.display_name,
        "description": node.current.description,
        "query": node.current.query,
        "columns": [
            {
                "name": column.name,
                **_attributes_config(column),
                **_partition_config(column),
            }
            for column in node.current.columns
            if _non_primary_key_attributes(column) or column.partition
        ],
        "primary_key": [pk.name for pk in node.current.primary_key()],
        "dimension_links": _dimension_links_config(node),
        "tags": [tag.name for tag in node.tags],
    }


def _dimension_project_config(node: Node, namespace_requested: str) -> dict:
    """
    Returns a project config definition for a dimension node
    """
    filename, directory, build_name = _get_dir_and_filename(
        node_name=node.name,
        node_type=node.type,
        namespace_requested=namespace_requested,
    )
    return {
        "filename": filename,
        "directory": directory,
        "build_name": build_name,
        "display_name": node.current.display_name,
        "description": node.current.description,
        "query": node.current.query,
        "columns": [
            {
                "name": column.name,
                **_attributes_config(column),
                **_partition_config(column),
            }
            for column in node.current.columns
            if _non_primary_key_attributes(column) or column.partition
        ],
        "primary_key": [pk.name for pk in node.current.primary_key()],
        "dimension_links": _dimension_links_config(node),
        "tags": [tag.name for tag in node.tags],
    }


def _metric_project_config(node: Node, namespace_requested: str) -> dict:
    """
    Returns a project config definition for a metric node
    """
    filename, directory, build_name = _get_dir_and_filename(
        node_name=node.name,
        node_type=node.type,
        namespace_requested=namespace_requested,
    )
    return {
        "filename": filename,
        "directory": directory,
        "build_name": build_name,
        "display_name": node.current.display_name,
        "description": node.current.description,
        "query": node.current.query,
        "tags": [tag.name for tag in node.tags],
        "required_dimensions": node.current.required_dimensions_refs,
        "reaggregate": node.current.reaggregate,
        "fixed_grain": node.current.fixed_grain,
        "required_filters": node.current.required_filters,
        "recommended_filters": node.current.recommended_filters,
        "direction": (
            node.current.metric_metadata.direction.name.lower()
            if node.current.metric_metadata and node.current.metric_metadata.direction
            else None
        ),
        "unit": (
            node.current.metric_metadata.unit.name.lower()
            if node.current.metric_metadata
            and node.current.metric_metadata.unit
            and node.current.metric_metadata.unit.name.lower() != "unknown"
            else None
        ),
        "significant_digits": (
            node.current.metric_metadata.significant_digits
            if node.current.metric_metadata
            and node.current.metric_metadata.significant_digits
            else None
        ),
        "min_decimal_exponent": (
            node.current.metric_metadata.min_decimal_exponent
            if node.current.metric_metadata
            and node.current.metric_metadata.min_decimal_exponent
            else None
        ),
        "max_decimal_exponent": (
            node.current.metric_metadata.max_decimal_exponent
            if node.current.metric_metadata
            and node.current.metric_metadata.max_decimal_exponent
            else None
        ),
    }


async def _cube_project_config(
    session: AsyncSession,
    node: Node,
    namespace_requested: str,
) -> dict:
    """
    Returns a project config definition for a cube node
    """
    filename, directory, build_name = _get_dir_and_filename(
        node_name=node.name,
        node_type=NodeType.CUBE,
        namespace_requested=namespace_requested,
    )
    cube_revision = await get_single_cube_revision_metadata(session, node.name)
    return {
        "filename": filename,
        "directory": directory,
        "build_name": build_name,
        "display_name": cube_revision.display_name,
        "description": cube_revision.description,
        # cube_node_metrics/cube_node_dimensions read the cube's node_columns and
        # are already role-aware, so no manual role reconstruction is needed.
        "metrics": cube_revision.cube_node_metrics,
        "dimensions": cube_revision.cube_node_dimensions,
        "columns": [
            {
                "name": column.cube_element_name,
                **_partition_config(column),
            }
            for column in cube_revision.columns
            if column.partition
        ],
        "tags": [tag.name for tag in node.tags],
    }


def _dimension_links_config(node: Node):
    join_links = [
        {
            "type": "join",
            "dimension_node": link.dimension.name,
            "join_type": link.join_type,
            "join_on": link.join_sql,
            **({"role": link.role} if link.role else {}),
        }
        for link in node.current.dimension_links
    ]
    reference_links = [
        {
            "type": "reference",
            "node_column": column.name,
            "dimension": column.dimension.name
            + SEPARATOR
            + (column.dimension_column or ""),
        }
        for column in node.current.columns
        if column.dimension
    ]
    return join_links + reference_links


async def get_project_config(
    session: AsyncSession,
    nodes: list[Node],
    namespace_requested: str,
) -> list[dict]:
    """
    Returns a project config definition
    """
    sorted_nodes = topological_sort(nodes)
    project_config_mapping = {
        NodeType.SOURCE: _source_project_config,
        NodeType.TRANSFORM: _transform_project_config,
        NodeType.DIMENSION: _dimension_project_config,
        NodeType.METRIC: _metric_project_config,
    }
    project_components = [
        project_config_mapping[node.type](
            node=node,
            namespace_requested=namespace_requested,
        )
        if node.type in project_config_mapping
        else await _cube_project_config(
            session=session,
            node=node,
            namespace_requested=namespace_requested,
        )
        for node in sorted_nodes
    ]
    return project_components


async def get_sources_for_namespace(
    session: AsyncSession,
    namespace: str,
) -> NamespaceSourcesResponse:
    """
    Helper to get deployment sources for a single namespace.
    Delegates to the bulk function for consistency.
    """
    results = await get_sources_for_namespaces_bulk(session, [namespace])
    return results.get(
        namespace,
        NamespaceSourcesResponse(
            namespace=namespace,
            primary_source=None,
            total_deployments=0,
        ),
    )


async def get_sources_for_namespaces_bulk(
    session: AsyncSession,
    namespaces: list[str],
) -> dict[str, NamespaceSourcesResponse]:
    """
    Get deployment sources for multiple namespaces in a single optimized query.

    Uses window functions to efficiently fetch the most recent 20 deployments
    per namespace in a single query, avoiding N database round trips.
    """
    if not namespaces:
        return {}

    # Get total counts per namespace in one query
    count_stmt = (
        select(
            Deployment.namespace,
            func.count().label("total"),
        )
        .where(Deployment.namespace.in_(namespaces))
        .group_by(Deployment.namespace)
    )
    count_result = await session.execute(count_stmt)
    counts_by_namespace = {row.namespace: row.total for row in count_result}

    # Get the most recent 20 deployments per namespace using window function
    # Create a subquery that ranks deployments within each namespace
    row_num = (
        func.row_number()
        .over(
            partition_by=Deployment.namespace,
            order_by=Deployment.created_at.desc(),
        )
        .label("rn")
    )

    # Include all deployments since failed deploys still indicate the source
    ranked_subquery = (
        select(
            Deployment.namespace,
            Deployment.spec,
            Deployment.created_at,
            row_num,
        ).where(Deployment.namespace.in_(namespaces))
    ).subquery()

    # Filter to only the top 20 per namespace
    recent_stmt = select(
        ranked_subquery.c.namespace,
        ranked_subquery.c.spec,
        ranked_subquery.c.created_at,
    ).where(ranked_subquery.c.rn <= 20)

    recent_result = await session.execute(recent_stmt)
    recent_rows = recent_result.all()

    # Process deployments and determine primary source for each namespace
    # Group deployments by namespace
    deployments_by_namespace: dict[str, list[dict]] = defaultdict(list)
    for row in recent_rows:
        deployments_by_namespace[row.namespace].append(
            {"spec": row.spec, "created_at": row.created_at},
        )

    # Build response for each namespace
    results: dict[str, NamespaceSourcesResponse] = {}
    for namespace in namespaces:
        total_deployments = counts_by_namespace.get(namespace, 0)

        if total_deployments == 0:
            results[namespace] = NamespaceSourcesResponse(
                namespace=namespace,
                primary_source=None,
                total_deployments=0,
            )
            continue

        recent_deployments = deployments_by_namespace.get(namespace, [])

        # Count source types among recent deployments to determine primary
        git_count = 0
        local_count = 0
        latest_git_source: GitDeploymentSource | None = None
        latest_local_source: LocalDeploymentSource | None = None

        for deployment in recent_deployments:
            source_data = (
                deployment["spec"].get("source") if deployment["spec"] else None
            )

            if source_data and source_data.get("type") == DeploymentSourceType.GIT:
                git_count += 1
                if latest_git_source is None:
                    latest_git_source = GitDeploymentSource(**source_data)
            elif source_data and source_data.get("type") == DeploymentSourceType.LOCAL:
                local_count += 1
                if latest_local_source is None:  # pragma: no branch
                    latest_local_source = LocalDeploymentSource(**source_data)
            else:
                # Legacy deployment without source info - treat as local
                local_count += 1
                if latest_local_source is None:  # pragma: no branch
                    latest_local_source = LocalDeploymentSource()

        # Primary source is the type with more deployments among recent 20
        # If tie, prefer git (managed) over local
        if git_count >= local_count and latest_git_source:
            primary_source: GitDeploymentSource | LocalDeploymentSource | None = (
                latest_git_source
            )
        elif latest_local_source:
            primary_source = latest_local_source
        else:
            primary_source = None  # pragma: no cover

        results[namespace] = NamespaceSourcesResponse(
            namespace=namespace,
            primary_source=primary_source,
            total_deployments=total_deployments,
        )

    return results


def inject_prefixes(unparameterized_string: str, prefix: str) -> str:
    """
    Replaces a namespace in a string with ${prefix}
    default.namespace.blah -> ${prefix}.blah
    default.namespace.blah.foo -> ${prefix}.blah.foo
    """
    return unparameterized_string.replace(f"{prefix}" + SEPARATOR, "${prefix}")


# A single-quoted SQL string, where '' is an escaped quote.
_SQL_STRING = re.compile(r"('(?:[^']|'')*')")


def inject_prefixes_outside_strings(text: str, prefix: str) -> str:
    """
    inject_prefixes, leaving single-quoted SQL strings unchanged.
    """
    parts = _SQL_STRING.split(text)
    # re.split puts the quoted strings at odd indexes.
    return "".join(
        part if index % 2 else inject_prefixes(part, prefix)
        for index, part in enumerate(parts)
    )


def _get_node_suffix(full_name: str, namespace_prefix: str) -> str | None:
    """
    Extract the suffix of a node name after the namespace prefix.

    E.g., _get_node_suffix("demo.main.reports.revenue", "demo.main") -> "reports.revenue"
    """
    prefix_with_dot = namespace_prefix + SEPARATOR
    if full_name.startswith(prefix_with_dot):
        return full_name[len(prefix_with_dot) :]
    return None


def _inject_prefix_for_cube_ref(
    ref_name: str,
    namespace: str,
    parent_namespace: str | None,
    namespace_suffixes: set[str],
) -> str:
    """
    Inject ${prefix} for cube metric/dimension references.

    For cube references, we need to check if there's a matching node in the
    current namespace. A cube might reference nodes from a parent namespace
    (e.g., main), but if we've copied those nodes to the branch, we should
    use ${prefix} instead.

    Args:
        ref_name: Full reference name (e.g., "demo.main.reports.revenue")
        namespace: Current namespace being exported (e.g., "demo.feature_x")
        parent_namespace: Parent namespace if this is a branch (e.g., "demo.main")
        namespace_suffixes: Set of suffixes for nodes in the namespace
                           (e.g., {"my_metric", "reports.revenue"})

    Returns:
        Either "${prefix}<suffix>" if node exists in namespace,
        or the original ref_name if it's external
    """
    # First try direct prefix injection (node is in current namespace)
    injected = inject_prefixes(ref_name, namespace)
    if injected != ref_name:
        return injected

    # For branch namespaces, check if the reference is from parent namespace
    # and has been copied to this branch
    if parent_namespace:
        suffix = _get_node_suffix(ref_name, parent_namespace)
        if suffix and suffix in namespace_suffixes:
            return f"${{prefix}}{suffix}"

    # External reference - keep as-is
    return ref_name


async def get_node_specs_for_export(
    session: AsyncSession,
    namespace: str,
) -> list[NodeSpec]:
    """
    Get node specs for a namespace with ${prefix} injection applied.

    This is shared between:
    - /namespaces/{namespace}/export/spec (JSON API)
    - /namespaces/{namespace}/export/yaml (ZIP download)
    """
    # Get the namespace object to find parent_namespace (for branch namespaces)
    namespace_obj = await NodeNamespace.get(
        session,
        namespace,
        raise_if_not_exists=False,
    )
    parent_namespace = namespace_obj.parent_namespace if namespace_obj else None

    nodes = await NodeNamespace.list_all_nodes(
        session,
        namespace,
        options=Node.export_load_options(),
    )
    node_specs = [await node.to_spec(session) for node in nodes]

    # Pre-populate fields the copy fast-path needs but can't recompute:
    # - ``_upstream_names`` from DB parents (avoids re-parsing SQL)
    # - ``_source_status`` so a branch copy preserves VALID/INVALID instead
    #   of unconditionally being marked VALID.
    for node, spec in zip(nodes, node_specs):
        if node.current and node.current.parents:
            spec._upstream_names = [
                inject_prefixes(p.name, namespace) for p in node.current.parents
            ]
        else:
            spec._upstream_names = []
        # node.current is always populated here — node.to_spec(session) above
        # would have failed otherwise — but the access is paired with the
        # spec write to keep the precondition local.
        spec._source_status = node.current.status

    # Build set of node suffixes in this namespace (for cube reference matching)
    # e.g., for "demo.feature_x.reports.revenue" with namespace "demo.feature_x",
    # the suffix is "reports.revenue"
    namespace_suffixes: set[str] = set()
    for node in nodes:
        suffix = _get_node_suffix(node.name, namespace)
        if suffix:  # pragma: no branch
            namespace_suffixes.add(suffix)

    logger.info(
        "Export namespace '%s': parent_namespace=%s",
        namespace,
        parent_namespace,
    )

    for node_spec in node_specs:
        node_spec.name = inject_prefixes(node_spec.rendered_name, namespace)
        if node_spec.node_type in (
            NodeType.TRANSFORM,
            NodeType.DIMENSION,
            NodeType.METRIC,
        ):
            node_spec.query = inject_prefixes(node_spec.query, namespace)
        if node_spec.node_type == NodeType.METRIC:
            metric_spec = cast(MetricSpec, node_spec)
            if metric_spec.required_dimensions:
                # Required dims that are full `node.column` paths get the same
                # in-deploy-vs-external treatment as cube refs: parameterized to
                # ${prefix} when the node is part of this deployment, left as the
                # raw full path when it's external. Bare column names (direct parent
                # columns) contain no namespace prefix, so they pass through
                # unchanged.
                metric_spec.required_dimensions = [
                    _inject_prefix_for_cube_ref(
                        required_dim,
                        namespace,
                        parent_namespace,
                        namespace_suffixes,
                    )
                    for required_dim in metric_spec.required_dimensions
                ]
            if metric_spec.fixed_grain:
                # Parameterized so a copied namespace partitions on its own
                # dimension rather than the parent's.
                metric_spec.fixed_grain = [
                    _inject_prefix_for_cube_ref(
                        dim,
                        namespace,
                        parent_namespace,
                        namespace_suffixes,
                    )
                    for dim in metric_spec.fixed_grain
                ]
            for requirements in (
                metric_spec.required_filters,
                metric_spec.recommended_filters,
            ):
                for index, entry in enumerate(requirements or []):
                    requirements[index] = FilterRequirement(  # type: ignore[index]
                        dimension=tuple(
                            _inject_prefix_for_cube_ref(
                                dim,
                                namespace,
                                parent_namespace,
                                namespace_suffixes,
                            )
                            for dim in entry.dimension
                        ),
                        default=inject_prefixes_outside_strings(
                            entry.default,
                            namespace,
                        )
                        if entry.default
                        else None,
                    )
            if metric_spec.reaggregate:
                for rule in metric_spec.reaggregate.rules:
                    rule.dimension = _inject_prefix_for_cube_ref(
                        rule.dimension,
                        namespace,
                        parent_namespace,
                        namespace_suffixes,
                    )
        if node_spec.node_type in (
            NodeType.SOURCE,
            NodeType.TRANSFORM,
            NodeType.DIMENSION,
        ):
            for link in node_spec.dimension_links:
                if link.type == LinkType.JOIN:
                    link.dimension_node = inject_prefixes(
                        link.dimension_node,
                        namespace,
                    )
                    link.join_on = inject_prefixes(link.join_on, namespace)
                else:  # pragma: no cover
                    link.dimension = inject_prefixes(link.dimension, namespace)
        if node_spec.node_type == NodeType.CUBE:
            cube_spec = cast(CubeSpec, node_spec)
            cube_spec.metrics = [
                _inject_prefix_for_cube_ref(
                    metric,
                    namespace,
                    parent_namespace,
                    namespace_suffixes,
                )
                for metric in node_spec.metrics
            ]
            cube_spec.dimensions = [
                _inject_prefix_for_cube_ref(
                    dim,
                    namespace,
                    parent_namespace,
                    namespace_suffixes,
                )
                for dim in node_spec.dimensions
            ]
            if cube_spec.filters:
                cube_spec.filters = [
                    inject_prefixes(f, namespace) for f in cube_spec.filters
                ]
            # Apply the same parameterization logic to cube column names
            # Columns may reference metrics/dimensions from within or outside the deployment
            if cube_spec.columns:  # pragma: no branch
                for col_spec in cube_spec.columns:
                    col_spec.name = _inject_prefix_for_cube_ref(
                        col_spec.name,
                        namespace,
                        parent_namespace,
                        namespace_suffixes,
                    )

    return node_specs


def _get_yaml_handler():
    """
    Get a configured ruamel.yaml YAML handler for node export.
    Preserves comments and automatically uses literal block style for multiline strings.
    """
    # Use round-trip mode to preserve formatting and comments
    yaml_handler = YAML()
    yaml_handler.default_flow_style = False
    yaml_handler.width = 120
    # Don't set offset - it breaks list item indentation in ruamel.yaml
    yaml_handler.indent(mapping=2, sequence=4, offset=2)
    return yaml_handler


SQL_LIKE_KEYS = ("query", "join_on")


def _strings_equivalent(key: str, old: str, new: str) -> bool:
    """
    Compare two string values for the purpose of "do we need to overwrite?".

    For SQL-bearing keys (`query`, `join_on`), whitespace runs are normalized so
    that hand-wrapped SQL is treated as equivalent to the single-line form the
    server produces. For all other keys, only trailing whitespace is ignored.
    """
    if key in SQL_LIKE_KEYS:
        return " ".join(old.split()) == " ".join(new.split())
    return old.rstrip() == new.rstrip()


def _merge_list_with_key(
    existing_list,
    new_list,
    match_key="name",
    preserve_existing_order=False,
):
    """
    Merge a list of dicts by matching on a key (e.g., 'name').

    Preserves comments from existing items when they match new items.
    Handles additions, deletions, and reordering.

    Args:
        existing_list: Existing list (potentially CommentedSeq with comments)
        new_list: New list of dicts to merge
        match_key: Key to use for matching items (default: 'name')

    Returns:
        Merged list with comments preserved where items match
    """
    # Build lookup of existing items by match_key, including their index for comment preservation
    existing_by_key = {}
    for idx, item in enumerate(existing_list):
        if isinstance(item, dict) and match_key in item:  # pragma: no branch
            existing_by_key[item[match_key]] = (idx, item)

    # Build a lookup of new items by key so we can merge them into existing ones
    new_by_key = {}
    for item in new_list:
        if isinstance(item, dict) and match_key in item:
            new_by_key[item[match_key]] = item

    # When preserve_existing_order is True, iterate in existing_list order and append
    # only new items at the end (used for dimension_links so the YAML author's ordering
    # is not clobbered by a server-side reorder).
    if preserve_existing_order:
        result = CommentedSeq()
        seen_keys = set()
        for existing_item in existing_list:
            if not isinstance(existing_item, dict) or match_key not in existing_item:
                continue
            key_value = existing_item[match_key]
            if key_value not in new_by_key:
                continue  # removed from DB — drop it
            new_item = new_by_key[key_value]
            seen_keys.add(key_value)
            if isinstance(existing_item, CommentedMap):
                for k, v in new_item.items():
                    # Skip overwrite when the existing string value is equivalent
                    # to the new one — preserves comment/scalar style for SQL-like
                    # values (e.g. hand-wrapped `join_on`).
                    if (
                        k in existing_item
                        and isinstance(v, str)
                        and isinstance(existing_item[k], str)
                        and _strings_equivalent(k, existing_item[k], v)
                    ):
                        continue
                    existing_item[k] = v
                for k in list(existing_item.keys()):
                    if k not in new_item:
                        del existing_item[k]
                result.append(existing_item)
            else:
                result.append(new_item)
        # Append brand-new items (not in existing) at the end
        for item in new_list:
            if isinstance(item, dict) and item.get(match_key) not in seen_keys:
                result.append(item)
        return result

    # Build result list in the order of new_list
    result = CommentedSeq()

    # Check if existing list has comment info
    has_ca = isinstance(existing_list, CommentedSeq) and hasattr(existing_list, "ca")
    has_comment_list = (
        has_ca and hasattr(existing_list.ca, "comment") and existing_list.ca.comment
    )
    has_items_dict = (
        has_ca and hasattr(existing_list.ca, "items") and existing_list.ca.items
    )

    # Initialize comment attribute on result if we're going to preserve comments
    if has_comment_list or has_items_dict:
        if not hasattr(result, "ca"):
            result.ca = Comment()  # pragma: no cover
        # Initialize ca.comment as a list with None for the list-level comment
        if (
            not hasattr(result.ca, "comment") or result.ca.comment is None
        ):  # pragma: no branch
            result.ca.comment = [None]  # Index 0 is for comment before the list itself
        # Initialize ca.items if we have items with comments
        if has_items_dict and (  # pragma: no branch
            not hasattr(result.ca, "items") or result.ca.items is None
        ):
            result.ca.items = {}  # pragma: no cover

    for new_item in new_list:
        if not isinstance(new_item, dict) or match_key not in new_item:
            # Can't match this item, just use new value
            result.append(new_item)  # pragma: no cover
            continue  # pragma: no cover

        key_value = new_item[match_key]
        if key_value in existing_by_key:
            old_idx, existing_item = existing_by_key[key_value]
            new_idx = len(result)

            # Copy comment that appears BEFORE this list item in the existing list
            # Comments can be in two places:
            # 1. ca.comment[idx+1] - comment before item at idx (for multi-line block style)
            # 2. ca.items[idx] - comment associated with item at idx (for single-line flow style)

            # Check ca.comment first
            if has_comment_list:
                comment_idx = (
                    old_idx + 1
                )  # Comment for item at old_idx is at comment[old_idx+1]
                if (
                    len(existing_list.ca.comment) > comment_idx
                    and existing_list.ca.comment[comment_idx]
                ):
                    new_comment_idx = new_idx + 1
                    # Ensure result.ca.comment is long enough
                    while len(result.ca.comment) <= new_comment_idx:
                        result.ca.comment.append(None)
                    # Copy the comment
                    result.ca.comment[new_comment_idx] = existing_list.ca.comment[
                        comment_idx
                    ]

            # Also check ca.items for comments (used in flow style)
            if has_items_dict and old_idx in existing_list.ca.items:
                # ca.items[idx] is a list: [pre_comment, eol_comment, post_comment, pre_done_comment]
                # We're interested in index 1 (the comment before/with the item)
                item_comments = existing_list.ca.items[old_idx]
                if (
                    item_comments and len(item_comments) > 1 and item_comments[1]
                ):  # pragma: no branch
                    # If we didn't already get a comment from ca.comment, use this one
                    new_comment_idx = new_idx + 1
                    while len(result.ca.comment) <= new_comment_idx:
                        result.ca.comment.append(None)
                    if not result.ca.comment[new_comment_idx]:  # pragma: no branch
                        result.ca.comment[new_comment_idx] = item_comments[1]

            # Item exists - merge to preserve comments
            if isinstance(existing_item, CommentedMap):
                # Use existing_item directly to preserve all ca attributes (including ca.items)
                # Update with new values
                for k, v in new_item.items():
                    # Special handling for attributes: preserve order if the set is unchanged
                    if k == "attributes" and "attributes" in existing_item:
                        existing_attrs = (
                            set(existing_item["attributes"])
                            if isinstance(existing_item["attributes"], list)
                            else set()
                        )
                        new_attrs = set(v) if isinstance(v, list) else set()
                        if existing_attrs == new_attrs:  # pragma: no branch
                            # Same attributes, keep existing order
                            continue
                    existing_item[k] = v
                # Remove keys that no longer exist
                for k in list(existing_item.keys()):
                    if k not in new_item:
                        del existing_item[k]
                result.append(existing_item)
            else:  # pragma: no cover
                # Existing item has no comments, just use new
                result.append(new_item)  # pragma: no cover
        else:  # pragma: no cover
            # New item - add it
            result.append(new_item)  # pragma: no cover

    return result


def _has_column_customizations(col: dict) -> bool:
    """Return True if a column dict has content worth storing in YAML.

    A column with only an auto-generated display_name (labelize of the name)
    and nothing else carries no information — DJ derives it anyway.
    """
    from datajunction_server.models.base import labelize

    col_name = col.get("name", "")
    display_name = col.get("display_name")
    default_display = labelize(col_name.split(".")[-1]) if col_name else None
    has_custom_display = bool(
        display_name and display_name != col_name and display_name != default_display,
    )
    has_attributes = bool(col.get("attributes"))
    has_description = bool(col.get("description"))
    has_partition = bool(col.get("partition")) or "partition" in col.get(
        "attributes",
        [],
    )
    has_unit = bool(col.get("unit"))
    return (
        has_custom_display
        or has_attributes
        or has_description
        or has_partition
        or has_unit
    )


def _merge_columns_preserving_comments(existing_list, new_list, is_cube=False):
    """Merge column lists while preserving inline comments and authoring intent.

    Rules:
    - Existing YAML columns are always kept (and updated from DB).
    - Columns removed from the DB are dropped.
    - New DB columns are only added if they have real customizations
      (not just an auto-generated display_name).
    """
    new_by_name = {
        c["name"]: c for c in new_list if isinstance(c, dict) and "name" in c
    }
    existing_names = {
        c["name"] for c in existing_list if isinstance(c, dict) and "name" in c
    }

    from datajunction_server.models.base import labelize

    result = CommentedSeq()
    # Track old index → new index for comment remapping
    has_seq_ca = isinstance(existing_list, CommentedSeq) and hasattr(
        existing_list,
        "ca",
    )
    has_seq_items = has_seq_ca and getattr(existing_list.ca, "items", None)
    old_idx_to_new_idx: dict = {}

    for old_idx, existing_col in enumerate(existing_list):
        if not isinstance(existing_col, dict) or "name" not in existing_col:
            continue
        col_name = existing_col["name"]
        if col_name not in new_by_name:
            continue  # genuinely removed from DB
        new_col = new_by_name[col_name]
        new_idx = len(result)
        old_idx_to_new_idx[old_idx] = new_idx
        if isinstance(existing_col, CommentedMap):
            default_display = labelize(col_name.split(".")[-1]) if col_name else None
            for k, v in new_col.items():
                if k == "display_name":
                    # Skip auto-generated display names — don't add noise to
                    # existing columns that didn't have a display_name before.
                    is_auto = v == col_name or v == default_display
                    if is_auto and k not in existing_col:
                        continue
                if k == "attributes":
                    if is_cube:
                        if k in existing_col:
                            # Column already has attributes in the existing file —
                            # preserve them; use set-unchanged logic so we don't
                            # reorder or remove what the author intentionally set.
                            existing_attrs = (
                                set(existing_col[k])
                                if isinstance(existing_col[k], list)
                                else set()
                            )
                            new_attrs = set(v) if isinstance(v, list) else set()
                            if existing_attrs == new_attrs:
                                continue
                        else:
                            # Column has no attributes yet — only add "partition";
                            # temporal and primary_key are already expressed by
                            # time_dimension and the top-level primary_key field.
                            partition_attrs = [a for a in (v or []) if a == "partition"]
                            if not partition_attrs:
                                continue
                            v = partition_attrs
                    elif k in existing_col:
                        # Preserve existing attribute order when the set is unchanged
                        existing_attrs = (
                            set(existing_col[k])
                            if isinstance(existing_col[k], list)
                            else set()
                        )
                        new_attrs = set(v) if isinstance(v, list) else set()
                        if existing_attrs == new_attrs:
                            continue
                existing_col[k] = v
            for k in list(existing_col.keys()):
                if k not in new_col:
                    del existing_col[k]
            result.append(existing_col)
        else:
            result.append(new_col)

    # Copy per-item comments (e.g. "# Primary key" before a list entry) from
    # the existing sequence to the result, remapping indices as items are dropped.
    if has_seq_items:
        for old_idx, new_idx in old_idx_to_new_idx.items():
            if old_idx in existing_list.ca.items:
                result.ca.items[new_idx] = existing_list.ca.items[old_idx]

    # Append new columns only when they carry real customizations
    for new_col in new_list:
        if not isinstance(new_col, dict) or "name" not in new_col:
            continue
        if new_col["name"] in existing_names:
            continue
        if _has_column_customizations(new_col):
            result.append(new_col)

    return result


def _merge_yaml_preserving_comments(existing, new_data, yaml_handler):
    """
    Merge new data into existing YAML structure while preserving comments.

    Strategy:
    - For simple values: update in place
    - For lists of dicts with 'name' key (columns): match by name and merge items (preserves comments)
    - For lists of dicts with 'dimension_node' key (dimension_links): match and merge
    - For other lists: replace entirely
    - For dicts: recursively merge keys
    - Preserve comments attached to keys that still exist
    - Remove keys that no longer exist in new_data

    Args:
        existing: Existing YAML data loaded with ruamel.yaml (has comment info)
        new_data: New data dict to merge in
        yaml_handler: YAML handler instance

    Returns:
        Merged data structure with comments preserved
    """
    # If existing isn't a CommentedMap (loaded from YAML), just return new_data
    if not isinstance(existing, (dict, CommentedMap)):
        return new_data

    # Start with existing to preserve comments
    result = existing if isinstance(existing, CommentedMap) else CommentedMap(existing)

    # Remove keys that no longer exist in new_data
    keys_to_remove = [k for k in result.keys() if k not in new_data]
    for key in keys_to_remove:
        del result[key]

    # Update/add keys from new_data
    for key, new_value in new_data.items():
        if key in result:
            old_value = result[key]
            # For dicts, recursively merge
            if isinstance(new_value, dict) and isinstance(
                old_value,
                (dict, CommentedMap),
            ):
                result[key] = _merge_yaml_preserving_comments(  # pragma: no cover
                    old_value,
                    new_value,
                    yaml_handler,
                )
            # For lists of dicts with identifiable keys, do smart merge
            elif isinstance(new_value, list) and isinstance(old_value, list):
                # Check if this is a list we can intelligently merge
                if (
                    key in ("columns", "dimension_links")
                    and new_value
                    and isinstance(new_value[0], dict)
                ):
                    # Determine match key based on list type
                    if key == "columns" and "name" in new_value[0]:
                        result[key] = _merge_columns_preserving_comments(
                            old_value,
                            new_value,
                            is_cube=new_data.get("node_type") == "cube",
                        )
                    elif (
                        key == "dimension_links" and "dimension_node" in new_value[0]
                    ):  # pragma: no cover
                        result[key] = _merge_list_with_key(  # pragma: no cover
                            old_value,
                            new_value,
                            match_key="dimension_node",
                            preserve_existing_order=True,
                        )
                    else:  # pragma: no cover
                        # Fallback: replace entirely
                        result[key] = new_value  # pragma: no cover
                elif key in ("metrics", "dimensions", "owners", "tags"):
                    # Preserve existing YAML order and inline comments.
                    # Build a CommentedSeq so ruamel.yaml keeps "# Section" comments
                    # that appear before individual items in the existing file.
                    new_value_set = set(new_value)
                    seq = CommentedSeq()

                    has_ca = isinstance(old_value, CommentedSeq) and hasattr(
                        old_value,
                        "ca",
                    )
                    has_items = has_ca and getattr(old_value.ca, "items", None)

                    old_idx_to_new_idx = {}
                    for old_idx, item in enumerate(old_value):
                        if item not in new_value_set:
                            continue
                        old_idx_to_new_idx[old_idx] = len(seq)
                        seq.append(item)

                    # Copy per-item comment entries (pre-item comments like "# Section")
                    if has_items:
                        for old_idx, new_idx in old_idx_to_new_idx.items():
                            if old_idx in old_value.ca.items:
                                seq.ca.items[new_idx] = old_value.ca.items[old_idx]

                    # Append brand-new items from the server at the end
                    seen = set(seq)
                    for item in new_value:
                        if item not in seen:
                            seq.append(item)

                    result[key] = seq
                else:  # pragma: no cover
                    # Other lists: replace entirely
                    result[key] = new_value  # pragma: no cover
            else:
                # Simple value or type mismatch: replace.
                # For strings, keep old_value when content is unchanged so that
                # ruamel.yaml scalar types (FoldedScalarString, LiteralScalarString)
                # are preserved — this avoids re-wrapping folded descriptions at
                # the current width setting when nothing actually changed.
                # For SQL-bearing keys (`query`, `join_on`), normalize whitespace
                # runs so that hand-wrapped SQL is treated as equivalent to the
                # single-line form the server produces.
                if (
                    isinstance(new_value, str)
                    and isinstance(old_value, str)
                    and _strings_equivalent(key, old_value, new_value)
                ):
                    continue  # keep old_value with its original scalar type
                result[key] = new_value
        else:
            # New key - just add it.
            # For columns, filter out trivial entries (auto-display, no customizations)
            # so fresh-export nodes don't accumulate noise columns.
            if (
                key == "columns"
                and isinstance(new_value, list)
                and new_value
                and isinstance(new_value[0], dict)
            ):
                is_cube = new_data.get("node_type") == "cube"
                filtered = [
                    c
                    for c in new_value
                    if isinstance(c, dict)
                    and (
                        _has_column_customizations(c)
                        if not is_cube
                        else bool(c.get("partition"))
                        or "partition" in c.get("attributes", [])
                    )
                ]
                if filtered:
                    result[key] = filtered
            else:
                result[key] = new_value

    return result


def _node_spec_to_yaml_dict(node_spec, include_all_columns=False) -> dict:
    """
    Convert a NodeSpec to a dict suitable for YAML serialization.
    Excludes None values and empty lists for cleaner output.

    Args:
        node_spec: The node specification to convert
        include_all_columns: If True, include all columns (for comment preservation when merging).
                           If False (default), only include columns with meaningful customizations.

    For columns:
    - Cubes: only export columns that have partitions set (all other columns are inferred)
    - Other nodes:
      - If include_all_columns=True: include all columns (but exclude types)
      - If include_all_columns=False: only includes columns with meaningful customizations
        (display_name different from default, attributes, description, or partition).
    - Column types and order are always excluded - let DJ infer them from the query/source.
    """
    # Use model_dump with mode="json" to convert Enums to strings
    # Note: Don't use exclude_unset=True as it would exclude discriminator fields
    # like 'type' on dimension_links which have default values
    data = node_spec.model_dump(
        mode="json",  # Converts Enums to strings, datetimes to ISO format, etc.
        exclude_none=True,
        exclude={"namespace"},  # namespace is part of file path, not content
    )

    # Filter columns to only include meaningful customizations
    # Special case for cubes: ALWAYS only export columns with partitions
    # Metric specs exclude `columns` from model_dump (`columns: ... exclude=True`),
    # so metric YAML never carries per-column entries — the metric's unit is
    # emitted at the spec top level via the `unit:` field. No suppression
    # needed here for metrics.
    # For other nodes: respect include_all_columns flag to preserve comments
    if "columns" in data and data["columns"] is not None:
        is_cube = data.get("node_type") == "cube"

        # Cubes: always filter to only partitions (even when preserving comments)
        # Other nodes: only filter when include_all_columns=False
        should_filter = is_cube or not include_all_columns

        if should_filter:
            filtered_columns = []

            for col in data["columns"]:
                # For cubes: only include columns with partitions
                # For other nodes: include columns with any meaningful customization
                if is_cube:
                    should_include = bool(
                        col.get("partition"),
                    ) or "partition" in col.get("attributes", [])
                else:
                    should_include = _has_column_customizations(col)

                if should_include:
                    # Include column but exclude type and order (let DJ infer)
                    filtered_col = {
                        k: v
                        for k, v in col.items()
                        if k not in ("type", "order")
                        and v is not None  # Exclude type, order and None values
                        and v != []  # Exclude empty lists
                        and v != {}  # Exclude empty dicts
                    }
                    filtered_columns.append(filtered_col)

            if filtered_columns:
                data["columns"] = filtered_columns
            else:
                # Remove columns entirely if none have customizations
                del data["columns"]
        else:
            # include_all_columns=True for non-cube nodes (preserve all columns for comment merging)
            data["columns"] = [
                {
                    k: v
                    for k, v in col.items()
                    if k not in ("type", "order")
                    and v is not None
                    and v != []  # Exclude empty lists
                    and v != {}  # Exclude empty dicts
                }
                for col in data["columns"]
            ]
    elif "columns" in data and data["columns"] is None:  # pragma: no cover
        # If columns is explicitly None, remove it
        del data["columns"]

    if "columns" in data and isinstance(data["columns"], list):
        for col in data["columns"]:
            if "attributes" in col and isinstance(col["attributes"], list):
                col["attributes"] = sorted(col["attributes"])

    for list_key in ("owners", "tags"):
        if list_key in data and isinstance(  # pragma: no branch
            data[list_key],
            list,
        ):
            data[list_key] = sorted(data[list_key])

    # Remove empty lists/dicts for cleaner YAML. `fixed_grain` is exempt: `[]`
    # is the global grain and absent is the query grain, so dropping an empty
    # one rewrites the metric into a different number under the same name.
    data = {
        k: v
        for k, v in data.items()
        if v or v == 0 or v is False or (k == "fixed_grain" and v is not None)
    }

    # Clean up multiline strings by stripping trailing whitespace from each line
    # Use LiteralScalarString to force literal block style (|) for multiline queries
    from ruamel.yaml.scalarstring import LiteralScalarString

    if data.get("query"):
        cleaned_query = "\n".join(line.rstrip() for line in data["query"].split("\n"))
        # Strip leading/trailing newlines and dedent to remove common leading whitespace
        # (prevents ruamel.yaml from emitting |4- instead of |-)
        cleaned_query = textwrap.dedent(cleaned_query.strip("\n"))
        # Only use literal block style if it's actually multiline
        if "\n" in cleaned_query:
            data["query"] = LiteralScalarString(cleaned_query)
        else:
            data["query"] = cleaned_query

    # Use literal block style for multi-line descriptions so they round-trip
    # cleanly. Without this, ruamel.yaml/yamlfix folds them into double-quoted
    # strings with `\u2014` and other unicode escapes, which is hard to read
    # and causes noisy diffs.
    if "description" in data and isinstance(data["description"], str):
        desc = data["description"].rstrip()
        if "\n" in desc:
            data["description"] = LiteralScalarString(desc)
        else:
            data["description"] = desc

    # Also clean join_on in dimension_links
    if "dimension_links" in data:
        for link in data["dimension_links"]:
            if link.get("join_on"):
                cleaned_join = "\n".join(
                    line.rstrip() for line in link["join_on"].split("\n")
                )
                # Strip any trailing newlines to ensure proper YAML parsing
                cleaned_join = cleaned_join.rstrip("\n")
                # Use literal block style for multiline join conditions
                if "\n" in cleaned_join:  # pragma: no cover
                    link["join_on"] = LiteralScalarString(cleaned_join)
                else:
                    link["join_on"] = cleaned_join

    return data


def node_spec_to_yaml(node_spec, existing_yaml: str | None = None) -> str:
    """
    Convert a NodeSpec to formatted YAML string.

    If existing_yaml is provided, merges the new data with existing content
    to preserve comments and ordering.

    Args:
        node_spec: The node specification to convert
        existing_yaml: Optional existing YAML content with comments to preserve

    Returns:
        Formatted YAML string with comments preserved (if existing_yaml provided)
    """
    # Include all columns only when merging with existing YAML — we need the
    # full column list so _merge_columns_preserving_comments can update existing
    # entries. For fresh dumps (no existing_yaml) we filter trivial columns so
    # the output doesn't accumulate noise.
    yaml_dict = _node_spec_to_yaml_dict(
        node_spec,
        include_all_columns=bool(existing_yaml),
    )
    yaml_handler = _get_yaml_handler()

    # If existing YAML provided, load it and merge to preserve comments
    if existing_yaml:
        try:
            existing_data = yaml_handler.load(existing_yaml)
            if existing_data:  # pragma: no branch
                # Merge: update existing data with new values
                merged_data = _merge_yaml_preserving_comments(
                    existing_data,
                    yaml_dict,
                    yaml_handler,
                )
                yaml_dict = merged_data
        except Exception as e:  # pragma: no cover
            logger.warning("Failed to preserve comments from existing YAML: %s", e)
            # Fall through to export without comment preservation

    # Export to YAML
    stream = StringIO()
    yaml_handler.dump(yaml_dict, stream)
    raw = stream.getvalue()

    # Apply yamlfix for consistent formatting (matches repo pre-commit hooks)
    yamlfix_config = YamlfixConfig()
    yamlfix_config.explicit_start = False
    yamlfix_config.line_length = 120
    yamlfix_config.sequence_style = YamlNodeStyle.BLOCK_STYLE
    return fix_code(raw, yamlfix_config)


# Git configuration validation helpers


async def resolve_git_config(
    session: AsyncSession,
    namespace: str,
    max_depth: int = 50,
) -> tuple[str | None, str | None, str | None]:
    """
    Resolve complete git configuration by walking up the namespace string hierarchy.

    Returns (github_repo_path, git_path, git_branch) tuple, delegating to
    get_git_info_for_namespace so all callers share the same resolution logic.
    """
    git_info = await get_git_info_for_namespace(session, namespace)
    if not git_info:
        return None, None, None
    return git_info["repo"], git_info["path"], git_info["branch"]


def _rollup_branch_counts(
    branch_ns: str,
    counts_by_ns: dict[str, tuple[int, int, datetime]],
) -> tuple[int, int, datetime | None]:
    """
    Sum node counts for a branch namespace and all of its sub-namespaces.

    ``last_updated_at`` is None only when the branch contains no nodes; per-node
    timestamps are always populated (see ``node_counts_by_namespace``).

    Returns (num_nodes, invalid_node_count, last_updated_at).
    """
    prefix = branch_ns + SEPARATOR
    num_nodes = invalid_node_count = 0
    last_updated_at: datetime | None = None
    for node_ns, (num, invalid, updated_at) in counts_by_ns.items():
        if node_ns == branch_ns or node_ns.startswith(prefix):
            num_nodes += num
            invalid_node_count += invalid
            last_updated_at = (
                updated_at
                if last_updated_at is None
                else max(last_updated_at, updated_at)
            )
    return num_nodes, invalid_node_count, last_updated_at


async def get_branches(
    session: AsyncSession,
    namespace: str,
) -> list[BranchInfo]:
    """
    Canonical listing of the branch namespaces created from ``namespace``.

    Does not perform access control — callers exposing this over HTTP are
    responsible for authorization.

    Returns:
    - Direct children: where parent_namespace equals the given namespace (git root branches)
    - Siblings: where parent_namespace equals this namespace's parent (branch-from-branch)
    """
    source_ns = await get_node_namespace(session, namespace)

    # Root namespace → direct children; branch namespace → siblings (same parent, excl. self)
    parent = source_ns.parent_namespace if source_ns.parent_namespace else namespace
    branch_namespaces = await NodeNamespace.list_branch_namespaces(
        session,
        parent,
        exclude_namespace=namespace if source_ns.parent_namespace else None,
    )
    counts_by_ns = await NodeNamespace.node_counts_by_namespace(session, parent)

    github_repo_path, _, _ = await resolve_git_config(session, namespace)

    rows = [
        (ns, *_rollup_branch_counts(ns.namespace, counts_by_ns))
        for ns in branch_namespaces
    ]

    # Default branch comes first, then alphabetically by namespace
    default_branch = source_ns.default_branch or ""
    rows.sort(
        key=lambda row: (
            0 if (row[0].git_branch or "") == default_branch else 1,
            row[0].namespace,
        ),
    )

    return [
        BranchInfo(
            namespace=ns.namespace,
            git_branch=ns.git_branch or "",
            parent_namespace=ns.parent_namespace or "",
            github_repo_path=github_repo_path or "",
            num_nodes=num_nodes or 0,
            invalid_node_count=invalid_node_count or 0,
            git_only=ns.git_only,
            last_updated_at=last_updated_at,
        )
        for ns, num_nodes, invalid_node_count, last_updated_at in rows
    ]


def validate_sibling_relationship(
    child_namespace: str,
    parent_namespace: str,
) -> None:
    """
    Ensure parent-child namespace relationships are valid.

    Two valid patterns:
    1. Siblings: demo.main can have parent demo.feature (both have prefix "demo")
    2. Direct child: demo.main can have parent demo (child's prefix is "demo")

    Invalid: demo.feature cannot have parent team.main (different projects)
    """

    def get_prefix(ns: str) -> str:
        return ns.rsplit(".", 1)[0] if "." in ns else ""

    child_prefix = get_prefix(child_namespace)
    parent_prefix = get_prefix(parent_namespace)

    # Allow either:
    # 1. Siblings: child and parent have same prefix (e.g., demo.main + demo.feature)
    # 2. Direct child: child's prefix equals parent's namespace (e.g., demo.main -> demo)
    is_sibling = child_prefix == parent_prefix
    is_direct_child = child_prefix == parent_namespace

    if not (is_sibling or is_direct_child):
        raise DJInvalidInputException(
            message=(
                f"Namespace '{child_namespace}' (prefix: '{child_prefix}') "
                f"cannot have parent '{parent_namespace}'. "
                f"Expected parent to either be '{child_prefix}' (direct parent) "
                f"or have prefix '{child_prefix}' (sibling)."
            ),
        )


async def detect_parent_cycle(
    session: AsyncSession,
    child_namespace: str,
    new_parent: str,
    max_depth: int = 50,
) -> None:
    """
    Detect cycles in parent_namespace relationships.

    Prevents circular dependencies like: A -> B -> C -> A
    """
    visited = [child_namespace]
    visited_set = {child_namespace}
    current = new_parent
    depth = 0

    while current and depth < max_depth:
        if current in visited_set:
            raise DJInvalidInputException(
                message=f"Circular parent reference detected: {' -> '.join(visited)} -> {current}",
            )

        visited.append(current)
        visited_set.add(current)

        # Fetch parent of current
        stmt = select(NodeNamespace.parent_namespace).where(
            NodeNamespace.namespace == current,
        )
        result = await session.execute(stmt)
        current = result.scalar_one_or_none()
        depth += 1

    if depth >= max_depth:
        raise DJInvalidInputException(
            message=f"Parent chain exceeds maximum depth of {max_depth}",
        )


def validate_git_path(git_path: str | None) -> None:
    """
    Ensure git_path doesn't escape repository boundaries.

    Blocks path traversal attacks (..) and absolute paths (/).
    """
    if not git_path:
        return

    # Normalize path
    normalized = git_path.strip()

    # Block path traversal
    if ".." in normalized:
        raise DJInvalidInputException(
            message="git_path cannot contain '..' (path traversal)",
        )

    # Block absolute paths
    if normalized.startswith("/"):
        raise DJInvalidInputException(
            message="git_path must be a relative path (cannot start with '/')",
        )
