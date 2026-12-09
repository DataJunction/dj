"""
Git sync API endpoints.

Enables syncing node definitions to git and creating pull requests.
Also provides sync-from-git endpoint for DJ-pull model deployments.
"""

import base64
import io
import logging
import tarfile
import tempfile
import uuid
from pathlib import Path

import yaml
from fastapi import BackgroundTasks, Depends, Request
from pydantic import BaseModel, TypeAdapter, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.api.helpers import get_node_namespace
from datajunction_server.database.node import Node
from datajunction_server.database.user import User
from datajunction_server.errors import DJDoesNotExistException, DJInvalidInputException
from datajunction_server.internal.access.authentication.http import SecureAPIRouter
from datajunction_server.internal.access.authorization import (
    AccessChecker,
    AccessDenialMode,
    get_access_checker,
)
from datajunction_server.internal.caching.cachelib_cache import get_cache
from datajunction_server.internal.caching.interface import Cache
from datajunction_server.internal.deployment.orchestrator import DeploymentOrchestrator
from datajunction_server.internal.deployment.utils import DeploymentContext
from datajunction_server.internal.git import GitHubService
from datajunction_server.internal.git.github_service import GitHubServiceError
from datajunction_server.internal.git.yaml_export import (
    fetch_existing_yaml_map,
    generate_namespace_yaml_files,
)
from datajunction_server.internal.namespaces import (
    inject_prefixes,
    node_spec_to_yaml,
    resolve_git_config,
)
from datajunction_server.models.access import ResourceAction
from datajunction_server.models.deployment import (
    DeploymentInfo,
    DeploymentSpec,
    DeploymentStatus,
    GitDeploymentSource,
    NodeUnion,
)
from datajunction_server.models.node_type import NodeType
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.utils import (
    SEPARATOR,
    get_current_user,
    get_query_service_client,
    get_session,
    get_settings,
)

_logger = logging.getLogger(__name__)
settings = get_settings()
router = SecureAPIRouter(tags=["git-sync"])

# TypeAdapter for parsing YAML dicts into the correct NodeSpec subclass
_node_spec_adapter = TypeAdapter(NodeUnion)


def _ghost_branch_exception(
    git_branch: str,
    github_repo_path: str,
) -> DJInvalidInputException:
    """Consistent error for syncing to a branch that no longer exists on the remote."""
    return DJInvalidInputException(
        message=(
            f"Branch '{git_branch}' does not exist in '{github_repo_path}'. "
            f"It may have been deleted on the remote. Recreate the branch or "
            f"update this namespace's git configuration before syncing."
        ),
    )


def _specs_are_equivalent(existing_yaml: str, new_spec: NodeUnion) -> bool:
    """
    Compare a YAML spec from git with a NodeSpec using semantic comparison.
    Uses PyYAML (fast C parser) instead of ruamel.yaml since we only need dicts.
    Skips ANTLR4 SQL parsing when query strings are identical.
    """
    try:
        import yaml as pyyaml

        existing_dict = pyyaml.safe_load(existing_yaml)
        if not existing_dict:
            return False

        existing_spec = _node_spec_adapter.validate_python(existing_dict)
        existing_spec.namespace = new_spec.namespace

        # Skip expensive AST parsing when query strings match
        existing_query = getattr(existing_spec, "rendered_query", None)
        new_query = getattr(new_spec, "rendered_query", None)
        shared = False
        if existing_query and new_query and existing_query.strip() == new_query.strip():
            _sentinel = type("_EqSentinel", (), {"compare": lambda self, other: True})()
            existing_spec._query_ast = _sentinel
            _saved = new_spec._query_ast
            new_spec._query_ast = _sentinel
            shared = True

        result = new_spec == existing_spec

        if shared:
            new_spec._query_ast = _saved

        return result
    except Exception as e:
        _logger.debug("Failed to compare specs: %s", e)
        return False


class SyncToGitRequest(BaseModel):
    """Request to sync node(s) to git."""

    commit_message: str | None = None  # Auto-generate if not provided
    force: bool = False  # If True, write every node regardless of semantic equivalence


class SyncResult(BaseModel):
    """Result of syncing a node to git."""

    node_name: str
    file_path: str
    commit_sha: str
    commit_url: str
    created: bool  # True if file was created, False if updated


class SyncNamespaceResult(BaseModel):
    """Result of syncing a namespace to git."""

    namespace: str
    files_synced: int
    files_deleted: int = 0
    deleted_paths: list[str] = []
    commit_sha: str | None = None  # None if no changes detected
    commit_url: str | None = None  # None if no changes detected
    results: list[SyncResult]


class CreatePRRequest(BaseModel):
    """Request to create a pull request."""

    title: str
    body: str | None = None


class PRResult(BaseModel):
    """Result of creating a pull request."""

    pr_number: int
    pr_url: str
    head_branch: str
    base_branch: str


async def _fetch_deployment_spec_from_git(
    github: GitHubService,
    repo_path: str,
    ref: str,
    git_path: str | None,
    namespace: str,
) -> dict:
    """
    Download repo archive at ref, extract, and parse YAML files into a DeploymentSpec dict.

    This implements the DJ-pull model: server fetches content directly from GitHub,
    so user-submitted content is never trusted.

    Args:
        github: GitHubService instance
        repo_path: Repository path (e.g., "owner/repo")
        ref: Git ref (commit SHA or branch name)
        git_path: Subdirectory within repo for node definitions (optional)
        namespace: Target namespace for deployment

    Returns:
        DeploymentSpec-compatible dict with nodes, namespace, etc.
    """
    _logger.info(
        "Fetching deployment spec from git: %s @ %s (path: %s)",
        repo_path,
        ref[:12] if len(ref) > 12 else ref,
        git_path or "/",
    )

    # Download archive at specific ref (works with commit SHAs and branch names)
    archive_bytes = await github.download_archive(
        repo_path=repo_path,
        branch=ref,
        format="tarball",
    )

    # Extract and parse YAML files
    with tempfile.TemporaryDirectory() as tmpdir:
        with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as tar:
            tar.extractall(tmpdir)

        # Find extracted directory (GitHub adds prefix like "owner-repo-sha")
        extracted_dirs = list(Path(tmpdir).iterdir())
        if not extracted_dirs:
            raise DJInvalidInputException(
                message="Failed to extract archive - no directories found",
            )
        repo_dir = extracted_dirs[0]

        # Determine files directory
        if git_path:
            files_dir = repo_dir / git_path.strip("/")
        else:
            files_dir = repo_dir

        if not files_dir.exists():
            raise DJInvalidInputException(
                message=f"Path '{git_path}' not found in repository at ref '{ref}'",
            )

        # Parse all YAML files, routing by type: project config vs hierarchy vs nodes
        nodes: list[dict] = []
        hierarchies: list[dict] = []
        # Tags are declared in the project config file, keyed by name so a
        # later dj.yaml wins over an earlier one.
        tags: dict[str, dict] = {}
        project_settings: dict = {}
        for yaml_file in files_dir.rglob("*.yaml"):
            if yaml_file.name == "dj.yaml":
                try:
                    with open(yaml_file, encoding="utf-8") as f:
                        project_config = yaml.safe_load(f)
                except Exception as exc:  # pragma: no cover
                    _logger.warning(
                        "Skipping invalid project config %s: %s",
                        yaml_file,
                        exc,
                    )
                    continue
                if isinstance(project_config, dict):
                    if (
                        yaml_file == files_dir / "dj.yaml"
                        and "semantic_fingerprint_version" in project_config
                    ):
                        project_settings["semantic_fingerprint_version"] = (
                            project_config["semantic_fingerprint_version"]
                        )
                    for tag in project_config.get("tags") or []:
                        if isinstance(tag, dict) and tag.get("name"):
                            tags[tag["name"]] = tag
                continue
            try:
                with open(yaml_file, encoding="utf-8") as f:
                    spec = yaml.safe_load(f)
                if not isinstance(spec, dict) or "name" not in spec:
                    continue
                if spec.get("type") == "hierarchy" and "node_type" not in spec:
                    hierarchies.append(spec)
                    _logger.debug("Loaded hierarchy spec: %s", spec.get("name"))
                else:
                    nodes.append(spec)
                    _logger.debug("Loaded node spec: %s", spec.get("name"))
            except Exception as e:
                _logger.warning("Skipping invalid YAML file %s: %s", yaml_file, e)
                continue

    _logger.info(
        "Fetched %d node specs, %d hierarchy specs and %d tag specs from git: %s @ %s",
        len(nodes),
        len(hierarchies),
        len(tags),
        repo_path,
        ref[:12] if len(ref) > 12 else ref,
    )

    return {
        **project_settings,
        "namespace": namespace,
        "nodes": nodes,
        "tags": list(tags.values()),
        "hierarchies": hierarchies,
    }


@router.post(
    "/nodes/{node_name}/sync-to-git",
    response_model=SyncResult,
    name="Sync a node to git",
)
async def sync_node_to_git(
    node_name: str,
    request: SyncToGitRequest,
    *,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> SyncResult:
    """
    Sync a single node to its namespace's git branch.

    1. Gets node and its namespace's git config
    2. Serializes node to YAML (reuses existing export logic)
    3. Commits to git branch via GitHub API

    Commits are made by the bot/service account, with the current user
    attributed via Co-authored-by trailer.
    """
    # Get the node
    node = await Node.get_by_name(
        session,
        node_name,
        options=Node.export_load_options(),
    )
    if not node:
        raise DJDoesNotExistException(
            message=f"Node '{node_name}' does not exist.",
            http_status_code=404,
        )

    access_checker.add_namespace(node.namespace, ResourceAction.WRITE)
    await access_checker.check(on_denied=AccessDenialMode.RAISE)

    # Resolve git config (may be inherited from parent)
    github_repo_path, git_path, git_branch = await resolve_git_config(
        session,
        node.namespace,
    )

    if not github_repo_path:
        raise DJInvalidInputException(
            message=f"Namespace '{node.namespace}' does not have git configured. "
            "Set github_repo_path on this namespace or a parent namespace.",
        )
    if not git_branch:
        raise DJInvalidInputException(
            message=f"Namespace '{node.namespace}' does not have a git branch configured.",
        )

    # Convert node to spec with ${prefix} injection (same format as export)
    node_spec = await node.to_spec(session)

    # Inject ${prefix} into name and query (like export does)
    node_spec.name = inject_prefixes(node_spec.name, node.namespace)
    if hasattr(node_spec, "query") and node_spec.query:
        node_spec.query = inject_prefixes(node_spec.query, node.namespace)

    # For cubes, also inject ${prefix} into metrics and dimensions
    if node.type == NodeType.CUBE and hasattr(node_spec, "metrics"):
        node_spec.metrics = [
            inject_prefixes(metric, node.namespace) for metric in node_spec.metrics
        ]
    if node.type == NodeType.CUBE and hasattr(node_spec, "dimensions"):
        node_spec.dimensions = [
            inject_prefixes(dim, node.namespace) for dim in node_spec.dimensions
        ]

    # File path uses short name (strip namespace prefix)
    # e.g., "demo.main.orders" with namespace "demo.main" -> "orders.yaml"
    if node_name.startswith(node.namespace + SEPARATOR):
        short_name = node_name[len(node.namespace) + len(SEPARATOR) :]
    else:
        short_name = node_name  # pragma: no cover

    parts = short_name.split(".")
    file_path = "/".join(parts) + ".yaml"
    if git_path:
        git_path_stripped = git_path.strip("/")
        file_path = f"{git_path_stripped}/{file_path}"

    # Sync to git
    try:
        github = GitHubService()

        # A sync targeting a branch that no longer exists on the remote would
        # otherwise fail deep inside commit_file with an opaque "get ref Not Found".
        # Check up front so the user gets a clear, actionable message instead.
        if not await github.branch_exists(github_repo_path, git_branch):
            raise _ghost_branch_exception(git_branch, github_repo_path)

        # Try to read existing YAML content to preserve comments
        # Also get the file SHA if it exists for the commit
        existing_yaml = None
        existing_file = None
        try:
            existing_file = await github.get_file(
                repo_path=github_repo_path,
                path=file_path,
                branch=git_branch,
            )
            if existing_file and "content" in existing_file:
                existing_yaml = base64.b64decode(existing_file["content"]).decode(
                    "utf-8",
                )
        except Exception:
            # File doesn't exist yet or couldn't be read - that's ok
            pass

        yaml_content = node_spec_to_yaml(node_spec, existing_yaml=existing_yaml)

        _logger.info("Syncing node to git: %s -> %s", node_name, file_path)

        # Commit message
        commit_message = request.commit_message or f"Update {node_name}"

        result = await github.commit_file(
            repo_path=github_repo_path,
            path=file_path,
            content=yaml_content,
            message=commit_message,
            branch=git_branch,
            sha=existing_file["sha"] if existing_file else None,
            co_author_name=current_user.username,
            co_author_email=current_user.email
            or f"{current_user.username}@users.noreply",
        )

        commit_sha = result["commit"]["sha"]
        commit_url = result["commit"]["html_url"]
        created = existing_file is None

        _logger.info(
            "Synced node '%s' to git: %s (sha: %s)",
            node_name,
            file_path,
            commit_sha[:8],
        )

        return SyncResult(
            node_name=node_name,
            file_path=file_path,
            commit_sha=commit_sha,
            commit_url=commit_url,
            created=created,
        )

    except GitHubServiceError as e:
        _logger.error("Failed to sync node to git: %s", e)
        raise DJInvalidInputException(
            message=f"Failed to sync to git: {e.message}",
        ) from e


@router.post(
    "/namespaces/{namespace}/sync-to-git",
    response_model=SyncNamespaceResult,
    name="Sync namespace to git",
)
async def sync_namespace_to_git(
    namespace: str,
    request: SyncToGitRequest,
    *,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> SyncNamespaceResult:
    """
    Sync all nodes in a namespace to git.

    This exports all nodes as YAML files and commits them to the configured
    git branch. Each node becomes a separate file.

    Commits are made by the bot/service account, with the current user
    attributed via Co-authored-by trailer.
    """
    access_checker.add_namespace(namespace, ResourceAction.WRITE)
    await access_checker.check(on_denied=AccessDenialMode.RAISE)

    github_repo_path, git_path, git_branch = await resolve_git_config(
        session,
        namespace,
    )

    if not github_repo_path:
        raise DJInvalidInputException(
            message=f"Namespace '{namespace}' does not have git configured. "
            "Set github_repo_path on this namespace or a parent namespace.",
        )
    if not git_branch:
        raise DJInvalidInputException(
            message=f"Namespace '{namespace}' does not have a git branch configured.",
        )

    # Fetch existing YAML from the repo so the serializer can preserve comments
    # and key ordering in files that already exist in the branch. This map is also
    # the baseline for orphan-deletion detection, so we must NOT silently treat an
    # unreadable branch as empty — that could delete/clobber files. A missing branch
    # (404) is the ghost-branch case; any other failure means we can't trust the
    # baseline. Either way, abort loudly rather than committing blind.
    try:
        existing_files_map = await fetch_existing_yaml_map(
            github_repo_path,
            git_branch,
            git_path,
            raise_on_error=True,
        )
    except GitHubServiceError as e:
        if e.github_status == 404:
            raise _ghost_branch_exception(git_branch, github_repo_path) from e
        raise DJInvalidInputException(
            message=(
                f"Could not read the current state of branch '{git_branch}' in "
                f"'{github_repo_path}' ({e.message}). Aborting sync to avoid "
                f"committing against an incomplete view of the branch."
            ),
        ) from e

    files = await generate_namespace_yaml_files(
        session,
        namespace,
        existing_files_map,
        git_path,
    )

    # Note: we don't raise on `not files` here — the namespace may have had all
    # of its nodes deactivated, in which case we still want to push the
    # corresponding deletions to git below.

    # Filter out unchanged files (semantic comparison), unless force=True
    files_to_commit: list[dict] = []
    skipped_unchanged = 0
    for file_info in files:
        existing_yaml = file_info["existing_yaml"]
        node_spec: NodeUnion = file_info["node_spec"]
        if (
            not request.force
            and existing_yaml is not None
            and _specs_are_equivalent(existing_yaml, node_spec)
        ):
            skipped_unchanged += 1
            continue
        files_to_commit.append(
            {
                "path": file_info["path"],
                "content": file_info["content"],
                "node_name": file_info["node_name"],
            },
        )
        _logger.info(
            "Preparing file for git sync: %s (spec name: %s)",
            file_info["path"],
            file_info["node_name"],
        )

    if skipped_unchanged > 0:
        _logger.info(
            "Skipped %d unchanged files for namespace '%s'",
            skipped_unchanged,
            namespace,
        )

    # Detect orphan files: YAML files in the existing git tree that no longer
    # correspond to any active node in this namespace (e.g., because the node
    # was deactivated). The git branch is assumed to belong wholly to this
    # namespace, so any orphan under git_path is safe to delete.
    expected_paths = {file_info["path"] for file_info in files}
    paths_to_delete = sorted(
        path
        for path in existing_files_map
        if path not in expected_paths and Path(path).name != "dj.yaml"
    )

    results: list[SyncResult] = []

    # If nothing changed and no orphans need deleting, return without even
    # instantiating GitHubService (which has auth-config requirements).
    if not files_to_commit and not paths_to_delete:
        _logger.info(
            "No changes detected for namespace '%s' - skipping commit",
            namespace,
        )
        return SyncNamespaceResult(
            namespace=namespace,
            files_synced=0,
            files_deleted=0,
            deleted_paths=[],
            commit_sha=None,
            commit_url=None,
            results=[],
        )

    try:
        github = GitHubService()

        commit_message = request.commit_message or f"Sync {namespace}"

        # Batch commit all files (and deletions) in a single commit
        commit_result = await github.commit_files(
            repo_path=github_repo_path,
            files=[
                {"path": f["path"], "content": f["content"]} for f in files_to_commit
            ],
            message=commit_message,
            branch=git_branch,
            co_author_name=current_user.username,
            co_author_email=current_user.email
            or f"{current_user.username}@users.noreply",
            deletions=paths_to_delete or None,
        )

        commit_sha = commit_result["sha"]
        commit_url = commit_result["html_url"]

        # Build results for each file
        for file_info in files_to_commit:
            results.append(
                SyncResult(
                    node_name=file_info["node_name"],
                    file_path=file_info["path"],
                    commit_sha=commit_sha,
                    commit_url=commit_url,
                    created=True,  # We don't track individual file status in batch mode
                ),
            )

        _logger.info(
            "Synced namespace '%s' to git: %d files, %d deletions in single commit (sha: %s)",
            namespace,
            len(results),
            len(paths_to_delete),
            commit_sha[:8] if commit_sha else "none",
        )

        return SyncNamespaceResult(
            namespace=namespace,
            files_synced=len(results),
            files_deleted=len(paths_to_delete),
            deleted_paths=paths_to_delete,
            commit_sha=commit_sha,
            commit_url=commit_url,
            results=results,
        )

    except GitHubServiceError as e:
        _logger.error("Failed to sync namespace to git: %s", e)
        raise DJInvalidInputException(
            message=f"Failed to sync to git: {e.message}",
        ) from e


@router.get(
    "/namespaces/{namespace}/pull-request",
    response_model=PRResult | None,
    name="Get existing pull request",
)
async def get_pull_request(
    namespace: str,
    *,
    session: AsyncSession = Depends(get_session),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> PRResult | None:
    """
    Check if a pull request exists for this branch namespace.

    If the parent is a git root (has default_branch), searches for a PR targeting
    the parent's default_branch namespace (e.g., parent.main).

    Returns the PR info if one exists, or null if no PR exists.
    """
    access_checker.add_namespace(namespace, ResourceAction.READ)
    await access_checker.check(on_denied=AccessDenialMode.RAISE)

    namespace_obj = await get_node_namespace(session, namespace)

    if not namespace_obj.parent_namespace:
        return None  # Not a branch namespace, no PR possible

    # Resolve git config for this namespace
    github_repo_path, _, git_branch = await resolve_git_config(session, namespace)
    if not github_repo_path or not git_branch:
        return None  # No git configured

    # Resolve parent's git branch
    # If parent is a git root (has default_branch but no git_branch), target the default_branch namespace
    parent_ns_obj = await get_node_namespace(session, namespace_obj.parent_namespace)
    target_namespace = namespace_obj.parent_namespace

    if (
        parent_ns_obj.default_branch and not parent_ns_obj.git_branch
    ):  # pragma: no cover
        # Parent is a git root - target the default_branch namespace (e.g., "demo.metrics.main")
        target_namespace = f"{namespace_obj.parent_namespace}{SEPARATOR}{parent_ns_obj.default_branch.replace('-', '_').replace('/', '_')}"

    _, _, parent_git_branch = await resolve_git_config(
        session,
        target_namespace,
    )
    if not parent_git_branch:  # Target namespace has no git branch
        return None  # pragma: no cover

    try:
        github = GitHubService()
        existing_pr = await github.get_pull_request(
            repo_path=github_repo_path,
            head=git_branch,
            base=parent_git_branch,
        )

        if existing_pr:
            return PRResult(
                pr_number=existing_pr["number"],
                pr_url=existing_pr["html_url"],
                head_branch=git_branch,
                base_branch=parent_git_branch,
            )
        return None

    except GitHubServiceError:
        return None  # If GitHub API fails, just return no PR


@router.post(
    "/namespaces/{namespace}/pull-request",
    response_model=PRResult,
    name="Create a pull request",
)
async def create_pull_request(
    namespace: str,
    request: CreatePRRequest,
    *,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> PRResult:
    """
    Create a pull request from this branch namespace to its parent.

    Preconditions:
    - Namespace must have parent_namespace set (is a branch namespace)
    - Both namespaces must have git configured

    The PR is created from git_branch -> parent's git_branch.
    """
    access_checker.add_namespace(namespace, ResourceAction.WRITE)
    await access_checker.check(on_denied=AccessDenialMode.RAISE)

    # Get namespace
    namespace_obj = await get_node_namespace(session, namespace)

    if not namespace_obj.parent_namespace:
        raise DJInvalidInputException(
            message=f"Namespace '{namespace}' is not a branch namespace. "
            "Only branch namespaces (with parent_namespace) can create PRs.",
        )

    # Resolve git config for this namespace
    github_repo_path, _, git_branch = await resolve_git_config(session, namespace)
    if not github_repo_path or not git_branch:
        raise DJInvalidInputException(
            message=f"Namespace '{namespace}' does not have git configured. "
            "Set github_repo_path and git_branch on this namespace or a parent.",
        )

    # Resolve parent's git branch
    # If parent is a git root (has default_branch but no git_branch), target the default_branch namespace
    parent_ns_obj = await get_node_namespace(session, namespace_obj.parent_namespace)
    target_namespace = namespace_obj.parent_namespace

    if (
        parent_ns_obj.default_branch and not parent_ns_obj.git_branch
    ):  # pragma: no cover
        # Parent is a git root - target the default_branch namespace (e.g., "demo.metrics.main")
        target_namespace = f"{namespace_obj.parent_namespace}{SEPARATOR}{parent_ns_obj.default_branch.replace('-', '_').replace('/', '_')}"

    _, _, parent_git_branch = await resolve_git_config(
        session,
        target_namespace,
    )
    if not parent_git_branch:
        raise DJInvalidInputException(  # pragma: no cover
            message=f"Target namespace '{target_namespace}' does not have a git branch configured.",
        )

    try:
        github = GitHubService()

        # Check if PR already exists
        existing_pr = await github.get_pull_request(
            repo_path=github_repo_path,
            head=git_branch,
            base=parent_git_branch,
        )

        if existing_pr:
            return PRResult(
                pr_number=existing_pr["number"],
                pr_url=existing_pr["html_url"],
                head_branch=git_branch,
                base_branch=parent_git_branch,
            )

        # Create PR
        pr_body = request.body or f"Changes from DJ namespace `{namespace}`"

        result = await github.create_pull_request(
            repo_path=github_repo_path,
            head=git_branch,
            base=parent_git_branch,
            title=request.title,
            body=pr_body,
        )

        _logger.info(
            "Created PR #%d: %s -> %s",
            result["number"],
            git_branch,
            parent_git_branch,
        )

        return PRResult(
            pr_number=result["number"],
            pr_url=result["html_url"],
            head_branch=git_branch,
            base_branch=parent_git_branch,
        )

    except GitHubServiceError as e:
        _logger.error("Failed to create pull request: %s", e)
        raise DJInvalidInputException(
            message=str(e),
        ) from e


@router.post(
    "/namespaces/{namespace}/sync-from-git",
    response_model=DeploymentInfo,
    name="Sync namespace from git",
)
async def sync_namespace_from_git(
    namespace: str,
    http_request: Request,
    background_tasks: BackgroundTasks,
    *,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
    query_service_client: QueryServiceClient = Depends(get_query_service_client),
    cache: Cache = Depends(get_cache),
) -> DeploymentInfo:
    """
    Sync a namespace by pulling node specs directly from the HEAD of its configured
    git branch (DJ-pull model).

    The server fetches content from GitHub — no ref is accepted from the caller.
    This ensures only the latest commit on the configured branch can be deployed,
    preventing users from pinning to an older (potentially vulnerable) commit.

    Returns:
        DeploymentInfo with deployment results

    Raises:
        400: If namespace has no github_repo_path configured
        400: If namespace has no git_branch configured
    """
    access_checker.add_namespace(namespace, ResourceAction.WRITE)
    await access_checker.check(on_denied=AccessDenialMode.RAISE)

    # 1. Resolve git config (validates namespace exists via resolve_git_config)
    github_repo_path, git_path, git_branch = await resolve_git_config(
        session,
        namespace,
    )

    if not github_repo_path:
        raise DJInvalidInputException(
            message=f"Namespace '{namespace}' does not have github_repo_path configured. "
            "Cannot sync from git. Configure git settings on this namespace or a parent.",
        )

    if not git_branch:
        raise DJInvalidInputException(
            message=f"Namespace '{namespace}' does not have git_branch configured. "
            "Cannot sync from git without a branch to track.",
        )

    # 2. Resolve branch to current HEAD commit SHA
    github = GitHubService()
    try:
        commit_sha = await github.resolve_ref_to_sha(github_repo_path, git_branch)
    except GitHubServiceError as e:
        raise DJInvalidInputException(message=str(e)) from e

    _logger.info(
        "Syncing namespace '%s' from git: %s @ %s (resolved to %s)",
        namespace,
        github_repo_path,
        git_branch,
        commit_sha[:12],
    )

    # 3. Fetch commit author so history records the person who changed the YAML,
    #    not the CI caller. Failures are non-fatal — we proceed without author info.
    commit_author_name, commit_author_email = None, None
    try:
        commit_author_name, commit_author_email = await github.get_commit_author(
            github_repo_path,
            commit_sha,
        )
    except GitHubServiceError:
        _logger.warning(
            "Could not fetch commit author for %s @ %s; history will use API caller",
            github_repo_path,
            commit_sha[:12],
        )

    # 4. Download and parse YAML files from git at this commit
    try:
        deployment_spec_dict = await _fetch_deployment_spec_from_git(
            github=github,
            repo_path=github_repo_path,
            ref=commit_sha,
            git_path=git_path,
            namespace=namespace,
        )
    except GitHubServiceError as e:
        raise DJInvalidInputException(
            message=f"Failed to fetch from git: {e.message}",
        ) from e

    if not deployment_spec_dict.get("nodes") and not deployment_spec_dict.get(
        "hierarchies",
    ):
        raise DJInvalidInputException(
            message=f"No node or hierarchy definitions found in repository '{github_repo_path}' "
            f"at branch '{git_branch}'"
            + (f" in path '{git_path}'" if git_path else ""),
        )

    # 5. Set source metadata (proves content came from verified commit)
    deployment_spec_dict["source"] = {
        "type": "git",
        "repository": github_repo_path,
        "branch": git_branch,
        "commit_sha": commit_sha,
        "commit_author_name": commit_author_name,
        "commit_author_email": commit_author_email,
    }

    # 6. Deploy using existing orchestrator
    deployment_id = str(uuid.uuid4())
    try:
        deployment_spec = DeploymentSpec(**deployment_spec_dict)
    except ValidationError as e:
        raise DJInvalidInputException(message=str(e)) from e

    orchestrator = DeploymentOrchestrator(
        deployment_id=deployment_id,
        deployment_spec=deployment_spec,
        session=session,
        context=DeploymentContext(
            current_user=current_user,
            request=http_request,
            query_service_client=query_service_client,
            background_tasks=background_tasks,
            cache=cache,
        ),
        dry_run=False,
    )

    try:
        execute_result = await orchestrator.execute()
    except Exception as e:
        _logger.error("Deployment failed for sync-from-git: %s", e)
        raise

    _logger.info(
        "Sync-from-git completed for namespace '%s': %d results",
        namespace,
        len(execute_result.results),
    )

    return DeploymentInfo(
        uuid=deployment_id,
        namespace=namespace,
        status=DeploymentStatus.SUCCESS,
        results=execute_result.results,
        check_results=execute_result.check_results,
        warnings=execute_result.warnings,
        downstream_impacts=execute_result.downstream_impacts,
        source=GitDeploymentSource(
            type="git",
            repository=github_repo_path,
            branch=git_branch,
            commit_sha=commit_sha,
            commit_author_name=commit_author_name,
            commit_author_email=commit_author_email,
        ),
    )
