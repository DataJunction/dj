"""
Tests for git integration API endpoints.

Tests for:
- Namespace git configuration (GET/PATCH /namespaces/{namespace}/git)
- Branch management (POST/GET/DELETE /namespaces/{namespace}/branches)
- Git sync operations (POST /nodes/{name}/sync-to-git, POST /namespaces/{namespace}/sync-to-git)
- Pull request creation (POST /namespaces/{namespace}/pull-request)
"""

import base64
import io
import tarfile
from http import HTTPStatus
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import AsyncClient


def create_mock_tarball(files: dict[str, str]) -> bytes:
    """Create a mock tarball with the given files.

    Args:
        files: Dict mapping file paths to file contents

    Returns:
        Tarball bytes
    """
    tar_buffer = io.BytesIO()
    with tarfile.open(fileobj=tar_buffer, mode="w:gz") as tar:
        # GitHub archives have a root directory like "owner-repo-sha"
        root_dir = "myorg-myrepo-abc123"

        # Always add the root directory
        root_info = tarfile.TarInfo(name=root_dir)
        root_info.type = tarfile.DIRTYPE
        root_info.mode = 0o755
        tar.addfile(root_info)

        for file_path, content in files.items():
            # Add file to tarball
            file_data = content.encode("utf-8")
            tarinfo = tarfile.TarInfo(name=f"{root_dir}/{file_path}")
            tarinfo.size = len(file_data)
            tar.addfile(tarinfo, io.BytesIO(file_data))

    tar_buffer.seek(0)
    return tar_buffer.read()


@pytest.mark.asyncio
@pytest.mark.parametrize("version", [None, 1, 2, 3])
async def test_fetch_deployment_spec_fingerprint_version(version):
    from pydantic import ValidationError

    from datajunction_server.api.git_sync import _fetch_deployment_spec_from_git
    from datajunction_server.models.deployment import DeploymentSpec

    project_yaml = "namespace: example\n"
    if version is not None:
        project_yaml += f"semantic_fingerprint_version: {version}\n"
    nested_version = 1 if version == 2 else 2
    github = MagicMock()
    github.download_archive = AsyncMock(
        return_value=create_mock_tarball(
            {
                "nodes/dj.yaml": project_yaml,
                "nodes/nested/dj.yaml": (
                    f"semantic_fingerprint_version: {nested_version}\n"
                ),
            },
        ),
    )
    payload = await _fetch_deployment_spec_from_git(
        github,
        "myorg/myrepo",
        "abc123",
        "nodes",
        "example",
    )
    if version == 3:
        with pytest.raises(ValidationError, match="semantic_fingerprint_version"):
            DeploymentSpec(**payload)
    else:
        assert DeploymentSpec(**payload).semantic_fingerprint_version == (version or 1)
    if version is None:
        assert "semantic_fingerprint_version" not in payload
    else:
        assert payload["semantic_fingerprint_version"] == version


class TestNamespaceGitConfig:
    """Tests for namespace git configuration endpoints."""

    @pytest.mark.asyncio
    async def test_get_git_config_not_configured(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting git config for namespace without git configured."""
        # Create a namespace first
        await client_with_service_setup.post("/namespaces/test_git_ns")

        response = await client_with_service_setup.get("/namespaces/test_git_ns/git")
        assert response.status_code == HTTPStatus.OK

        data = response.json()
        assert data["github_repo_path"] is None
        assert data["git_branch"] is None
        assert data["git_path"] is None
        assert data["parent_namespace"] is None
        assert data["default_branch"] is None

    @pytest.mark.asyncio
    async def test_update_git_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test updating git configuration for a namespace."""
        # Create a namespace first
        await client_with_service_setup.post("/namespaces/test_git_config")

        # Update git config
        response = await client_with_service_setup.patch(
            "/namespaces/test_git_config/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "definitions/test",
            },
        )
        assert response.status_code == HTTPStatus.OK

        data = response.json()
        assert data["github_repo_path"] == "myorg/myrepo"
        assert data["git_branch"] == "main"
        assert data["git_path"] == "definitions/test"

        # Verify by getting the config again
        response = await client_with_service_setup.get(
            "/namespaces/test_git_config/git",
        )
        assert response.status_code == HTTPStatus.OK
        data = response.json()
        assert data["github_repo_path"] == "myorg/myrepo"
        assert data["git_branch"] == "main"
        assert data["git_path"] == "definitions/test"

    @pytest.mark.asyncio
    async def test_update_git_config_partial(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test partial update of git configuration."""
        # Create a namespace and set initial config
        await client_with_service_setup.post("/namespaces/test_git_partial")
        await client_with_service_setup.patch(
            "/namespaces/test_git_partial/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Partial update - only change git_path
        response = await client_with_service_setup.patch(
            "/namespaces/test_git_partial/git",
            json={
                "git_path": "new/path",
            },
        )
        assert response.status_code == HTTPStatus.OK

        data = response.json()
        # Original values preserved
        assert data["github_repo_path"] == "myorg/myrepo"
        assert data["git_branch"] == "main"
        # New value applied
        assert data["git_path"] == "new/path"

    @pytest.mark.asyncio
    async def test_get_git_config_nonexistent_namespace(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting git config for non-existent namespace."""
        response = await client_with_service_setup.get(
            "/namespaces/nonexistent_ns_12345/git",
        )
        assert response.status_code == HTTPStatus.NOT_FOUND
        assert "does not exist" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_update_git_config_nonexistent_parent(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test setting parent_namespace to a non-existent namespace."""
        await client_with_service_setup.post("/namespaces/orphan_ns")

        response = await client_with_service_setup.patch(
            "/namespaces/orphan_ns/git",
            json={
                "parent_namespace": "nonexistent_parent_xyz",
            },
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            response.json()["message"]
            == "Parent namespace 'nonexistent_parent_xyz' does not exist."
        )

    @pytest.mark.asyncio
    async def test_update_git_config_self_parent(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test setting parent_namespace to itself (self-reference)."""
        await client_with_service_setup.post("/namespaces/self_ref_ns")

        response = await client_with_service_setup.patch(
            "/namespaces/self_ref_ns/git",
            json={
                "parent_namespace": "self_ref_ns",
            },
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "cannot be its own parent" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_update_git_config_repo_mismatch_with_parent(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that branch namespaces cannot set github_repo_path (must inherit from parent)."""
        # Create parent with repo
        await client_with_service_setup.post("/namespaces/parent_repo_ns")
        await client_with_service_setup.patch(
            "/namespaces/parent_repo_ns/git",
            json={
                "github_repo_path": "myorg/repo-a",
            },
        )

        # Create child and try to set a repo (should fail - must inherit from parent)
        await client_with_service_setup.post("/namespaces/child_repo_ns")
        response = await client_with_service_setup.patch(
            "/namespaces/child_repo_ns/git",
            json={
                "github_repo_path": "myorg/repo-b",
                "git_branch": "feature",
                "parent_namespace": "parent_repo_ns",
            },
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            "Cannot set github_repo_path on a branch namespace"
            in response.json()["message"]
        )

    @pytest.mark.asyncio
    async def test_update_git_config_branch_namespace_inherits_repo(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that branch namespaces only set branch and parent, inheriting repo."""
        # Create parent with repo
        await client_with_service_setup.post("/namespaces/valid_parent_ns")
        await client_with_service_setup.patch(
            "/namespaces/valid_parent_ns/git",
            json={
                "github_repo_path": "myorg/shared-repo",
            },
        )

        # Create child with only branch and parent (no repo - it's inherited)
        await client_with_service_setup.post("/namespaces/valid_child_ns")
        response = await client_with_service_setup.patch(
            "/namespaces/valid_child_ns/git",
            json={
                "git_branch": "feature-x",
                "parent_namespace": "valid_parent_ns",
            },
        )
        assert response.status_code == HTTPStatus.OK
        # Verify the response includes the inherited repo
        data = response.json()
        assert data["github_repo_path"] == "myorg/shared-repo"
        assert data["git_branch"] == "feature-x"
        assert data["parent_namespace"] == "valid_parent_ns"

    @pytest.mark.asyncio
    async def test_update_git_config_duplicate_location(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test setting git config that conflicts with another namespace."""
        # Create first namespace with git config
        await client_with_service_setup.post("/namespaces/first_ns")
        await client_with_service_setup.patch(
            "/namespaces/first_ns/git",
            json={
                "github_repo_path": "myorg/shared-repo",
                "git_branch": "main",
                "git_path": "definitions",
            },
        )

        # Create second namespace and try to use same git location
        await client_with_service_setup.post("/namespaces/second_ns")
        response = await client_with_service_setup.patch(
            "/namespaces/second_ns/git",
            json={
                "github_repo_path": "myorg/shared-repo",
                "git_branch": "main",
                "git_path": "definitions",
            },
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert response.json()["message"] == (
            "Git location conflict: namespace 'first_ns' already uses repo 'myorg/shared-repo', "
            "branch 'main', path 'definitions'. Each namespace must have a unique git location "
            "to avoid overwriting files."
        )

    @pytest.mark.asyncio
    async def test_update_git_config_cannot_repoint_default_branch(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """The default-branch namespace cannot be repointed to another branch.

        This is the invariant that prevents a user from silently redirecting the
        canonical 'main' view of a namespace onto an arbitrary branch (which is
        what corrupted production).
        """
        root = "guard_default.root"
        branch_ns = "guard_default.root.main"

        await client_with_service_setup.post(f"/namespaces/{root}")
        await client_with_service_setup.patch(
            f"/namespaces/{root}/git",
            json={"github_repo_path": "myorg/guardrepo", "default_branch": "main"},
        )

        # Pinning the branch namespace to the default branch is the canonical
        # 'main' namespace setup and is allowed.
        await client_with_service_setup.post(f"/namespaces/{branch_ns}")
        ok = await client_with_service_setup.patch(
            f"/namespaces/{branch_ns}/git",
            json={"parent_namespace": root, "git_branch": "main"},
        )
        assert ok.status_code == HTTPStatus.OK

        # Repointing it off the default branch must be rejected.
        response = await client_with_service_setup.patch(
            f"/namespaces/{branch_ns}/git",
            json={"parent_namespace": root, "git_branch": "some-feature"},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "pinned to the default branch 'main'" in response.json()["message"]
        assert "Create Branch" in response.json()["message"]

        # The stored branch is unchanged.
        get_response = await client_with_service_setup.get(
            f"/namespaces/{branch_ns}/git",
        )
        assert get_response.json()["git_branch"] == "main"

    @pytest.mark.asyncio
    async def test_update_git_config_rejects_nonexistent_branch(
        self,
        client_with_service_setup: AsyncClient,
        monkeypatch,
    ):
        """A namespace cannot be pointed at a branch that doesn't exist on the remote."""
        from datajunction_server.api import namespaces as namespaces_module

        monkeypatch.setattr(
            namespaces_module.settings,
            "github_service_token",
            "test-token",
        )

        mock_service = MagicMock()
        mock_service.branch_exists = AsyncMock(return_value=False)  # ghost branch
        await client_with_service_setup.post("/namespaces/ghost_branch_ns")
        with patch(
            "datajunction_server.api.namespaces.GitHubService",
            return_value=mock_service,
        ):
            response = await client_with_service_setup.patch(
                "/namespaces/ghost_branch_ns/git",
                json={
                    "github_repo_path": "myorg/ghostrepo",
                    "git_branch": "does-not-exist",
                },
            )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "does not exist in 'myorg/ghostrepo'" in response.json()["message"]
        mock_service.branch_exists.assert_awaited_once_with(
            "myorg/ghostrepo",
            "does-not-exist",
        )

    @pytest.mark.asyncio
    async def test_update_git_config_allows_existing_branch(
        self,
        client_with_service_setup: AsyncClient,
        monkeypatch,
    ):
        """When the target branch exists on the remote, the update succeeds."""
        from datajunction_server.api import namespaces as namespaces_module

        monkeypatch.setattr(
            namespaces_module.settings,
            "github_service_token",
            "test-token",
        )

        mock_service = MagicMock()
        mock_service.branch_exists = AsyncMock(return_value=True)
        await client_with_service_setup.post("/namespaces/real_branch_ns")
        with patch(
            "datajunction_server.api.namespaces.GitHubService",
            return_value=mock_service,
        ):
            response = await client_with_service_setup.patch(
                "/namespaces/real_branch_ns/git",
                json={
                    "github_repo_path": "myorg/realrepo",
                    "git_branch": "real-branch",
                },
            )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["git_branch"] == "real-branch"

    @pytest.mark.asyncio
    async def test_update_git_config_branch_check_resolves_repo_from_parent(
        self,
        client_with_service_setup: AsyncClient,
        monkeypatch,
    ):
        """A branch namespace inherits no repo of its own, so the branch-existence
        guard must resolve the repo to check from its parent namespace."""
        from datajunction_server.api import namespaces as namespaces_module

        # Parent owns the repo; no default_branch is set so Guard 1 is skipped.
        await client_with_service_setup.post("/namespaces/inherit_proj.root")
        await client_with_service_setup.patch(
            "/namespaces/inherit_proj.root/git",
            json={"github_repo_path": "myorg/inheritrepo"},
        )
        # Child points at the parent on some feature branch (GitHub not yet
        # configured, so the branch check is skipped during this setup).
        await client_with_service_setup.post("/namespaces/inherit_proj.child")
        await client_with_service_setup.patch(
            "/namespaces/inherit_proj.child/git",
            json={
                "parent_namespace": "inherit_proj.root",
                "git_branch": "feature-a",
            },
        )

        monkeypatch.setattr(
            namespaces_module.settings,
            "github_service_token",
            "test-token",
        )
        mock_service = MagicMock()
        mock_service.branch_exists = AsyncMock(return_value=True)
        with patch(
            "datajunction_server.api.namespaces.GitHubService",
            return_value=mock_service,
        ):
            response = await client_with_service_setup.patch(
                "/namespaces/inherit_proj.child/git",
                json={"git_branch": "feature-b"},
            )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["git_branch"] == "feature-b"
        # The repo checked was the one inherited from the parent namespace.
        mock_service.branch_exists.assert_awaited_once_with(
            "myorg/inheritrepo",
            "feature-b",
        )

    @pytest.mark.asyncio
    async def test_update_git_config_branch_check_skipped_without_repo(
        self,
        client_with_service_setup: AsyncClient,
        monkeypatch,
    ):
        """When no repo can be resolved (no repo of its own, no parent), the
        branch-existence guard is skipped and the update proceeds."""
        from datajunction_server.api import namespaces as namespaces_module

        monkeypatch.setattr(
            namespaces_module.settings,
            "github_service_token",
            "test-token",
        )

        await client_with_service_setup.post("/namespaces/no_repo_branch_ns")
        mock_service = MagicMock()
        mock_service.branch_exists = AsyncMock(return_value=False)
        with patch(
            "datajunction_server.api.namespaces.GitHubService",
            return_value=mock_service,
        ):
            response = await client_with_service_setup.patch(
                "/namespaces/no_repo_branch_ns/git",
                json={"git_branch": "some-branch"},
            )
        assert response.status_code == HTTPStatus.OK
        # No git root is resolvable, so the effective config comes back empty.
        assert response.json() == {
            "github_repo_path": None,
            "git_path": None,
            "git_branch": None,
            "default_branch": None,
            "parent_namespace": None,
            "git_only": False,
            "branch_namespace": None,
            "git_root_namespace": None,
        }
        # No repo to check against, so the remote was never consulted.
        mock_service.branch_exists.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_update_git_config_same_repo_different_path_ok(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that same repo+branch with different path is allowed."""
        # Create first namespace
        await client_with_service_setup.post("/namespaces/path_ns_a")
        await client_with_service_setup.patch(
            "/namespaces/path_ns_a/git",
            json={
                "github_repo_path": "myorg/monorepo",
                "git_branch": "main",
                "git_path": "project-a",
            },
        )

        # Create second namespace with same repo but different path
        await client_with_service_setup.post("/namespaces/path_ns_b")
        response = await client_with_service_setup.patch(
            "/namespaces/path_ns_b/git",
            json={
                "github_repo_path": "myorg/monorepo",
                "git_branch": "main",
                "git_path": "project-b",
            },
        )
        # Should succeed - different paths don't conflict
        assert response.status_code == HTTPStatus.OK
        assert response.json() == {
            "git_branch": "main",
            "git_only": False,
            "git_path": "project-b",
            "github_repo_path": "myorg/monorepo",
            "parent_namespace": None,
            "default_branch": None,
            "branch_namespace": None,
            "git_root_namespace": None,
        }

    @pytest.mark.asyncio
    async def test_update_git_config_same_repo_different_branch_ok(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that same repo+path with different branch is allowed."""
        # Create first namespace on main branch
        await client_with_service_setup.post("/namespaces/branch_ns_main")
        await client_with_service_setup.patch(
            "/namespaces/branch_ns_main/git",
            json={
                "github_repo_path": "myorg/repo",
                "git_branch": "main",
            },
        )

        # Create second namespace on feature branch (same path)
        await client_with_service_setup.post("/namespaces/branch_ns_feature")
        response = await client_with_service_setup.patch(
            "/namespaces/branch_ns_feature/git",
            json={
                "github_repo_path": "myorg/repo",
                "git_branch": "feature",
            },
        )
        # Should succeed - different branches don't conflict
        assert response.status_code == HTTPStatus.OK
        assert response.json() == {
            "git_branch": "feature",
            "git_only": False,
            "git_path": None,
            "github_repo_path": "myorg/repo",
            "parent_namespace": None,
            "default_branch": None,
            "branch_namespace": None,
            "git_root_namespace": None,
        }


class TestBranchManagement:
    """Tests for branch management endpoints."""

    @pytest.mark.asyncio
    async def test_create_branch_without_git_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating a branch when namespace doesn't have git configured."""
        # Create namespace without git config
        await client_with_service_setup.post("/namespaces/test_no_git")

        response = await client_with_service_setup.post(
            "/namespaces/test_no_git/branches",
            json={"branch_name": "feature-x"},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert response.json()["message"] == (
            "Namespace 'test_no_git' does not have git configured. Set github_repo_path"
            " on this namespace or a parent namespace."
        )

    @pytest.mark.asyncio
    async def test_create_branch_without_default_branch(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating a branch from git root without default_branch fails."""
        # Create git root namespace with only repo path (no default_branch)
        await client_with_service_setup.post("/namespaces/test_no_default")
        await client_with_service_setup.patch(
            "/namespaces/test_no_default/git",
            json={"github_repo_path": "myorg/myrepo"},
        )

        response = await client_with_service_setup.post(
            "/namespaces/test_no_default/branches",
            json={"branch_name": "feature-x"},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "default_branch" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_create_branch_success(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test successfully creating a branch."""
        # Create namespace with full git config
        await client_with_service_setup.post("/namespaces/sales.main")
        await client_with_service_setup.patch(
            "/namespaces/sales.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "definitions",
            },
        )

        # Mock the GitHubService
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/feature-x",
                    "object": {"sha": "abc123"},
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/sales.main/branches",
                json={"branch_name": "feature-x"},
            )

            assert response.status_code == HTTPStatus.CREATED

            data = response.json()
            assert data["branch"]["namespace"] == "sales.feature_x"
            assert data["branch"]["git_branch"] == "feature-x"
            assert data["branch"]["parent_namespace"] == "sales.main"
            assert data["branch"]["github_repo_path"] == "myorg/myrepo"
            assert data["deployment_results"] == []

            # Verify GitHub service was called
            mock_github.create_branch.assert_called_once_with(
                repo_path="myorg/myrepo",
                branch="feature-x",
                from_ref="main",
            )

    @pytest.mark.asyncio
    async def test_create_branch_from_git_root(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test successfully creating a branch from a git root namespace."""
        # Create git root namespace
        await client_with_service_setup.post("/namespaces/company.metrics")
        await client_with_service_setup.patch(
            "/namespaces/company.metrics/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_path": "definitions",
                "default_branch": "main",
            },
        )

        # Create the main branch namespace (that we'll copy from)
        await client_with_service_setup.post("/namespaces/company.metrics.main")
        await client_with_service_setup.patch(
            "/namespaces/company.metrics.main/git",
            json={
                "parent_namespace": "company.metrics",
                "git_branch": "main",
            },
        )

        # Mock the GitHubService
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/feature-y",
                    "object": {"sha": "def456"},
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/company.metrics/branches",
                json={"branch_name": "feature-y"},
            )

            assert response.status_code == HTTPStatus.CREATED

            data = response.json()
            # New namespace should be child of git root
            assert data["branch"]["namespace"] == "company.metrics.feature_y"
            assert data["branch"]["git_branch"] == "feature-y"
            assert data["branch"]["parent_namespace"] == "company.metrics"
            assert data["branch"]["github_repo_path"] == "myorg/myrepo"

            # Verify GitHub service was called with default_branch as source
            mock_github.create_branch.assert_called_once_with(
                repo_path="myorg/myrepo",
                branch="feature-y",
                from_ref="main",  # Uses default_branch from git root
            )

    @pytest.mark.asyncio
    async def test_create_branch_duplicate(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating a branch when namespace already exists."""
        # Create parent namespace
        await client_with_service_setup.post("/namespaces/dup_test.main")
        await client_with_service_setup.patch(
            "/namespaces/dup_test.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create the branch namespace manually
        await client_with_service_setup.post("/namespaces/dup_test.feature_x")

        # Now try to create it via branches endpoint
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/dup_test.main/branches",
                json={"branch_name": "feature-x"},
            )

            assert response.status_code == HTTPStatus.CONFLICT
            assert "already exists" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_create_branch_github_error(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test handling GitHub API errors during branch creation."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_service_setup.post("/namespaces/gh_err.main")
        await client_with_service_setup.patch(
            "/namespaces/gh_err.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                side_effect=GitHubServiceError(
                    "Branch already exists",
                    http_status_code=400,
                    github_status=422,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/gh_err.main/branches",
                json={"branch_name": "existing-branch"},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                response.json()["message"]
                == "Failed to create git branch 'existing-branch': Branch already exists"
            )

    @pytest.mark.asyncio
    async def test_list_branches_empty(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test listing branches when none exist."""
        await client_with_service_setup.post("/namespaces/list_test.main")
        await client_with_service_setup.patch(
            "/namespaces/list_test.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        response = await client_with_service_setup.get(
            "/namespaces/list_test.main/branches",
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json() == []

    @pytest.mark.asyncio
    async def test_list_branches_with_children(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test listing branches that have child namespaces."""
        # Create parent namespace
        await client_with_service_setup.post("/namespaces/list_parent")
        await client_with_service_setup.patch(
            "/namespaces/list_parent/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
                "git_path": "nodes/",
            },
        )

        # Create main namespace with parent namespace set
        await client_with_service_setup.post("/namespaces/list_parent.main")
        response = await client_with_service_setup.patch(
            "/namespaces/list_parent.main/git",
            json={
                "parent_namespace": "list_parent",
                "git_branch": "main",
            },
        )
        # Create branch namespaces with parent_namespace set via mock
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/feat1", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/list_parent/branches",
                json={"branch_name": "feat1"},
            )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/feat2", "object": {"sha": "def"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/list_parent/branches",
                json={"branch_name": "feat2"},
            )

        response = await client_with_service_setup.get(
            "/namespaces/list_parent/branches",
        )
        assert response.status_code == HTTPStatus.OK

        branches = response.json()
        assert len(branches) == 3
        assert branches == [
            {
                "namespace": "list_parent.main",
                "git_branch": "main",
                "parent_namespace": "list_parent",
                "github_repo_path": "myorg/myrepo",
                "num_nodes": 0,
                "invalid_node_count": 0,
                "git_only": False,
                "last_updated_at": None,
            },
            {
                "namespace": "list_parent.feat1",
                "git_branch": "feat1",
                "parent_namespace": "list_parent",
                "github_repo_path": "myorg/myrepo",
                "num_nodes": 0,
                "invalid_node_count": 0,
                "git_only": False,
                "last_updated_at": None,
            },
            {
                "namespace": "list_parent.feat2",
                "git_branch": "feat2",
                "parent_namespace": "list_parent",
                "github_repo_path": "myorg/myrepo",
                "num_nodes": 0,
                "invalid_node_count": 0,
                "git_only": False,
                "last_updated_at": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_list_branches_rolls_up_node_counts(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """
        Node counts for a branch include nodes in the branch namespace itself and
        all of its sub-namespaces.
        """
        await client_with_service_setup.post("/namespaces/count_parent")
        await client_with_service_setup.patch(
            "/namespaces/count_parent/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
                "git_path": "nodes/",
            },
        )
        await client_with_service_setup.post("/namespaces/count_parent.main")
        await client_with_service_setup.patch(
            "/namespaces/count_parent.main/git",
            json={"parent_namespace": "count_parent", "git_branch": "main"},
        )
        # A sub-namespace under the main branch; its nodes roll up into main.
        await client_with_service_setup.post("/namespaces/count_parent.main.sub")

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/feat1", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github
            await client_with_service_setup.post(
                "/namespaces/count_parent/branches",
                json={"branch_name": "feat1"},
            )

        # Two nodes under main (one directly, one in a sub-namespace) and one under feat1.
        for name in (
            "count_parent.main.src_a",
            "count_parent.main.sub.src_b",
            "count_parent.feat1.src_c",
        ):
            response = await client_with_service_setup.post(
                "/nodes/source/",
                json={
                    "name": name,
                    "description": "Source table",
                    "catalog": "default",
                    "schema_": "public",
                    "table": name.replace(".", "_"),
                    "columns": [{"name": "id", "type": "int"}],
                },
            )
            assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        response = await client_with_service_setup.get(
            "/namespaces/count_parent/branches",
        )
        assert response.status_code == HTTPStatus.OK
        branches = response.json()

        # last_updated_at is a non-deterministic timestamp; assert it's populated,
        # then assert full equality on the deterministic fields.
        for branch in branches:
            assert branch.pop("last_updated_at") is not None

        assert branches == [
            {
                "namespace": "count_parent.main",
                "git_branch": "main",
                "parent_namespace": "count_parent",
                "github_repo_path": "myorg/myrepo",
                "num_nodes": 2,
                "invalid_node_count": 0,
                "git_only": False,
            },
            {
                "namespace": "count_parent.feat1",
                "git_branch": "feat1",
                "parent_namespace": "count_parent",
                "github_repo_path": "myorg/myrepo",
                "num_nodes": 1,
                "invalid_node_count": 0,
                "git_only": False,
            },
        ]

    @pytest.mark.asyncio
    async def test_list_branches_from_branch_returns_siblings(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """
        Listing branches from a *branch* namespace returns its siblings (branches
        sharing the same DB parent_namespace), excluding the branch itself.
        """
        await client_with_service_setup.post("/namespaces/sib_parent")
        await client_with_service_setup.patch(
            "/namespaces/sib_parent/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
                "git_path": "nodes/",
            },
        )
        await client_with_service_setup.post("/namespaces/sib_parent.main")
        await client_with_service_setup.patch(
            "/namespaces/sib_parent.main/git",
            json={"parent_namespace": "sib_parent", "git_branch": "main"},
        )
        for suffix in ("feat1", "feat2"):
            with patch(
                "datajunction_server.api.branches.GitHubService",
            ) as mock_github_class:
                mock_github = MagicMock()
                mock_github.create_branch = AsyncMock(
                    return_value={
                        "ref": f"refs/heads/{suffix}",
                        "object": {"sha": "abc"},
                    },
                )
                mock_github_class.return_value = mock_github
                await client_with_service_setup.post(
                    "/namespaces/sib_parent/branches",
                    json={"branch_name": suffix},
                )

        # Listing from the branch itself, not the root.
        response = await client_with_service_setup.get(
            "/namespaces/sib_parent.main/branches",
        )
        assert response.status_code == HTTPStatus.OK
        assert [branch["namespace"] for branch in response.json()] == [
            "sib_parent.feat1",
            "sib_parent.feat2",
        ]

    @pytest.mark.asyncio
    async def test_list_branches_counts_invalid_nodes(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """invalid_node_count reflects nodes whose current revision is invalid."""
        await client_with_service_setup.post("/namespaces/inv_parent")
        await client_with_service_setup.patch(
            "/namespaces/inv_parent/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
                "git_path": "nodes/",
            },
        )
        await client_with_service_setup.post("/namespaces/inv_parent.main")
        await client_with_service_setup.patch(
            "/namespaces/inv_parent.main/git",
            json={"parent_namespace": "inv_parent", "git_branch": "main"},
        )
        # One valid source ...
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "inv_parent.main.src",
                "description": "Source table",
                "catalog": "default",
                "schema_": "public",
                "table": "src",
                "columns": [{"name": "id", "type": "int"}],
            },
        )
        assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)
        # ... and one invalid transform (references a nonexistent table, draft mode).
        response = await client_with_service_setup.post(
            "/nodes/transform/",
            json={
                "name": "inv_parent.main.bad",
                "description": "Invalid transform",
                "query": "SELECT x FROM inv_parent.main.does_not_exist",
                "mode": "draft",
            },
        )
        assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        response = await client_with_service_setup.get(
            "/namespaces/inv_parent/branches",
        )
        assert response.status_code == HTTPStatus.OK
        branches = {branch["namespace"]: branch for branch in response.json()}
        assert branches["inv_parent.main"]["num_nodes"] == 2
        assert branches["inv_parent.main"]["invalid_node_count"] == 1

    @pytest.mark.asyncio
    async def test_list_branches_excludes_deactivated(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Deactivated branch namespaces are not listed."""
        await client_with_service_setup.post("/namespaces/deact_parent")
        await client_with_service_setup.patch(
            "/namespaces/deact_parent/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
                "git_path": "nodes/",
            },
        )
        for suffix in ("main", "old"):
            await client_with_service_setup.post(f"/namespaces/deact_parent.{suffix}")
            await client_with_service_setup.patch(
                f"/namespaces/deact_parent.{suffix}/git",
                json={"parent_namespace": "deact_parent", "git_branch": suffix},
            )

        # Deactivate the 'old' branch (no nodes, so cascade is unnecessary).
        response = await client_with_service_setup.delete(
            "/namespaces/deact_parent.old/?cascade=false",
        )
        assert response.status_code == HTTPStatus.OK

        response = await client_with_service_setup.get(
            "/namespaces/deact_parent/branches",
        )
        assert response.status_code == HTTPStatus.OK
        assert [branch["namespace"] for branch in response.json()] == [
            "deact_parent.main",
        ]

    @pytest.mark.asyncio
    async def test_list_branches_prefix_boundary(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """
        A branch's node count must not absorb a sibling whose name shares a leading
        substring (e.g. 'main' must not swallow 'main2').
        """
        await client_with_service_setup.post("/namespaces/pfx_parent")
        await client_with_service_setup.patch(
            "/namespaces/pfx_parent/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
                "git_path": "nodes/",
            },
        )
        for suffix in ("main", "main2"):
            await client_with_service_setup.post(f"/namespaces/pfx_parent.{suffix}")
            await client_with_service_setup.patch(
                f"/namespaces/pfx_parent.{suffix}/git",
                json={"parent_namespace": "pfx_parent", "git_branch": suffix},
            )

        # One node under main, three under main2.
        for name in (
            "pfx_parent.main.a",
            "pfx_parent.main2.a",
            "pfx_parent.main2.b",
            "pfx_parent.main2.c",
        ):
            response = await client_with_service_setup.post(
                "/nodes/source/",
                json={
                    "name": name,
                    "description": "Source table",
                    "catalog": "default",
                    "schema_": "public",
                    "table": name.replace(".", "_"),
                    "columns": [{"name": "id", "type": "int"}],
                },
            )
            assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        response = await client_with_service_setup.get(
            "/namespaces/pfx_parent/branches",
        )
        assert response.status_code == HTTPStatus.OK
        assert {
            branch["namespace"]: branch["num_nodes"] for branch in response.json()
        } == {"pfx_parent.main": 1, "pfx_parent.main2": 3}

    @pytest.mark.asyncio
    async def test_delete_branch(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test deleting a branch namespace."""
        # Create parent and branch
        await client_with_service_setup.post("/namespaces/del_test.main")
        await client_with_service_setup.patch(
            "/namespaces/del_test.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/to-delete", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/del_test.main/branches",
                json={"branch_name": "to-delete"},
            )

        # Delete the branch without deleting git branch
        response = await client_with_service_setup.delete(
            "/namespaces/del_test.main/branches/del_test.to_delete",
        )
        assert response.status_code == HTTPStatus.OK
        assert (
            response.json()["message"]
            == "Branch namespace 'del_test.to_delete' deleted"
        )

        # Verify branch namespace is unlinked (not a child anymore)
        response = await client_with_service_setup.get(
            "/namespaces/del_test.main/branches",
        )
        assert response.json() == []

    @pytest.mark.asyncio
    async def test_delete_branch_with_git_branch(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test deleting a branch namespace along with its git branch."""
        # Create parent namespace with git config
        await client_with_service_setup.post("/namespaces/del_git.main")
        await client_with_service_setup.patch(
            "/namespaces/del_git.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/to-delete", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/del_git.main/branches",
                json={"branch_name": "to-delete"},
            )
            assert response.status_code == HTTPStatus.CREATED
            assert response.json()["branch"]["namespace"] == "del_git.to_delete"

        # Delete the branch with git branch deletion
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.delete_branch = AsyncMock(return_value=None)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.delete(
                "/namespaces/del_git.main/branches/del_git.to_delete"
                "?delete_git_branch=true",
            )
            print("response!!", response.json())
            assert response.status_code == HTTPStatus.OK
            assert response.json()["git_branch_deleted"] is True

            mock_github.delete_branch.assert_called_once_with(
                repo_path="myorg/myrepo",
                branch="to-delete",
            )

    @pytest.mark.asyncio
    async def test_delete_branch_not_a_child(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test deleting a namespace that isn't a child of the parent."""
        # Create two unrelated namespaces
        await client_with_service_setup.post("/namespaces/parent_a.main")
        await client_with_service_setup.post("/namespaces/other_ns")

        response = await client_with_service_setup.delete(
            "/namespaces/parent_a.main/branches/other_ns",
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            response.json()["message"]
            == "Namespace 'other_ns' is not a branch of 'parent_a.main'."
        )

    @pytest.mark.asyncio
    async def test_create_branch_empty_name(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating a branch with empty or whitespace-only name."""
        await client_with_service_setup.post("/namespaces/empty_name.main")
        await client_with_service_setup.patch(
            "/namespaces/empty_name.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Test with empty string
        response = await client_with_service_setup.post(
            "/namespaces/empty_name.main/branches",
            json={"branch_name": ""},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert response.json()["message"] == "Branch name cannot be empty."

        # Test with whitespace only
        response = await client_with_service_setup.post(
            "/namespaces/empty_name.main/branches",
            json={"branch_name": "   "},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert response.json()["message"] == "Branch name cannot be empty."

    @pytest.mark.asyncio
    async def test_create_branch_single_part_namespace(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating a branch from a single-part namespace (no dot)."""
        # Create a namespace without a dot in the name
        await client_with_service_setup.post("/namespaces/singlepart.main")
        await client_with_service_setup.patch(
            "/namespaces/singlepart.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/feature-branch",
                    "object": {"sha": "abc123"},
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/singlepart.main/branches",
                json={"branch_name": "feature-branch"},
            )
            assert response.status_code == HTTPStatus.CREATED
            data = response.json()
            # For single-part namespace "singlepart", branch becomes "singlepart.feature_branch"
            assert data["branch"]["namespace"] == "singlepart.feature_branch"
            assert data["branch"]["git_branch"] == "feature-branch"
            assert data["branch"]["parent_namespace"] == "singlepart.main"
            assert data["branch"]["github_repo_path"] == "myorg/myrepo"
            assert data["deployment_results"] == []

    @pytest.mark.asyncio
    async def test_delete_branch_skip_git_deletion(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test deleting a branch namespace without deleting the git branch."""
        # Create parent and branch
        await client_with_service_setup.post("/namespaces/skip_git.main")
        await client_with_service_setup.patch(
            "/namespaces/skip_git.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/keep-branch",
                    "object": {"sha": "abc"},
                },
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/skip_git.main/branches",
                json={"branch_name": "keep-branch"},
            )

        # Delete the branch with delete_git_branch=false
        response = await client_with_service_setup.delete(
            "/namespaces/skip_git.main/branches/skip_git.keep_branch"
            "?delete_git_branch=false",
        )
        assert response.status_code == HTTPStatus.OK
        data = response.json()
        assert data["message"] == "Branch namespace 'skip_git.keep_branch' deleted"
        # Git branch should NOT have been deleted
        assert data["git_branch_deleted"] is False

    @pytest.mark.asyncio
    async def test_delete_branch_with_nodes(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test deleting a branch namespace that contains nodes."""
        # Create parent namespace and branch
        await client_with_service_setup.post("/namespaces/with_nodes.main")
        await client_with_service_setup.patch(
            "/namespaces/with_nodes.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/has-nodes", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/with_nodes.main/branches",
                json={"branch_name": "has-nodes"},
            )

        # Create some nodes in the branch namespace
        await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "with_nodes.has_nodes.test_source",
                "description": "Test source in branch",
                "catalog": "default",
                "schema_": "test",
                "table": "test_table",
                "columns": [{"name": "id", "type": "int"}],
            },
        )
        await client_with_service_setup.post(
            "/nodes/transform/",
            json={
                "name": "with_nodes.has_nodes.test_transform",
                "description": "Test transform in branch",
                "query": "SELECT id FROM with_nodes.has_nodes.test_source",
            },
        )

        # Delete the branch (without git deletion to simplify)
        response = await client_with_service_setup.delete(
            "/namespaces/with_nodes.main/branches/with_nodes.has_nodes"
            "?delete_git_branch=false",
        )
        assert response.status_code == HTTPStatus.OK
        data = response.json()
        assert data["nodes_deleted"] == 2

        # Verify nodes are gone
        response = await client_with_service_setup.get(
            "/nodes/with_nodes.has_nodes.test_source/",
        )
        assert response.status_code == HTTPStatus.NOT_FOUND

    @pytest.mark.asyncio
    async def test_delete_branch_with_child_namespaces(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test deleting a branch namespace that has nested child namespaces."""
        # Create parent namespace and branch
        await client_with_service_setup.post("/namespaces/nested.main")
        await client_with_service_setup.patch(
            "/namespaces/nested.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/parent-branch",
                    "object": {"sha": "abc"},
                },
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/nested.main/branches",
                json={"branch_name": "parent-branch"},
            )

        # Create nested child namespaces under the branch
        await client_with_service_setup.post(
            "/namespaces/nested.parent_branch.child1",
        )
        await client_with_service_setup.post(
            "/namespaces/nested.parent_branch.child2",
        )

        # Verify child namespaces exist
        response = await client_with_service_setup.get(
            "/namespaces/nested.parent_branch.child1/",
        )
        assert response.status_code == HTTPStatus.OK

        # Delete the branch (without git deletion to simplify)
        response = await client_with_service_setup.delete(
            "/namespaces/nested.main/branches/nested.parent_branch"
            "?delete_git_branch=false",
        )
        assert response.status_code == HTTPStatus.OK

        # Verify nested child namespaces are also deleted
        response = await client_with_service_setup.get(
            "/namespaces/nested.parent_branch.child1/",
        )
        assert response.status_code == HTTPStatus.NOT_FOUND

        response = await client_with_service_setup.get(
            "/namespaces/nested.parent_branch.child2/",
        )
        assert response.status_code == HTTPStatus.NOT_FOUND

    @pytest.mark.asyncio
    async def test_delete_branch_with_parent_namespace_fk(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Deleting a branch that is referenced as parent_namespace by other namespaces
        must not raise a ForeignKeyViolation (fk_nodenamespace_parent)."""
        # Set up a git root namespace
        await client_with_service_setup.post("/namespaces/fktest.main")
        await client_with_service_setup.patch(
            "/namespaces/fktest.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/to-delete", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            # Create the branch we'll later delete
            await client_with_service_setup.post(
                "/namespaces/fktest.main/branches",
                json={"branch_name": "to-delete"},
            )

        # Create a second branch FROM the branch we're going to delete.
        # This sets parent_namespace = "fktest.to_delete" on the new namespace,
        # which is the exact condition that triggers the FK violation on delete.
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/child-branch",
                    "object": {"sha": "def"},
                },
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/fktest.to_delete/branches",
                json={"branch_name": "child-branch"},
            )

        # Deleting fktest.to_delete should succeed even though fktest.child_branch
        # (or the auto-created git-root placeholder) has parent_namespace pointing to it.
        response = await client_with_service_setup.delete(
            "/namespaces/fktest.main/branches/fktest.to_delete?delete_git_branch=false",
        )
        assert response.status_code == HTTPStatus.OK

    @pytest.mark.asyncio
    async def test_create_branch_git_fails_namespace_succeeds(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that namespace gets cleaned up when git branch creation fails."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_service_setup.post("/namespaces/cleanup_test.main")
        await client_with_service_setup.patch(
            "/namespaces/cleanup_test.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            # Mock git branch creation to fail
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                side_effect=GitHubServiceError(
                    "Git API error",
                    http_status_code=500,
                    github_status=500,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/cleanup_test.main/branches",
                json={"branch_name": "test-branch"},
            )

            # Should fail
            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                response.json()["message"]
                == "Failed to create git branch 'test-branch': Git API error"
            )

        # Verify namespace was cleaned up (should not exist)
        response = await client_with_service_setup.get(
            "/namespaces/cleanup_test.test_branch/",
        )
        assert response.status_code == HTTPStatus.NOT_FOUND

    @pytest.mark.asyncio
    async def test_create_branch_namespace_fails_git_succeeds(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that git branch gets cleaned up when namespace creation fails."""
        await client_with_service_setup.post("/namespaces/db_fail.main")
        await client_with_service_setup.patch(
            "/namespaces/db_fail.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with (
            patch(
                "datajunction_server.api.branches.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.api.branches.copy_nodes_to_namespace",
            ) as mock_copy,
        ):
            # Mock git branch creation to succeed
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/fail-branch",
                    "object": {"sha": "abc123"},
                },
            )
            mock_github.delete_branch = AsyncMock()
            mock_github_class.return_value = mock_github

            # Mock node copy to fail
            mock_copy.side_effect = Exception("Database error during copy")

            response = await client_with_service_setup.post(
                "/namespaces/db_fail.main/branches",
                json={"branch_name": "fail-branch"},
            )

            # Should fail
            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert response.json()["message"] == (
                "Failed to create namespace 'db_fail.fail_branch': Database error during copy"
            )

            # Verify git cleanup was called
            mock_github.delete_branch.assert_called_once_with(
                repo_path="myorg/myrepo",
                branch="fail-branch",
            )

    @pytest.mark.asyncio
    async def test_create_branch_both_operations_fail(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test handling when both git and namespace operations fail."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_service_setup.post("/namespaces/both_fail.main")
        await client_with_service_setup.patch(
            "/namespaces/both_fail.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with (
            patch(
                "datajunction_server.api.branches.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.api.branches.copy_nodes_to_namespace",
            ) as mock_copy,
        ):
            # Mock git to fail
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                side_effect=GitHubServiceError(
                    "Git error",
                    http_status_code=500,
                    github_status=500,
                ),
            )
            mock_github_class.return_value = mock_github

            # Mock namespace to fail
            mock_copy.side_effect = Exception("DB error")

            response = await client_with_service_setup.post(
                "/namespaces/both_fail.main/branches",
                json={"branch_name": "fail-both"},
            )

            # Should fail with error mentioning both
            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            message = response.json()["message"]
            assert (
                message
                == "Failed to create branch: Git error: Git error, Namespace error: DB error"
            )

    @pytest.mark.asyncio
    async def test_create_branch_cleanup_git_fails_gracefully(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that git cleanup failure is logged but doesn't crash."""
        await client_with_service_setup.post("/namespaces/git_cleanup.main")
        await client_with_service_setup.patch(
            "/namespaces/git_cleanup.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with (
            patch(
                "datajunction_server.api.branches.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.api.branches.copy_nodes_to_namespace",
            ) as mock_copy,
        ):
            # Mock git to succeed
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/test",
                    "object": {"sha": "abc"},
                },
            )
            # Mock git delete to fail during cleanup
            mock_github.delete_branch = AsyncMock(
                side_effect=Exception("Delete failed"),
            )
            mock_github_class.return_value = mock_github

            # Mock namespace copy to fail
            mock_copy.side_effect = Exception("Copy failed")

            response = await client_with_service_setup.post(
                "/namespaces/git_cleanup.main/branches",
                json={"branch_name": "test"},
            )

            # Should still return error, but cleanup failure is logged
            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            # Verify cleanup was attempted
            mock_github.delete_branch.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_branch_cleanup_namespace_fails_gracefully(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that namespace cleanup failure is logged but doesn't crash."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_service_setup.post("/namespaces/ns_cleanup.main")

        # Create some nodes in the parent namespace that will be copied into the
        # branch. They must be authored BEFORE configuring git — once the
        # namespace is a git repo owner, direct node creates are rejected. These
        # nodes get copied into the branch namespace, so when the branch-create
        # rollback fires, _cleanup_namespace_and_nodes has >=1 node to delete
        # (exercising the delete-loop body).
        await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "ns_cleanup.main.source1",
                "catalog": "public",
                "schema_": "test",
                "table": "foo",
                "columns": [{"name": "id", "type": "int"}],
            },
        )
        await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "ns_cleanup.main.source2",
                "catalog": "public",
                "schema_": "test",
                "table": "bar",
                "columns": [{"name": "id", "type": "int"}],
            },
        )

        await client_with_service_setup.patch(
            "/namespaces/ns_cleanup.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with (
            patch(
                "datajunction_server.api.branches.GitHubService",
            ) as mock_github_class,
            # patch(
            #     "datajunction_server.api.branches._cleanup_namespace_and_nodes",
            # ) as mock_cleanup,
        ):
            # Mock git to fail
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                side_effect=GitHubServiceError(
                    "Git failed",
                    http_status_code=500,
                    github_status=500,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/ns_cleanup.main/branches",
                json={"branch_name": "test"},
            )

            # Should still return original error (git failure), not cleanup error
            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                response.json()["message"]
                == "Failed to create git branch 'test': Git failed"
            )

            # Verify cleanup was attempted
            # mock_cleanup.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_branch_with_partitioned_columns_in_cube(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that branch creation correctly handles cubes with partitioned columns.

        This is a regression test for a bug where the orchestrator's cube creation
        would trigger autoflush when creating partitions, causing NOT NULL constraint
        violations on node_revision_id during branch creation.

        The bug occurred in _create_cube_node_revision_from_validation_data when:
        1. Creating Column objects for cube elements
        2. Creating Partition objects with column relationships
        3. Adding partitions to session (which cascades to add columns)
        4. Calling get_node_namespace() which triggers autoflush
        5. Columns try to insert before NodeRevision has an ID
        """
        # Create git root namespace
        await client_with_service_setup.post("/namespaces/analytics")
        await client_with_service_setup.patch(
            "/namespaces/analytics/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
            },
        )

        # Create main branch namespace
        await client_with_service_setup.post("/namespaces/analytics.main")
        await client_with_service_setup.patch(
            "/namespaces/analytics.main/git",
            json={
                "parent_namespace": "analytics",
                "git_branch": "main",
            },
        )

        # Create a source table for dates (required by date dimension)
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "default.dates",
                "description": "Dates table",
                "catalog": "default",
                "schema_": "public",
                "table": "dates",
                "columns": [
                    {"name": "dateint", "type": "int"},
                    {"name": "month", "type": "int"},
                    {"name": "year", "type": "int"},
                ],
            },
        )
        assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        # Create a source table for events with event_date
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "analytics.main.events",
                "description": "Events table",
                "catalog": "default",
                "schema_": "public",
                "table": "events",
                "columns": [
                    {"name": "event_id", "type": "int"},
                    {"name": "event_date", "type": "int"},
                    {"name": "event_type", "type": "string"},
                ],
            },
        )
        assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        # Create a dimension with a date column
        response = await client_with_service_setup.post(
            "/nodes/dimension/",
            json={
                "name": "analytics.main.date_dim",
                "description": "Date dimension",
                "query": "SELECT CAST(dateint AS INT) AS dateint FROM default.dates",
                "primary_key": ["dateint"],
            },
        )
        assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        # Link events to date dimension
        response = await client_with_service_setup.post(
            "/nodes/analytics.main.events/link",
            json={
                "dimension_node": "analytics.main.date_dim",
                "join_type": "left",
                "join_on": "analytics.main.events.event_date = analytics.main.date_dim.dateint",
            },
        )
        assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        # Create a metric on events
        response = await client_with_service_setup.post(
            "/nodes/metric/",
            json={
                "name": "analytics.main.event_count",
                "description": "Count of events",
                "query": "SELECT COUNT(*) FROM analytics.main.events",
            },
        )
        assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

        # Create a cube (without partition - will be added separately)
        response = await client_with_service_setup.post(
            "/nodes/cube/",
            json={
                "name": "analytics.main.events_cube",
                "description": "Events cube with partitioned date dimension",
                "metrics": ["analytics.main.event_count"],
                "dimensions": ["analytics.main.date_dim.dateint"],
            },
        )
        assert response.status_code == HTTPStatus.CREATED

        # Add partition to the cube's date dimension column
        # This exercises the code path where partitions are created in the orchestrator
        response = await client_with_service_setup.post(
            "/nodes/analytics.main.events_cube/columns/analytics.main.date_dim.dateint/partition",
            json={
                "type_": "temporal",
                "granularity": "day",
                "format": "yyyyMMdd",
            },
        )
        assert response.status_code == HTTPStatus.CREATED

        # Verify the cube was created with partition
        response = await client_with_service_setup.get(
            "/nodes/analytics.main.events_cube/",
        )
        assert response.status_code == HTTPStatus.OK
        cube_data = response.json()
        date_col = next(
            c
            for c in cube_data["columns"]
            if c["name"] == "analytics.main.date_dim.dateint"
        )
        assert date_col["partition"] is not None
        assert date_col["partition"]["type_"] == "temporal"
        assert date_col["partition"]["granularity"] == "day"
        assert date_col["partition"]["format"] == "yyyyMMdd"

        # Mock GitHub service for branch creation
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/feature-partition",
                    "object": {"sha": "abc123"},
                },
            )
            mock_github_class.return_value = mock_github

            # Create branch - this triggers cube copying through the orchestrator
            # Previously this would fail with node_revision_id NOT NULL error
            response = await client_with_service_setup.post(
                "/namespaces/analytics/branches",
                json={"branch_name": "feature-partition"},
            )

            # Should succeed now with the no_autoflush fix in orchestrator
            assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK)

            data = response.json()
            assert data["branch"]["namespace"] == "analytics.feature_partition"
            assert data["branch"]["git_branch"] == "feature-partition"

        # Verify the copied cube in the new branch has the partition preserved
        response = await client_with_service_setup.get(
            "/nodes/analytics.feature_partition.events_cube/",
        )
        assert response.status_code == HTTPStatus.OK
        copied_cube_data = response.json()

        # Check that partition was properly copied in the cube
        copied_date_col = next(
            c
            for c in copied_cube_data["columns"]
            if c["name"] == "analytics.feature_partition.date_dim.dateint"
        )
        assert copied_date_col["partition"] is not None
        assert copied_date_col["partition"]["type_"] == "temporal"
        assert copied_date_col["partition"]["granularity"] == "day"
        assert copied_date_col["partition"]["format"] == "yyyyMMdd"


class TestGitSync:
    """Tests for git sync endpoints."""

    @pytest.mark.asyncio
    async def test_sync_node_no_git_config(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing a node when namespace has no git config."""
        response = await client_with_roads.post(
            "/nodes/default.repair_orders/sync-to-git",
            json={},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            response.json()["message"]
            == "Namespace 'default' does not have git configured. Set github_repo_path"
            " on this namespace or a parent namespace."
        )

    @pytest.mark.asyncio
    async def test_sync_node_success(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test successfully syncing a node to git."""
        # Configure git for the namespace
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "definitions",
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            # File doesn't exist yet
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(return_value=None)
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "abc123def456",
                        "html_url": "https://github.com/myorg/myrepo/commit/abc123",
                    },
                    "content": {"sha": "file-sha-123"},
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={"commit_message": "Update repair_orders"},
            )

            assert response.status_code == HTTPStatus.OK

            data = response.json()
            assert data["node_name"] == "default.repair_orders"
            assert data["commit_sha"] == "abc123def456"
            assert "repair_orders" in data["file_path"]
            assert data["created"] is True

    @pytest.mark.asyncio
    async def test_sync_node_update_existing(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing a node that already exists in git."""
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            # File exists
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(
                return_value={
                    "sha": "existing-sha-123",
                    "content": "b2xkIGNvbnRlbnQ=",  # base64 "old content"
                },
            )
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "newcommit123",
                        "html_url": "https://github.com/myorg/myrepo/commit/new",
                    },
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["created"] is False

            # Verify SHA was passed for update
            call_kwargs = mock_github.commit_file.call_args.kwargs
            assert call_kwargs["sha"] == "existing-sha-123"

    @pytest.mark.asyncio
    async def test_sync_node_preserves_comments_from_existing(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test that syncing decodes base64 content and passes it for comment preservation."""
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Existing YAML with a comment
        existing_yaml_with_comment = (
            "# Important comment\nname: old_name\nquery: SELECT 1"
        )

        encoded_content = base64.b64encode(
            existing_yaml_with_comment.encode("utf-8"),
        ).decode("utf-8")

        with (
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.api.git_sync.node_spec_to_yaml",
            ) as mock_node_spec_to_yaml,
        ):
            mock_github = MagicMock()
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(
                return_value={
                    "sha": "existing-sha-456",
                    "content": encoded_content,
                },
            )
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "newcommit456",
                        "html_url": "https://github.com/myorg/myrepo/commit/new2",
                    },
                },
            )
            mock_github_class.return_value = mock_github
            mock_node_spec_to_yaml.return_value = "updated: yaml"

            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK

            # Verify node_spec_to_yaml was called with the decoded existing YAML
            assert mock_node_spec_to_yaml.called
            call_args = mock_node_spec_to_yaml.call_args
            # Second argument should be existing_yaml
            assert call_args.kwargs["existing_yaml"] == existing_yaml_with_comment

    @pytest.mark.asyncio
    async def test_sync_node_nonexistent(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing a non-existent node."""
        response = await client_with_roads.post(
            "/nodes/default.nonexistent_node_xyz/sync-to-git",
            json={},
        )
        assert response.status_code == HTTPStatus.NOT_FOUND
        assert "does not exist" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_sync_node_no_git_branch(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing a node when namespace has repo but no git_branch."""
        # Configure git with repo but no branch
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                # No git_branch
            },
        )

        response = await client_with_roads.post(
            "/nodes/default.repair_orders/sync-to-git",
            json={},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            response.json()["message"]
            == "Namespace 'default' does not have a git branch configured."
        )

    @pytest.mark.asyncio
    async def test_sync_node_with_query(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing a transform node (which has a query) to git."""
        # Configure git for the namespace
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(return_value=None)
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "abc123def456",
                        "html_url": "https://github.com/myorg/myrepo/commit/abc123",
                    },
                },
            )
            mock_github_class.return_value = mock_github

            # Sync a transform node (has query) - uses repair_orders_fact from roads example
            response = await client_with_roads.post(
                "/nodes/default.repair_orders_fact/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["node_name"] == "default.repair_orders_fact"

    @pytest.mark.asyncio
    async def test_sync_node_github_error(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test handling GitHubServiceError when syncing a node."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(return_value=None)
            mock_github.commit_file = AsyncMock(
                side_effect=GitHubServiceError(
                    "Rate limit exceeded",
                    http_status_code=500,
                    github_status=403,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                "Failed to sync to git: Rate limit exceeded"
                in response.json()["message"]
            )

    @pytest.mark.asyncio
    async def test_sync_namespace_success(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing an entire namespace to git."""
        # Configure git for the namespace
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "defs",
            },
        )

        with (
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
        ):
            mock_github = MagicMock()
            # Mock download_archive to return empty tarball
            mock_github.download_archive = AsyncMock(
                return_value=create_mock_tarball({}),
            )
            # Namespace sync uses commit_files (batch) not commit_file (single)
            mock_github.commit_files = AsyncMock(
                return_value={
                    "sha": "abc123",
                    "html_url": "https://github.com/myorg/myrepo/commit/abc",
                },
            )
            mock_github_class.return_value = mock_github
            mock_fetch_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/namespaces/default/sync-to-git",
                json={"commit_message": "Sync all default nodes"},
            )

            assert response.status_code == HTTPStatus.OK

            data = response.json()
            assert data["namespace"] == "default"
            assert data["files_synced"] > 0
            assert len(data["results"]) > 0

    @pytest.mark.asyncio
    async def test_sync_namespace_preserves_comments_from_existing(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test that namespace sync reads existing YAML from archive for comment preservation."""
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Existing YAML with comments - we'll put some files in the mock tarball
        # The namespace "default" should have nodes like "default.repair_orders"
        existing_yaml = "# File comment\nname: old_value\nquery: SELECT 1"

        with (
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_commit_github_class,
            patch(
                "datajunction_server.internal.git.yaml_export.node_spec_to_yaml",
            ) as mock_node_spec_to_yaml,
        ):
            mock_github = MagicMock()
            mock_github.download_archive = AsyncMock(
                return_value=create_mock_tarball(
                    {
                        "repair_orders.yaml": existing_yaml,
                    },
                ),
            )
            mock_github.commit_files = AsyncMock(
                return_value={
                    "sha": "batch-commit-789",
                    "html_url": "https://github.com/myorg/myrepo/commit/batch",
                },
            )
            mock_fetch_github_class.return_value = mock_github
            mock_commit_github_class.return_value = mock_github
            mock_node_spec_to_yaml.return_value = "updated: yaml content"

            response = await client_with_roads.post(
                "/namespaces/default/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK

            # Verify node_spec_to_yaml was called with decoded existing_yaml
            assert mock_node_spec_to_yaml.called
            # Check that at least one call had existing_yaml parameter
            calls_with_existing = [
                call
                for call in mock_node_spec_to_yaml.call_args_list
                if call.kwargs.get("existing_yaml") == existing_yaml
            ]
            assert len(calls_with_existing) > 0, (
                "Expected at least one call with decoded existing_yaml"
            )

    @pytest.mark.asyncio
    async def test_sync_namespace_no_changes(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that namespace sync skips commit when no files have changed.

        Uses a transform node to exercise the AST-based query comparison logic
        from NodeSpec.__eq__ - queries with different formatting but same
        semantics should be detected as equivalent.
        """
        client = client_with_service_setup

        # Create a namespace with a transform node. Nodes are authored via the
        # node API BEFORE configuring the namespace as a git repo owner —
        # once github_repo_path is set (with no parent_namespace) the namespace
        # becomes a read-only git root and direct node creates are rejected.
        await client.post("/namespaces/sync_test")

        # Create source for the transform to reference
        await client.post(
            "/nodes/source/",
            json={
                "name": "sync_test.orders_source",
                "description": "Orders source",
                "catalog": "default",
                "schema_": "public",
                "table": "orders",
                "columns": [
                    {"name": "order_id", "type": "int"},
                    {"name": "amount", "type": "float"},
                ],
            },
        )

        # Create a transform node
        await client.post(
            "/nodes/transform/",
            json={
                "name": "sync_test.orders_fact",
                "description": "Orders fact transform",
                "query": "SELECT order_id, amount FROM sync_test.orders_source",
            },
        )

        # Now configure git — this makes sync_test a git repo owner.
        await client.patch(
            "/namespaces/sync_test/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with (
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_commit_github_class,
        ):
            mock_github = MagicMock()

            # Existing YAML with slightly different query formatting
            # (extra whitespace) - should still match via AST comparison
            existing_transform_yaml = """name: ${prefix}orders_fact
node_type: transform
owners:
  - dj
display_name: Orders Fact
description: Orders fact transform
mode: published
query: |
  SELECT
    order_id,
    amount
  FROM ${prefix}orders_source
"""
            existing_source_yaml = """name: ${prefix}orders_source
node_type: source
owners:
  - dj
display_name: default.public.orders
description: Orders source
catalog: default
schema: public
table: orders
mode: published
columns:
  - name: order_id
    type: int
    display_name: Order Id
  - name: amount
    type: float
    display_name: Amount
"""
            mock_github.download_archive = AsyncMock(
                return_value=create_mock_tarball(
                    {
                        "orders_fact.yaml": existing_transform_yaml,
                        "orders_source.yaml": existing_source_yaml,
                    },
                ),
            )
            mock_github.commit_files = AsyncMock(
                return_value={
                    "sha": "abc123",
                    "html_url": "https://github.com/myorg/myrepo/commit/abc123",
                },
            )
            mock_fetch_github_class.return_value = mock_github
            mock_commit_github_class.return_value = mock_github

            response = await client.post(
                "/namespaces/sync_test/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK

            data = response.json()
            assert data["namespace"] == "sync_test"
            assert data["files_synced"] == 0
            assert data["commit_sha"] is None
            assert data["commit_url"] is None
            assert data["results"] == []

            # Verify commit_files was NOT called since no changes
            assert not mock_github.commit_files.called

    @pytest.mark.asyncio
    async def test_sync_namespace_deletes_orphan_yamls(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """A YAML in the git tree with no matching active node is deleted in the sync commit.

        Simulates: user deactivates a node in a branch, then clicks "Sync to Git" —
        the orphan YAML for the deactivated node must be removed from the branch.
        """
        client = client_with_service_setup

        await client.post("/namespaces/orphan_test")

        # Author the node before configuring git — a git repo owner rejects
        # direct node creates (they must be deployed from git).
        await client.post(
            "/nodes/source/",
            json={
                "name": "orphan_test.kept_source",
                "description": "Kept source",
                "catalog": "default",
                "schema_": "public",
                "table": "kept",
                "columns": [{"name": "id", "type": "int"}],
            },
        )

        await client.patch(
            "/namespaces/orphan_test/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # YAML for "kept_source" plus an orphan for a node that no longer exists.
        # dj.yaml should be preserved (filtered out of orphan candidates).
        orphan_yaml = (
            "name: ${prefix}removed_node\n"
            "node_type: source\n"
            "catalog: default\n"
            "schema: public\n"
            "table: removed\n"
            "columns:\n"
            "  - name: id\n"
            "    type: int\n"
        )
        kept_yaml = (
            "name: ${prefix}kept_source\n"
            "node_type: source\n"
            "catalog: default\n"
            "schema: public\n"
            "table: kept\n"
            "columns:\n"
            "  - name: id\n"
            "    type: int\n"
        )

        with (
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_commit_github_class,
        ):
            mock_github = MagicMock()
            mock_github.download_archive = AsyncMock(
                return_value=create_mock_tarball(
                    {
                        "kept_source.yaml": kept_yaml,
                        "removed_node.yaml": orphan_yaml,
                        "dj.yaml": "name: dj-project\n",
                    },
                ),
            )
            mock_github.commit_files = AsyncMock(
                return_value={
                    "sha": "del-commit-1",
                    "html_url": "https://github.com/myorg/myrepo/commit/del-commit-1",
                },
            )
            mock_fetch_github_class.return_value = mock_github
            mock_commit_github_class.return_value = mock_github

            response = await client.post(
                "/namespaces/orphan_test/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["files_deleted"] == 1
            assert data["deleted_paths"] == ["removed_node.yaml"]
            assert data["commit_sha"] == "del-commit-1"

            assert mock_github.commit_files.called
            call_kwargs = mock_github.commit_files.call_args.kwargs
            assert call_kwargs["deletions"] == ["removed_node.yaml"]

    @pytest.mark.asyncio
    async def test_sync_namespace_only_deletions(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """When the namespace has no remaining nodes but orphan YAMLs exist, the sync
        still commits the deletions (rather than erroring with "no nodes to sync")."""
        client = client_with_service_setup

        await client.post("/namespaces/only_del")
        await client.patch(
            "/namespaces/only_del/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with (
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_commit_github_class,
        ):
            mock_github = MagicMock()
            mock_github.download_archive = AsyncMock(
                return_value=create_mock_tarball(
                    {
                        "gone.yaml": "name: ${prefix}gone\n",
                    },
                ),
            )
            mock_github.commit_files = AsyncMock(
                return_value={
                    "sha": "del-only-1",
                    "html_url": "https://github.com/myorg/myrepo/commit/del-only-1",
                },
            )
            mock_fetch_github_class.return_value = mock_github
            mock_commit_github_class.return_value = mock_github

            response = await client.post(
                "/namespaces/only_del/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["files_synced"] == 0
            assert data["files_deleted"] == 1
            assert data["deleted_paths"] == ["gone.yaml"]
            assert data["commit_sha"] == "del-only-1"

            call_kwargs = mock_github.commit_files.call_args.kwargs
            assert call_kwargs["files"] == []
            assert call_kwargs["deletions"] == ["gone.yaml"]

    @pytest.mark.asyncio
    async def test_sync_node_file_doesnt_exist_yet(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing a node when the YAML file doesn't exist in Git yet (covers exception handler)."""
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            # Simulate file not existing by raising exception
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(side_effect=Exception("File not found"))
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "newcommit789",
                        "html_url": "https://github.com/myorg/myrepo/commit/new3",
                    },
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK
            # Verify commit_file was called (file created)
            assert mock_github.commit_file.called
            # Verify sha=None was passed (new file)
            call_kwargs = mock_github.commit_file.call_args.kwargs
            assert call_kwargs.get("sha") is None

    @pytest.mark.asyncio
    async def test_sync_node_with_existing_file_real_decode(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test syncing with real base64 decoding (no mocking of node_spec_to_yaml)."""
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create realistic existing YAML for a transform node
        existing_yaml = """name: default.repair_orders
query: SELECT 1
node_type: transform
mode: published
"""
        encoded_content = base64.b64encode(existing_yaml.encode("utf-8")).decode(
            "utf-8",
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            # Return existing file with base64 content
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(
                return_value={
                    "sha": "existing-file-sha",
                    "content": encoded_content,
                },
            )
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "updated-commit",
                        "html_url": "https://github.com/myorg/myrepo/commit/upd",
                    },
                },
            )
            mock_github_class.return_value = mock_github

            # Don't mock node_spec_to_yaml - let it run for real
            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK
            # Verify the file was updated (sha was passed)
            assert mock_github.commit_file.called
            call_kwargs = mock_github.commit_file.call_args.kwargs
            assert call_kwargs["sha"] == "existing-file-sha"

    @pytest.mark.asyncio
    async def test_sync_cube_preserves_metrics_dimensions_order(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test that syncing a cube preserves the order of metrics and dimensions from existing YAML."""
        # First, create a cube to sync
        cube_response = await client_with_roads.post(
            "/nodes/cube/",
            json={
                "name": "default.test_order_cube",
                "description": "Test cube for order preservation",
                "mode": "published",
                "metrics": [
                    "default.num_repair_orders",
                    "default.avg_repair_price",
                    "default.total_repair_cost",
                ],
                "dimensions": [
                    "default.hard_hat.country",
                    "default.dispatcher.company_name",
                    "default.hard_hat.city",
                ],
            },
        )
        assert cube_response.status_code in (HTTPStatus.OK, HTTPStatus.CREATED)

        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Existing cube YAML with metrics and dimensions in a DIFFERENT order
        # This simulates what would be in git already
        existing_cube_yaml = """node_type: cube
name: ${prefix}test_order_cube
description: Test cube for order preservation
metrics:
  - ${prefix}total_repair_cost
  - ${prefix}num_repair_orders
  - ${prefix}avg_repair_price
dimensions:
  - ${prefix}hard_hat.city
  - ${prefix}dispatcher.company_name
  - ${prefix}hard_hat.country
"""

        encoded_content = base64.b64encode(
            existing_cube_yaml.encode("utf-8"),
        ).decode("utf-8")

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(
                return_value={
                    "sha": "existing-cube-sha",
                    "content": encoded_content,
                },
            )
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "newcubesha",
                        "html_url": "https://github.com/myorg/myrepo/commit/cube1",
                    },
                },
            )
            mock_github_class.return_value = mock_github

            # Sync the cube
            response = await client_with_roads.post(
                "/nodes/default.test_order_cube/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK

            # Verify the YAML content passed to commit_file preserved order from existing YAML
            assert mock_github.commit_file.called
            committed_yaml = mock_github.commit_file.call_args.kwargs["content"]

            # Parse the committed YAML to check order
            from ruamel.yaml import YAML

            yaml = YAML()
            committed_data = yaml.load(committed_yaml)

            # The order should be preserved from the existing YAML, NOT from the database order
            assert "metrics" in committed_data
            assert "dimensions" in committed_data

            # Expected order is from existing_cube_yaml, not from the POST request
            expected_metrics_order = [
                "${prefix}total_repair_cost",
                "${prefix}num_repair_orders",
                "${prefix}avg_repair_price",
            ]
            expected_dimensions_order = [
                "${prefix}hard_hat.city",
                "${prefix}dispatcher.company_name",
                "${prefix}hard_hat.country",
            ]

            assert committed_data["metrics"] == expected_metrics_order, (
                f"Expected {expected_metrics_order}, got {committed_data['metrics']}"
            )
            assert committed_data["dimensions"] == expected_dimensions_order, (
                f"Expected {expected_dimensions_order}, got {committed_data['dimensions']}"
            )

    @pytest.mark.asyncio
    async def test_sync_namespace_empty(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Syncing an empty namespace with an empty git tree is a no-op."""
        await client_with_service_setup.post("/namespaces/empty_sync_ns")
        await client_with_service_setup.patch(
            "/namespaces/empty_sync_ns/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.internal.git.yaml_export.GitHubService",
        ) as mock_fetch_github_class:
            mock_github = MagicMock()
            mock_github.download_archive = AsyncMock(
                return_value=create_mock_tarball({}),
            )
            mock_fetch_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/empty_sync_ns/sync-to-git",
                json={},
            )
            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["files_synced"] == 0
            assert data["files_deleted"] == 0
            assert data["commit_sha"] is None

    @pytest.mark.asyncio
    async def test_sync_namespace_no_git_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test syncing namespace when no git config is set."""
        await client_with_service_setup.post("/namespaces/no_git_ns")

        response = await client_with_service_setup.post(
            "/namespaces/no_git_ns/sync-to-git",
            json={},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            response.json()["message"]
            == "Namespace 'no_git_ns' does not have git configured. "
            "Set github_repo_path on this namespace or a parent namespace."
        )

    @pytest.mark.asyncio
    async def test_sync_namespace_no_git_branch(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test syncing namespace when repo is set but branch is not."""
        await client_with_service_setup.post("/namespaces/no_branch_ns")
        await client_with_service_setup.patch(
            "/namespaces/no_branch_ns/git",
            json={
                "github_repo_path": "myorg/myrepo",
                # No git_branch
            },
        )

        response = await client_with_service_setup.post(
            "/namespaces/no_branch_ns/sync-to-git",
            json={},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            response.json()["message"]
            == "Namespace 'no_branch_ns' does not have a git branch configured."
        )

    @pytest.mark.asyncio
    async def test_sync_namespace_github_error(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test handling GitHubServiceError when syncing namespace."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with (
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
        ):
            mock_github = MagicMock()
            # Mock download_archive to return empty tarball
            mock_github.download_archive = AsyncMock(
                return_value=create_mock_tarball({}),
            )
            mock_github.commit_files = AsyncMock(
                side_effect=GitHubServiceError(
                    "Repository not found",
                    http_status_code=500,
                    github_status=404,
                ),
            )
            mock_github_class.return_value = mock_github
            mock_fetch_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/namespaces/default/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                "Failed to sync to git: Repository not found"
                in response.json()["message"]
            )

    @pytest.mark.asyncio
    async def test_sync_namespace_missing_branch_fails_loudly(
        self,
        client_with_roads: AsyncClient,
    ):
        """Syncing to a branch that no longer exists must abort with a clear error.

        Previously the baseline fetch swallowed the 404 and treated the branch as
        empty, so the sync would silently proceed against a wrong view.
        """
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_roads.patch(
            "/namespaces/default/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "ghost-branch"},
        )

        with (
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
        ):
            mock_github = MagicMock()
            # The branch no longer exists on the remote -> archive download 404s.
            mock_github.download_archive = AsyncMock(
                side_effect=GitHubServiceError(
                    "GitHub download tarball failed: Not Found",
                    http_status_code=502,
                    github_status=404,
                ),
            )
            mock_github.commit_files = AsyncMock()
            mock_github_class.return_value = mock_github
            mock_fetch_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/namespaces/default/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                "Branch 'ghost-branch' does not exist in 'myorg/myrepo'"
                in response.json()["message"]
            )
            # Crucially, we never attempted to commit against the wrong baseline.
            mock_github.commit_files.assert_not_called()

    @pytest.mark.asyncio
    async def test_sync_namespace_unreadable_baseline_fails_loudly(
        self,
        client_with_roads: AsyncClient,
    ):
        """A non-404 failure reading the baseline must also abort, not commit blind."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_roads.patch(
            "/namespaces/default/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        with (
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.internal.git.yaml_export.GitHubService",
            ) as mock_fetch_github_class,
        ):
            mock_github = MagicMock()
            mock_github.download_archive = AsyncMock(
                side_effect=GitHubServiceError(
                    "GitHub download tarball failed: Server Error",
                    http_status_code=502,
                    github_status=500,
                ),
            )
            mock_github.commit_files = AsyncMock()
            mock_github_class.return_value = mock_github
            mock_fetch_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/namespaces/default/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                "Could not read the current state of branch 'main'"
                in response.json()["message"]
            )
            mock_github.commit_files.assert_not_called()

    @pytest.mark.asyncio
    async def test_sync_node_missing_branch_fails_loudly(
        self,
        client_with_roads: AsyncClient,
    ):
        """Syncing a node to a branch that no longer exists aborts with a clear error."""
        await client_with_roads.patch(
            "/namespaces/default/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "ghost-branch"},
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.branch_exists = AsyncMock(return_value=False)  # branch is gone
            mock_github.commit_file = AsyncMock()
            mock_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                "Branch 'ghost-branch' does not exist in 'myorg/myrepo'"
                in response.json()["message"]
            )
            mock_github.commit_file.assert_not_called()


class TestPullRequest:
    """Tests for pull request creation endpoint."""

    @pytest.mark.asyncio
    async def test_create_pr_not_branch_namespace(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating PR from non-branch namespace."""
        await client_with_service_setup.post("/namespaces/not_branch_ns")
        await client_with_service_setup.patch(
            "/namespaces/not_branch_ns/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        response = await client_with_service_setup.post(
            "/namespaces/not_branch_ns/pull-request",
            json={"title": "My PR"},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert response.json()["message"] == (
            "Namespace 'not_branch_ns' is not a branch namespace. Only branch namespaces "
            "(with parent_namespace) can create PRs."
        )

    @pytest.mark.asyncio
    async def test_create_pr_success(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test successfully creating a pull request."""
        # Create parent namespace with git config
        await client_with_service_setup.post("/namespaces/pr_parent.main")
        await client_with_service_setup.patch(
            "/namespaces/pr_parent.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create branch namespace
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/feature-pr", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/pr_parent.main/branches",
                json={"branch_name": "feature-pr"},
            )

        # Create PR from branch
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(return_value=None)
            mock_github.create_pull_request = AsyncMock(
                return_value={
                    "number": 42,
                    "html_url": "https://github.com/myorg/myrepo/pull/42",
                    "title": "My Feature",
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/pr_parent.feature_pr/pull-request",
                json={
                    "title": "My Feature",
                    "body": "This PR adds my feature",
                },
            )

            assert response.status_code == HTTPStatus.OK

            data = response.json()
            assert data["pr_number"] == 42
            assert data["pr_url"] == "https://github.com/myorg/myrepo/pull/42"
            assert data["head_branch"] == "feature-pr"
            assert data["base_branch"] == "main"

    @pytest.mark.asyncio
    async def test_create_pr_already_exists(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating PR when one already exists."""
        # Create parent and branch namespaces
        await client_with_service_setup.post("/namespaces/pr_exists.main")
        await client_with_service_setup.patch(
            "/namespaces/pr_exists.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/existing-pr",
                    "object": {"sha": "abc"},
                },
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/pr_exists.main/branches",
                json={"branch_name": "existing-pr"},
            )

        # PR already exists
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(
                return_value={
                    "number": 99,
                    "html_url": "https://github.com/myorg/myrepo/pull/99",
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/pr_exists.existing_pr/pull-request",
                json={"title": "Should return existing PR"},
            )

            assert response.status_code == HTTPStatus.OK

            data = response.json()
            # Should return the existing PR
            assert data["pr_number"] == 99

            # create_pull_request should NOT have been called
            mock_github.create_pull_request.assert_not_called()

    @pytest.mark.asyncio
    async def test_create_pr_parent_is_git_root(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating PR when parent is a git root with default_branch."""
        # Create git root with default_branch
        await client_with_service_setup.post("/namespaces/pr_gitroot")
        await client_with_service_setup.patch(
            "/namespaces/pr_gitroot/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
            },
        )

        # Create main branch namespace
        await client_with_service_setup.post("/namespaces/pr_gitroot.main")
        await client_with_service_setup.patch(
            "/namespaces/pr_gitroot.main/git",
            json={
                "parent_namespace": "pr_gitroot",
                "git_branch": "main",
            },
        )

        # Create feature branch namespace with git root as parent
        await client_with_service_setup.post("/namespaces/pr_gitroot.feature")
        await client_with_service_setup.patch(
            "/namespaces/pr_gitroot.feature/git",
            json={
                "parent_namespace": "pr_gitroot",
                "git_branch": "feature",
            },
        )

        # Mock GitHub service
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(return_value=None)
            mock_github.create_pull_request = AsyncMock(
                return_value={
                    "number": 42,
                    "html_url": "https://github.com/myorg/myrepo/pull/42",
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/pr_gitroot.feature/pull-request",
                json={"title": "My PR", "body": "Test PR"},
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["pr_number"] == 42
            assert data["head_branch"] == "feature"
            assert data["base_branch"] == "main"  # Targets default_branch

            # Verify PR was created targeting main branch
            mock_github.create_pull_request.assert_called_once()
            call_args = mock_github.create_pull_request.call_args[1]
            assert call_args["base"] == "main"
            assert call_args["head"] == "feature"

    @pytest.mark.asyncio
    async def test_create_pr_no_git_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test creating PR when branch namespace has no git configured."""
        # Create parent namespace
        await client_with_service_setup.post("/namespaces/pr_noconfig.main")
        await client_with_service_setup.patch(
            "/namespaces/pr_noconfig.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create branch namespace with parent but NO git config (no repo/branch)
        await client_with_service_setup.post("/namespaces/pr_noconfig.feature")
        await client_with_service_setup.patch(
            "/namespaces/pr_noconfig.feature/git",
            json={
                "parent_namespace": "pr_noconfig.main",
                # No github_repo_path or git_branch
            },
        )

        response = await client_with_service_setup.post(
            "/namespaces/pr_noconfig.feature/pull-request",
            json={"title": "My PR"},
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            response.json()["message"]
            == "Namespace 'pr_noconfig.feature' does not have git configured. Set "
            "github_repo_path and git_branch on this namespace or a parent."
        )

    @pytest.mark.asyncio
    async def test_create_pr_github_error(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test handling GitHubServiceError when creating PR."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        # Create parent namespace
        await client_with_service_setup.post("/namespaces/pr_error.main")
        await client_with_service_setup.patch(
            "/namespaces/pr_error.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create branch namespace
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/error-pr", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/pr_error.main/branches",
                json={"branch_name": "error-pr"},
            )

        # Create PR with GitHub error
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(return_value=None)
            mock_github.create_pull_request = AsyncMock(
                side_effect=GitHubServiceError(
                    "Validation failed: head and base must be different",
                    http_status_code=500,
                    github_status=422,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/pr_error.error_pr/pull-request",
                json={"title": "My PR"},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                response.json()["message"]
                == "Validation failed: head and base must be different"
            )

    @pytest.mark.asyncio
    async def test_find_nodes_with_git_info(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test finding nodes with git_info via both REST and GraphQL."""
        # Create namespace and author the node BEFORE configuring git —
        # once configured as a git repo owner the namespace is read-only for
        # direct node creates.
        await client_with_service_setup.post("/namespaces/gql_test.main")

        # Create a transform node in this namespace
        await client_with_service_setup.post(
            "/nodes/transform/",
            json={
                "name": "gql_test.main.revenue",
                "description": "Revenue metric",
                "query": "SELECT SUM(amount) as revenue FROM sales",
                "mode": "draft",
            },
        )

        await client_with_service_setup.patch(
            "/namespaces/gql_test.main/git",
            json={
                "github_repo_path": "myorg/metrics-repo",
                "git_branch": "main",
                "default_branch": "main",
                "git_path": "definitions/",
                "git_only": False,
            },
        )

        # Test REST API
        rest_response = await client_with_service_setup.get(
            "/nodes/gql_test.main.revenue/",
        )
        assert rest_response.status_code == 200
        rest_data = rest_response.json()

        # Validate git_info in REST response
        assert rest_data["name"] == "gql_test.main.revenue"
        assert rest_data["type"] == "transform"
        rest_git_info = rest_data["git_info"]
        assert rest_git_info is not None
        assert rest_git_info["repo"] == "myorg/metrics-repo"
        assert rest_git_info["branch"] == "main"
        assert rest_git_info["default_branch"] == "main"
        assert rest_git_info["is_default_branch"] is True
        assert rest_git_info["path"] == "definitions/"
        assert rest_git_info["parent_namespace"] is None
        assert rest_git_info["git_only"] is False

        # Test GraphQL API
        query = """
        {
            findNodes(names: ["gql_test.main.revenue"]) {
                name
                type
                gitInfo {
                    repo
                    branch
                    defaultBranch
                    isDefaultBranch
                    path
                    parentNamespace
                    gitOnly
                }
            }
        }
        """

        gql_response = await client_with_service_setup.post(
            "/graphql",
            json={"query": query},
        )
        assert gql_response.status_code == 200
        gql_data = gql_response.json()

        # Validate git_info in GraphQL response
        nodes = gql_data["data"]["findNodes"]
        assert len(nodes) == 1
        node = nodes[0]
        assert node["name"] == "gql_test.main.revenue"
        assert node["type"] == "TRANSFORM"

        gql_git_info = node["gitInfo"]
        assert gql_git_info is not None
        assert gql_git_info["repo"] == "myorg/metrics-repo"
        assert gql_git_info["branch"] == "main"
        assert gql_git_info["defaultBranch"] == "main"
        assert gql_git_info["isDefaultBranch"] is True
        assert gql_git_info["path"] == "definitions/"
        assert gql_git_info["parentNamespace"] is None
        assert gql_git_info["gitOnly"] is False

    @pytest.mark.asyncio
    async def test_find_nodes_with_git_info_feature_branch(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test finding nodes in feature branch with git_info via REST and GraphQL."""
        # Create parent namespace with git config
        await client_with_service_setup.post("/namespaces/gql_branch_test.main")
        await client_with_service_setup.patch(
            "/namespaces/gql_branch_test.main/git",
            json={
                "github_repo_path": "myorg/metrics-repo",
                "git_branch": "main",
                "default_branch": "main",
                "git_path": "definitions/",
            },
        )

        # Create a child namespace (feature branch)
        # Mock GitHub service for branch creation
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/feature-new-metric",
                    "object": {"sha": "def456"},
                },
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/gql_branch_test.main/branches",
                json={"branch_name": "feature-new-metric"},
            )

        # Create a node in the feature branch namespace
        await client_with_service_setup.post(
            "/nodes/transform/",
            json={
                "name": "gql_branch_test.feature_new_metric.revenue",
                "description": "Revenue metric in feature branch",
                "query": "SELECT SUM(amount) as revenue FROM sales",
                "mode": "draft",
            },
        )

        # Test REST API
        rest_response = await client_with_service_setup.get(
            "/nodes/gql_branch_test.feature_new_metric.revenue/",
        )
        assert rest_response.status_code == 200
        rest_data = rest_response.json()

        # Validate git_info in REST response
        assert rest_data["name"] == "gql_branch_test.feature_new_metric.revenue"
        rest_git_info = rest_data["git_info"]
        assert rest_git_info is not None
        # Repo info comes from parent namespace
        assert rest_git_info["repo"] == "myorg/metrics-repo"
        # Branch comes from child namespace
        assert rest_git_info["branch"] == "feature-new-metric"
        # Default branch comes from parent
        assert rest_git_info["default_branch"] == "main"
        # Not on default branch
        assert rest_git_info["is_default_branch"] is False
        # Path comes from parent
        assert rest_git_info["path"] == "definitions/"
        # Parent namespace is set
        assert rest_git_info["parent_namespace"] == "gql_branch_test"

        # Test GraphQL API
        query = """
        {
            findNodes(names: ["gql_branch_test.feature_new_metric.revenue"]) {
                name
                type
                gitInfo {
                    repo
                    branch
                    defaultBranch
                    isDefaultBranch
                    path
                    parentNamespace
                    gitOnly
                }
            }
        }
        """

        gql_response = await client_with_service_setup.post(
            "/graphql",
            json={"query": query},
        )
        assert gql_response.status_code == 200
        gql_data = gql_response.json()

        # Validate git_info in GraphQL response
        nodes = gql_data["data"]["findNodes"]
        assert len(nodes) == 1
        node = nodes[0]
        assert node["name"] == "gql_branch_test.feature_new_metric.revenue"

        gql_git_info = node["gitInfo"]
        assert gql_git_info is not None
        # Repo info comes from parent namespace
        assert gql_git_info["repo"] == "myorg/metrics-repo"
        # Branch comes from child namespace
        assert gql_git_info["branch"] == "feature-new-metric"
        # Default branch comes from parent
        assert gql_git_info["defaultBranch"] == "main"
        # Not on default branch
        assert gql_git_info["isDefaultBranch"] is False
        # Path comes from parent
        assert gql_git_info["path"] == "definitions/"
        # Parent namespace is set
        assert gql_git_info["parentNamespace"] == "gql_branch_test"

    @pytest.mark.asyncio
    async def test_find_nodes_without_git_info(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test finding nodes without git_info returns null in GraphQL."""
        # Query a node in the default namespace (no git config)
        query = """
        {
            findNodes(names: ["default.repair_orders"]) {
                name
                type
                gitInfo {
                    repo
                    branch
                }
            }
        }
        """

        response = await client_with_roads.post(
            "/graphql",
            json={"query": query},
        )
        assert response.status_code == 200
        data = response.json()

        # Validate git_info is null for nodes without git config
        nodes = data["data"]["findNodes"]
        assert len(nodes) == 1
        node = nodes[0]
        assert node["name"] == "default.repair_orders"
        assert node["gitInfo"] is None


class TestGetPullRequest:
    """Tests for GET /namespaces/{namespace}/pull-request endpoint."""

    @pytest.mark.asyncio
    async def test_get_pr_non_branch_namespace(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting PR for a non-branch namespace (no parent_namespace)."""
        await client_with_service_setup.post("/namespaces/get_pr_no_parent")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_no_parent/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        response = await client_with_service_setup.get(
            "/namespaces/get_pr_no_parent/pull-request",
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json() is None

    @pytest.mark.asyncio
    async def test_get_pr_no_git_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting PR for branch namespace without git config."""
        # Create parent namespace
        await client_with_service_setup.post("/namespaces/get_pr_parent.main")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_parent.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create child namespace with parent_namespace but no github_repo_path
        await client_with_service_setup.post("/namespaces/get_pr_parent.child")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_parent.child/git",
            json={
                "parent_namespace": "get_pr_parent.main",
                # No github_repo_path or git_branch
            },
        )

        response = await client_with_service_setup.get(
            "/namespaces/get_pr_parent.child/pull-request",
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json() is None

    @pytest.mark.asyncio
    async def test_get_pr_parent_is_git_root(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting PR when parent is a git root with default_branch."""
        # Create git root with default_branch
        await client_with_service_setup.post("/namespaces/get_pr_gitroot")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_gitroot/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "default_branch": "main",
            },
        )

        # Create main branch namespace
        await client_with_service_setup.post("/namespaces/get_pr_gitroot.main")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_gitroot.main/git",
            json={
                "parent_namespace": "get_pr_gitroot",
                "git_branch": "main",
            },
        )

        # Create feature branch with git root as parent
        await client_with_service_setup.post("/namespaces/get_pr_gitroot.feature")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_gitroot.feature/git",
            json={
                "parent_namespace": "get_pr_gitroot",
                "git_branch": "feature",
            },
        )

        # Mock GitHub service
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(
                return_value={
                    "number": 55,
                    "html_url": "https://github.com/myorg/myrepo/pull/55",
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.get(
                "/namespaces/get_pr_gitroot.feature/pull-request",
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["pr_number"] == 55
            assert data["head_branch"] == "feature"
            assert data["base_branch"] == "main"  # Targets default_branch

            # Verify get_pull_request was called with correct branches
            mock_github.get_pull_request.assert_called_once()
            call_args = mock_github.get_pull_request.call_args[1]
            assert call_args["base"] == "main"
            assert call_args["head"] == "feature"

    @pytest.mark.asyncio
    async def test_get_pr_exists(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting PR when one exists."""
        # Create parent namespace
        await client_with_service_setup.post("/namespaces/get_pr_exists.main")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_exists.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create branch namespace
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/has-pr", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/get_pr_exists.main/branches",
                json={"branch_name": "has-pr"},
            )

        # Mock get_pull_request to return existing PR
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(
                return_value={
                    "number": 123,
                    "html_url": "https://github.com/myorg/myrepo/pull/123",
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.get(
                "/namespaces/get_pr_exists.has_pr/pull-request",
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["pr_number"] == 123
            assert data["pr_url"] == "https://github.com/myorg/myrepo/pull/123"
            assert data["head_branch"] == "has-pr"
            assert data["base_branch"] == "main"

            mock_github.get_pull_request.assert_called_once_with(
                repo_path="myorg/myrepo",
                head="has-pr",
                base="main",
            )

    @pytest.mark.asyncio
    async def test_get_pr_not_exists(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting PR when none exists."""
        # Create parent namespace
        await client_with_service_setup.post("/namespaces/get_pr_none.main")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_none.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create branch namespace
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={"ref": "refs/heads/no-pr", "object": {"sha": "abc"}},
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/get_pr_none.main/branches",
                json={"branch_name": "no-pr"},
            )

        # Mock get_pull_request to return None
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(return_value=None)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.get(
                "/namespaces/get_pr_none.no_pr/pull-request",
            )

            assert response.status_code == HTTPStatus.OK
            assert response.json() is None

    @pytest.mark.asyncio
    async def test_get_pr_github_error(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test getting PR when GitHub API fails."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        # Create parent namespace
        await client_with_service_setup.post("/namespaces/get_pr_error.main")
        await client_with_service_setup.patch(
            "/namespaces/get_pr_error.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create branch namespace
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/error-branch",
                    "object": {"sha": "abc"},
                },
            )
            mock_github_class.return_value = mock_github

            await client_with_service_setup.post(
                "/namespaces/get_pr_error.main/branches",
                json={"branch_name": "error-branch"},
            )

        # Mock get_pull_request to raise GitHubServiceError
        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.get_pull_request = AsyncMock(
                side_effect=GitHubServiceError(
                    "API rate limit exceeded",
                    http_status_code=500,
                    github_status=403,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.get(
                "/namespaces/get_pr_error.error_branch/pull-request",
            )

            # Should return None on error, not raise
            assert response.status_code == HTTPStatus.OK
            assert response.json() is None


class TestGitOnlyNamespaceProtection:
    """Tests for git_only namespace protection against direct node mutations."""

    @pytest.mark.asyncio
    async def test_create_node_in_git_only_namespace_rejected(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that creating a node in a git_only namespace is rejected."""
        root_namespace = "git_only_root"
        branch_namespace = "git_only_protected"

        # Create git root namespace with only github_repo_path
        await client_with_service_setup.post(f"/namespaces/{root_namespace}")
        response = await client_with_service_setup.patch(
            f"/namespaces/{root_namespace}/git",
            json={
                "github_repo_path": "myorg/myrepo",
            },
        )
        assert response.status_code == HTTPStatus.OK

        # Create branch namespace and set git_only=True
        await client_with_service_setup.post(f"/namespaces/{branch_namespace}")
        response = await client_with_service_setup.patch(
            f"/namespaces/{branch_namespace}/git",
            json={
                "parent_namespace": root_namespace,
                "git_branch": "main",
                "git_only": True,
            },
        )
        assert response.status_code == HTTPStatus.OK

        # Try to create a source node directly
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": f"{branch_namespace}.test_source",
                "description": "Test source",
                "catalog": "default",
                "schema_": "test",
                "table": "test_table",
                "columns": [{"name": "id", "type": "int"}],
            },
        )

        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "git-managed" in response.json()["message"]
        assert "must be deployed from git" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_create_node_in_git_root_namespace_rejected(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that creating a node in a git root namespace is auto-locked."""
        root_namespace = "git_root_autolock"

        # Create git root namespace with github_repo_path (no git_only needed)
        await client_with_service_setup.post(f"/namespaces/{root_namespace}")
        await client_with_service_setup.patch(
            f"/namespaces/{root_namespace}/git",
            json={"github_repo_path": "myorg/myrepo"},
        )

        # Try to create a source node directly in the git root namespace
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": f"{root_namespace}.test_source",
                "description": "Test source",
                "catalog": "default",
                "schema_": "test",
                "table": "test_table",
                "columns": [{"name": "id", "type": "int"}],
            },
        )

        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "git-managed" in response.json()["message"]
        assert "must be deployed from git" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_create_namespace_under_git_root_rejected(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that creating an arbitrary namespace under a git root is blocked."""
        root_namespace = "git_root_ns_block"

        await client_with_service_setup.post(f"/namespaces/{root_namespace}")
        await client_with_service_setup.patch(
            f"/namespaces/{root_namespace}/git",
            json={"github_repo_path": "myorg/myrepo"},
        )

        response = await client_with_service_setup.post(
            f"/namespaces/{root_namespace}.blah/",
        )
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert (
            "Create a new branch under this namespace instead"
            in response.json()["message"]
        )

    @pytest.mark.asyncio
    async def test_update_git_only_field(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test updating git_only field via PATCH endpoint."""
        root_namespace = "update_git_only_root"
        branch_namespace = "update_git_only"

        # Create git root namespace
        await client_with_service_setup.post(f"/namespaces/{root_namespace}")
        response = await client_with_service_setup.patch(
            f"/namespaces/{root_namespace}/git",
            json={
                "github_repo_path": "myorg/myrepo",
            },
        )
        assert response.status_code == HTTPStatus.OK

        # Create branch namespace
        await client_with_service_setup.post(f"/namespaces/{branch_namespace}")

        # Set git_only=True on branch namespace
        response = await client_with_service_setup.patch(
            f"/namespaces/{branch_namespace}/git",
            json={
                "parent_namespace": root_namespace,
                "git_branch": "main",
                "git_only": True,
            },
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["git_only"] is True

        # Update git_only back to False
        response = await client_with_service_setup.patch(
            f"/namespaces/{branch_namespace}/git",
            json={
                "git_only": False,
            },
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["git_only"] is False

    @pytest.mark.asyncio
    async def test_set_parent_without_repo_skips_mismatch_check(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test setting parent_namespace when parent has no github_repo_path."""
        # Create parent namespace WITHOUT github_repo_path
        await client_with_service_setup.post("/namespaces/parent_no_repo")
        # Don't set github_repo_path on parent

        # Create child namespace
        await client_with_service_setup.post("/namespaces/child_with_parent")

        # Set parent_namespace - should succeed since there's no repo to mismatch
        response = await client_with_service_setup.patch(
            "/namespaces/child_with_parent/git",
            json={
                "parent_namespace": "parent_no_repo",
                # No github_repo_path set on child either
            },
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["parent_namespace"] == "parent_no_repo"

    @pytest.mark.asyncio
    async def test_set_parent_child_has_no_repo(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test setting parent_namespace when child has no github_repo_path."""
        # Create parent with github_repo_path
        await client_with_service_setup.post("/namespaces/parent_has_repo")
        await client_with_service_setup.patch(
            "/namespaces/parent_has_repo/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create child namespace
        await client_with_service_setup.post("/namespaces/child_no_repo")

        # Set parent_namespace without setting repo - should succeed
        # (repo mismatch check skipped because child has no repo)
        response = await client_with_service_setup.patch(
            "/namespaces/child_no_repo/git",
            json={
                "parent_namespace": "parent_has_repo",
                # No github_repo_path set
            },
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["parent_namespace"] == "parent_has_repo"


class TestCopyNodesToNamespace:
    """Tests for copy_nodes_to_namespace function (used during branch creation)."""

    @pytest.mark.asyncio
    async def test_branch_creation_copies_nodes(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that creating a branch copies nodes from parent namespace."""
        # Create parent namespace and author its nodes BEFORE configuring git.
        # Once the parent is a git repo owner, direct node creates are rejected,
        # so seed the parent's nodes first, then configure git.
        await client_with_service_setup.post("/namespaces/copy_test.main")

        # Create some nodes in the parent namespace
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "copy_test.main.source_table",
                "description": "Source table to copy",
                "catalog": "default",
                "schema_": "test",
                "table": "source_table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "value", "type": "string"},
                ],
            },
        )
        assert response.status_code <= HTTPStatus.CREATED

        response = await client_with_service_setup.post(
            "/nodes/transform/",
            json={
                "name": "copy_test.main.transform_node",
                "description": "Transform to copy",
                "query": "SELECT id, value FROM copy_test.main.source_table",
            },
        )
        assert response.status_code <= HTTPStatus.CREATED

        await client_with_service_setup.patch(
            "/namespaces/copy_test.main/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        # Create a branch - this should trigger copy_nodes_to_namespace
        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/feature-copy",
                    "object": {"sha": "abc123"},
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/copy_test.main/branches",
                json={"branch_name": "feature-copy"},
            )

            assert response.status_code == HTTPStatus.CREATED
            data = response.json()
            assert data["branch"]["namespace"] == "copy_test.feature_copy"
            assert all(
                result["change_tier"] == "major"
                for result in data["deployment_results"]
            )
            assert all(
                result["semantic_fingerprint"]["version"] == 1
                for result in data["deployment_results"]
            )
            assert all(
                result["revalidation_only"] is False
                for result in data["deployment_results"]
            )
            deployment_results = [
                {
                    key: value
                    for key, value in result.items()
                    if key
                    not in {
                        "change_tier",
                        "semantic_fingerprint",
                        "revalidation_only",
                    }
                }
                for result in data["deployment_results"]
            ]
            assert deployment_results == [
                {
                    "deploy_type": "node",
                    "message": "Created source (v1.0)",
                    "name": "copy_test.feature_copy.source_table",
                    "operation": "create",
                    "status": "success",
                    "changed_fields": [],
                },
                {
                    "deploy_type": "node",
                    "message": "Created transform (v1.0)",
                    "name": "copy_test.feature_copy.transform_node",
                    "operation": "create",
                    "status": "success",
                    "changed_fields": [],
                },
            ]

        # Verify nodes exist in the branch namespace
        response = await client_with_service_setup.get(
            "/nodes/copy_test.feature_copy.source_table/",
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["name"] == "copy_test.feature_copy.source_table"

        response = await client_with_service_setup.get(
            "/nodes/copy_test.feature_copy.transform_node/",
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["name"] == "copy_test.feature_copy.transform_node"
        # The query should reference the branch namespace
        assert "copy_test.feature_copy.source_table" in response.json()["query"]

    @pytest.mark.asyncio
    async def test_branch_copy_preserves_a_fixed_grain(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """A copied metric keeps its fixed grain.

        Note this covers the global grain only. `[]` names no dimension, so it
        does not exercise the `${prefix}` reparameterisation in
        `get_node_specs_for_export` -- that needs a grain naming a full
        `node.column` path on an in-deploy dimension node, which this fixture
        has no dimension for.
        """
        await client_with_service_setup.post("/namespaces/fg_copy.main")

        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "fg_copy.main.source_table",
                "description": "Source table to copy",
                "catalog": "default",
                "schema_": "test",
                "table": "source_table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "region", "type": "string"},
                ],
            },
        )
        assert response.status_code <= HTTPStatus.CREATED, response.json()

        response = await client_with_service_setup.post(
            "/nodes/metric/",
            json={
                "name": "fg_copy.main.total_id_global",
                "description": "Total at the global grain",
                "query": "SELECT SUM(id) FROM fg_copy.main.source_table",
                "fixed_grain": [],
            },
        )
        assert response.status_code <= HTTPStatus.CREATED, response.json()

        await client_with_service_setup.patch(
            "/namespaces/fg_copy.main/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        with patch(
            "datajunction_server.api.branches.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.create_branch = AsyncMock(
                return_value={
                    "ref": "refs/heads/feature-fg",
                    "object": {"sha": "abc123"},
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/fg_copy.main/branches",
                json={"branch_name": "feature-fg"},
            )
            assert response.status_code == HTTPStatus.CREATED, response.json()

        response = await client_with_service_setup.get(
            "/nodes/fg_copy.feature_fg.total_id_global/",
        )
        assert response.status_code == HTTPStatus.OK, response.json()
        # The global grain names no dimension, so there is nothing to repoint.
        assert response.json()["fixed_grain"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["draft", "published"])
async def test_branch_copy_preserves_invalid_source_status(
    session,
    mode,
    client_with_service_setup: AsyncClient,
):
    """Invalid drafts stay invalid when copied; invalid published copies fail.

    Mark a transform invalid at the DB layer to represent a node invalidated
    after its creation, then branch the parent namespace.
    """
    from sqlalchemy import select

    from datajunction_server.database.node import Node
    from datajunction_server.models.node import NodeStatus

    client = client_with_service_setup
    parent = "status_copy.main"
    branch_full = "status_copy.feature_copy"

    # Set up parent namespace with one transform, THEN configure git.
    # Direct node creates are rejected once the namespace is a git repo owner,
    # so author the nodes before configuring git.
    await client.post(f"/namespaces/{parent}")
    response = await client.post(
        "/nodes/source/",
        json={
            "name": f"{parent}.src",
            "catalog": "default",
            "schema_": "test",
            "table": "src",
            "columns": [{"name": "id", "type": "int"}],
        },
    )
    assert response.status_code <= HTTPStatus.CREATED
    response = await client.post(
        "/nodes/transform/",
        json={
            "name": f"{parent}.t1",
            "mode": mode,
            "query": f"SELECT id FROM {parent}.src",
        },
    )
    assert response.status_code <= HTTPStatus.CREATED
    await client.patch(
        f"/namespaces/{parent}/git",
        json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
    )

    # Mark the transform as INVALID directly. Going through the API to
    # reliably produce an INVALID node is fragile (validators tend to
    # reject), and the orchestrator's bulk-validate fast path is what we're
    # really testing.
    from sqlalchemy.orm import selectinload

    src_node = (
        await session.execute(
            select(Node)
            .where(Node.name == f"{parent}.t1")
            .options(selectinload(Node.current)),
        )
    ).scalar_one()
    await session.refresh(src_node, ["current"])
    src_node.current.status = NodeStatus.INVALID
    await session.commit()

    # Branch creation triggers copy_nodes_to_namespace -> bulk fast path.
    with patch(
        "datajunction_server.api.branches.GitHubService",
    ) as mock_github_class:
        mock_github = MagicMock()
        mock_github.create_branch = AsyncMock(
            return_value={
                "ref": "refs/heads/feature-copy",
                "object": {"sha": "abc123"},
            },
        )
        mock_github_class.return_value = mock_github
        response = await client.post(
            f"/namespaces/{parent}/branches",
            json={"branch_name": "feature-copy"},
        )
    copied = (
        await session.execute(select(Node).where(Node.name == f"{branch_full}.t1"))
    ).scalar_one_or_none()
    if mode == "published":
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY, response.json()
        assert "Cannot publish invalid nodes" in response.text
        assert copied is None
    else:
        assert response.status_code == HTTPStatus.CREATED, response.json()
        assert copied is not None
        await session.refresh(copied, ["current"])
        assert copied.current.status == NodeStatus.INVALID

    # Sanity-check the source node is still untouched.
    src_after = (
        await session.execute(select(Node).where(Node.name == f"{parent}.src"))
    ).scalar_one()
    await session.refresh(src_after, ["current"])
    assert src_after.current.status == NodeStatus.VALID


@pytest.mark.asyncio
async def test_branch_copy_validates_all_specs_match(
    session,
    client_with_service_setup: AsyncClient,
):
    """
    Comprehensive test that branch creation copies nodes with all attributes preserved.

    Creates a comprehensive node graph with:
    - Source with multiple column types
    - Dimension with primary key
    - Transform with dimension link
    - Metric with metadata (direction, unit)
    - Cube with partition

    Validates that to_spec() on copied nodes matches to_spec() on originals
    (after namespace transformation).
    """
    from datajunction_server.database.node import Node

    client = client_with_service_setup
    root_ns = "spec_validation"
    main_ns = f"{root_ns}.main"
    branch_ns = f"{root_ns}.feature_copy"

    # 1. Set up git root namespace
    await client.post(f"/namespaces/{root_ns}")
    await client.patch(
        f"/namespaces/{root_ns}/git",
        json={
            "github_repo_path": "myorg/spec-validation-repo",
            "default_branch": "main",
        },
    )

    # 2. Create main branch using the branches endpoint (required for git root namespaces)
    with patch(
        "datajunction_server.api.branches.GitHubService",
    ) as mock_github_class:
        mock_github = MagicMock()
        mock_github.create_branch = AsyncMock(
            return_value={
                "ref": "refs/heads/main",
                "object": {"sha": "abc123"},
            },
        )
        mock_github.branch_exists = AsyncMock(return_value=False)
        mock_github_class.return_value = mock_github

        response = await client.post(
            f"/namespaces/{root_ns}/branches",
            json={"branch_name": "main"},
        )
        assert response.status_code in (
            HTTPStatus.CREATED,
            HTTPStatus.OK,
        ), response.json()

    # 3. Create comprehensive node graph in main namespace

    # Source with multiple column types
    response = await client.post(
        "/nodes/source/",
        json={
            "name": f"{main_ns}.orders",
            "description": "Orders table with various column types",
            "catalog": "default",
            "schema_": "public",
            "table": "orders",
            "columns": [
                {"name": "order_id", "type": "int"},
                {"name": "customer_id", "type": "int"},
                {"name": "order_date", "type": "timestamp"},
                {"name": "amount", "type": "float"},
                {"name": "status", "type": "string"},
            ],
        },
    )
    assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK), response.json()

    # Source for dimension
    response = await client.post(
        "/nodes/source/",
        json={
            "name": f"{main_ns}.customers_table",
            "description": "Customers table",
            "catalog": "default",
            "schema_": "public",
            "table": "customers",
            "columns": [
                {"name": "customer_id", "type": "int"},
                {"name": "customer_name", "type": "string"},
                {"name": "region", "type": "string"},
            ],
        },
    )
    assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK), response.json()

    # Dimension with primary key
    response = await client.post(
        "/nodes/dimension/",
        json={
            "name": f"{main_ns}.customer_dim",
            "description": "Customer dimension",
            "query": f"SELECT customer_id, customer_name, region FROM {main_ns}.customers_table",
            "primary_key": ["customer_id"],
        },
    )
    assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK), response.json()

    # Transform with dimension link
    response = await client.post(
        "/nodes/transform/",
        json={
            "name": f"{main_ns}.order_facts",
            "description": "Order facts with customer info",
            "query": f"SELECT order_id, customer_id, order_date, amount FROM {main_ns}.orders",
        },
    )
    assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK), response.json()

    # Add dimension link to transform
    response = await client.post(
        f"/nodes/{main_ns}.order_facts/link",
        json={
            "dimension_node": f"{main_ns}.customer_dim",
            "join_type": "left",
            "join_on": f"{main_ns}.order_facts.customer_id = {main_ns}.customer_dim.customer_id",
        },
    )
    assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK), response.json()

    # Metric with metadata
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": f"{main_ns}.total_revenue",
            "description": "Total revenue from orders",
            "query": f"SELECT SUM(amount) FROM {main_ns}.order_facts",
            "metric_metadata": {
                "direction": "higher_is_better",
                "unit": "dollar",
            },
        },
    )
    assert response.status_code in (HTTPStatus.CREATED, HTTPStatus.OK), response.json()

    # Cube with partition
    response = await client.post(
        "/nodes/cube/",
        json={
            "name": f"{main_ns}.revenue_cube",
            "description": "Revenue cube by customer",
            "metrics": [f"{main_ns}.total_revenue"],
            "dimensions": [f"{main_ns}.customer_dim.customer_name"],
        },
    )
    assert response.status_code == HTTPStatus.CREATED, response.json()

    # Nodes to validate with their types (for selecting proper load options)
    nodes_to_validate = [
        (f"{main_ns}.orders", "source"),
        (f"{main_ns}.customer_dim", "dimension"),
        (f"{main_ns}.order_facts", "transform"),
        (f"{main_ns}.total_revenue", "metric"),
        (f"{main_ns}.revenue_cube", "cube"),
    ]

    # Get original specs
    original_specs = {}
    for node_name, node_type in nodes_to_validate:
        # Cubes need special load options
        options = Node.cube_load_options() if node_type == "cube" else None
        node = await Node.get_by_name(session, node_name, options=options)
        assert node is not None, f"Node {node_name} not found"
        original_specs[node_name] = await node.to_spec(session)

    # 4. Create branch - this triggers fast-path copy
    with patch(
        "datajunction_server.api.branches.GitHubService",
    ) as mock_github_class:
        mock_github = MagicMock()
        mock_github.create_branch = AsyncMock(
            return_value={
                "ref": "refs/heads/feature-copy",
                "object": {"sha": "abc123"},
            },
        )
        mock_github_class.return_value = mock_github

        response = await client.post(
            f"/namespaces/{root_ns}/branches",
            json={"branch_name": "feature-copy"},
        )
        assert response.status_code == HTTPStatus.CREATED, response.json()

    # 5. Get copied specs and compare
    for node_name, node_type in nodes_to_validate:
        original_spec = original_specs[node_name]
        # Transform name to branch namespace
        suffix = node_name.replace(f"{main_ns}.", "")
        copied_name = f"{branch_ns}.{suffix}"

        # Cubes need special load options
        options = Node.cube_load_options() if node_type == "cube" else None
        copied_node = await Node.get_by_name(session, copied_name, options=options)
        assert copied_node is not None, f"Copied node {copied_name} not found"
        copied_spec = await copied_node.to_spec(session)
        if node_type == "metric":
            # Exclusion from YAML must not discard the in-memory copy metadata.
            assert "columns" not in original_spec.model_dump()
            assert copied_spec.columns
            assert copied_node.current.status == "valid"

        # Compare specs with namespace transformation
        _assert_specs_equivalent(
            original_spec,
            copied_spec,
            from_ns=main_ns,
            to_ns=branch_ns,
            node_name=node_name,
        )


def _transform_namespace_in_value(value: str, from_ns: str, to_ns: str) -> str:
    """Transform namespace references in a string value."""
    return value.replace(f"{from_ns}.", f"{to_ns}.")


def _assert_specs_equivalent(
    original,
    copied,
    from_ns: str,
    to_ns: str,
    node_name: str,
):
    """
    Assert two specs are equivalent after namespace transformation.

    Compares all fields, transforming namespace references where appropriate.
    """
    original_dict = original.model_dump(exclude_none=True, exclude_unset=True)
    copied_dict = copied.model_dump(exclude_none=True, exclude_unset=True)

    # Transform namespace references in original to match expected copied form
    def transform_dict(d):
        if isinstance(d, dict):
            return {k: transform_dict(v) for k, v in d.items()}
        elif isinstance(d, list):
            return [transform_dict(item) for item in d]
        elif isinstance(d, str):
            return _transform_namespace_in_value(d, from_ns, to_ns)
        return d

    expected_dict = transform_dict(original_dict)

    # Compare each field for better error messages
    all_keys = set(expected_dict.keys()) | set(copied_dict.keys())
    mismatches = []

    for key in sorted(all_keys):
        expected_val = expected_dict.get(key)
        copied_val = copied_dict.get(key)

        if expected_val != copied_val:
            mismatches.append(
                f"  {key}:\n    expected: {expected_val}\n    got:      {copied_val}",
            )

    assert not mismatches, f"Spec mismatch for {node_name}:\n" + "\n".join(mismatches)


class TestGitHubServiceErrorHandling:
    """Tests for GitHub service error handling edge cases."""

    @pytest.mark.asyncio
    async def test_github_error_with_detailed_errors_array(
        self,
        client_with_roads: AsyncClient,
    ):
        """Test handling GitHub errors that include a detailed errors array."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_roads.patch(
            "/namespaces/default/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(return_value=None)
            # Simulate a GitHub error with detailed errors array
            mock_github.commit_file = AsyncMock(
                side_effect=GitHubServiceError(
                    "Validation Failed\n- Resource not accessible",
                    http_status_code=502,
                    github_status=422,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_roads.post(
                "/nodes/default.repair_orders/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            # Error message should include the detailed error
            assert "Validation Failed" in response.json()["message"]


class TestSpecsAreEquivalent:
    """
    Unit tests for _specs_are_equivalent covering all NodeSpec subtypes.

    Each test verifies two things:
    - Semantically identical specs → True  (no commit should be made)
    - Actually changed specs      → False (commit should be triggered)
    """

    def _check(self, yaml_str: str, spec) -> bool:
        from datajunction_server.api.git_sync import _specs_are_equivalent

        return _specs_are_equivalent(yaml_str, spec)

    def test_source_unchanged(self):
        from datajunction_server.models.deployment import SourceSpec

        yaml_str = """node_type: source
name: ${prefix}my_table
catalog: prod
schema: public
table: orders
mode: published
"""
        spec = SourceSpec(
            name="${prefix}my_table",
            namespace="demo.main",
            catalog="prod",
            schema_="public",
            table="orders",
        )
        assert self._check(yaml_str, spec) is True

    def test_source_table_changed(self):
        from datajunction_server.models.deployment import SourceSpec

        yaml_str = """node_type: source
name: ${prefix}my_table
catalog: prod
schema: public
table: orders
mode: published
"""
        spec = SourceSpec(
            name="${prefix}my_table",
            namespace="demo.main",
            catalog="prod",
            schema_="public",
            table="orders_v2",  # changed
        )
        assert self._check(yaml_str, spec) is False

    def test_transform_unchanged(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT amount FROM ${prefix}orders",
        )
        assert self._check(yaml_str, spec) is True

    def test_transform_whitespace_only_diff_unchanged(self):
        """Query whitespace differences should be ignored (AST comparison)."""
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
query: SELECT   amount   FROM   ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT amount FROM ${prefix}orders",
        )
        assert self._check(yaml_str, spec) is True

    def test_transform_query_changed(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT amount * 2 FROM ${prefix}orders",  # changed
        )
        assert self._check(yaml_str, spec) is False

    def test_dimension_unchanged(self):
        from datajunction_server.models.deployment import DimensionSpec

        yaml_str = """node_type: dimension
name: ${prefix}customers
query: SELECT id, name FROM ${prefix}raw_customers
primary_key:
  - id
mode: published
"""
        spec = DimensionSpec(
            name="${prefix}customers",
            namespace="demo.main",
            query="SELECT id, name FROM ${prefix}raw_customers",
            primary_key=["id"],
        )
        assert self._check(yaml_str, spec) is True

    def test_dimension_query_changed(self):
        from datajunction_server.models.deployment import DimensionSpec

        yaml_str = """node_type: dimension
name: ${prefix}customers
query: SELECT id, name FROM ${prefix}raw_customers
primary_key:
  - id
mode: published
"""
        spec = DimensionSpec(
            name="${prefix}customers",
            namespace="demo.main",
            query="SELECT id, name, region FROM ${prefix}raw_customers",  # added column
            primary_key=["id"],
        )
        assert self._check(yaml_str, spec) is False

    def test_metric_unchanged(self):
        from datajunction_server.models.deployment import MetricSpec

        yaml_str = """node_type: metric
name: ${prefix}total_revenue
query: SELECT SUM(amount) FROM ${prefix}revenue
mode: published
"""
        spec = MetricSpec(
            name="${prefix}total_revenue",
            namespace="demo.main",
            query="SELECT SUM(amount) FROM ${prefix}revenue",
        )
        assert self._check(yaml_str, spec) is True

    def test_metric_query_changed(self):
        from datajunction_server.models.deployment import MetricSpec

        yaml_str = """node_type: metric
name: ${prefix}total_revenue
query: SELECT SUM(amount) FROM ${prefix}revenue
mode: published
"""
        spec = MetricSpec(
            name="${prefix}total_revenue",
            namespace="demo.main",
            query="SELECT COUNT(amount) FROM ${prefix}revenue",  # SUM→COUNT
        )
        assert self._check(yaml_str, spec) is False

    def test_metric_required_dimensions_changed(self):
        from datajunction_server.models.deployment import MetricSpec

        yaml_str = """node_type: metric
name: ${prefix}total_revenue
query: SELECT SUM(amount) FROM ${prefix}revenue
mode: published
"""
        spec = MetricSpec(
            name="${prefix}total_revenue",
            namespace="demo.main",
            query="SELECT SUM(amount) FROM ${prefix}revenue",
            required_dimensions=["${prefix}customers.region"],  # added
        )
        assert self._check(yaml_str, spec) is False

    def test_cube_unchanged(self):
        from datajunction_server.models.deployment import CubeSpec

        yaml_str = """node_type: cube
name: ${prefix}sales_cube
metrics:
  - ${prefix}total_revenue
dimensions:
  - ${prefix}customers.region
mode: published
"""
        spec = CubeSpec(
            name="${prefix}sales_cube",
            namespace="demo.main",
            metrics=["${prefix}total_revenue"],
            dimensions=["${prefix}customers.region"],
        )
        assert self._check(yaml_str, spec) is True

    def test_cube_metric_added(self):
        from datajunction_server.models.deployment import CubeSpec

        yaml_str = """node_type: cube
name: ${prefix}sales_cube
metrics:
  - ${prefix}total_revenue
dimensions:
  - ${prefix}customers.region
mode: published
"""
        spec = CubeSpec(
            name="${prefix}sales_cube",
            namespace="demo.main",
            metrics=["${prefix}total_revenue", "${prefix}order_count"],  # added
            dimensions=["${prefix}customers.region"],
        )
        assert self._check(yaml_str, spec) is False

    def test_cube_dimension_removed(self):
        from datajunction_server.models.deployment import CubeSpec

        yaml_str = """node_type: cube
name: ${prefix}sales_cube
metrics:
  - ${prefix}total_revenue
dimensions:
  - ${prefix}customers.region
  - ${prefix}customers.country
mode: published
"""
        spec = CubeSpec(
            name="${prefix}sales_cube",
            namespace="demo.main",
            metrics=["${prefix}total_revenue"],
            dimensions=["${prefix}customers.region"],  # country removed
        )
        assert self._check(yaml_str, spec) is False

    def test_cube_filter_added(self):
        from datajunction_server.models.deployment import CubeSpec

        yaml_str = """node_type: cube
name: ${prefix}sales_cube
metrics:
  - ${prefix}total_revenue
dimensions:
  - ${prefix}customers.region
mode: published
"""
        spec = CubeSpec(
            name="${prefix}sales_cube",
            namespace="demo.main",
            metrics=["${prefix}total_revenue"],
            dimensions=["${prefix}customers.region"],
            filters=["region = 'US'"],  # added
        )
        assert self._check(yaml_str, spec) is False

    def test_display_name_unchanged(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
display_name: Revenue
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            display_name="Revenue",
            query="SELECT amount FROM ${prefix}orders",
        )
        assert self._check(yaml_str, spec) is True

    def test_display_name_changed(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
display_name: Revenue
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            display_name="Total Revenue",  # changed
            query="SELECT amount FROM ${prefix}orders",
        )
        assert self._check(yaml_str, spec) is False

    def test_display_name_none_in_spec_is_wildcard(self):
        """If the spec has no display_name set, it should not trigger a change."""
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
display_name: Revenue
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            display_name=None,  # not set → wildcard, matches anything
            query="SELECT amount FROM ${prefix}orders",
        )
        assert self._check(yaml_str, spec) is True

    def test_description_unchanged(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
description: Revenue after refunds
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            description="Revenue after refunds",
            query="SELECT amount FROM ${prefix}orders",
        )
        assert self._check(yaml_str, spec) is True

    def test_description_changed(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
description: Revenue after refunds
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            description="Net revenue",  # changed
            query="SELECT amount FROM ${prefix}orders",
        )
        assert self._check(yaml_str, spec) is False

    def test_custom_metadata_unchanged(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
query: SELECT amount FROM ${prefix}orders
mode: published
custom_metadata:
  team: finance
  tier: gold
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT amount FROM ${prefix}orders",
            custom_metadata={"team": "finance", "tier": "gold"},
        )
        assert self._check(yaml_str, spec) is True

    def test_custom_metadata_changed(self):
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
query: SELECT amount FROM ${prefix}orders
mode: published
custom_metadata:
  team: finance
  tier: gold
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT amount FROM ${prefix}orders",
            custom_metadata={"team": "finance", "tier": "silver"},  # changed
        )
        assert self._check(yaml_str, spec) is False

    def test_custom_metadata_none_equals_empty_dict(self):
        """custom_metadata=None and absent custom_metadata should be treated as equivalent."""
        from datajunction_server.models.deployment import TransformSpec

        yaml_str = """node_type: transform
name: ${prefix}revenue
query: SELECT amount FROM ${prefix}orders
mode: published
"""
        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT amount FROM ${prefix}orders",
            custom_metadata=None,
        )
        assert self._check(yaml_str, spec) is True

    def test_column_attributes_unchanged(self):
        from datajunction_server.models.deployment import ColumnSpec, SourceSpec

        yaml_str = """node_type: source
name: ${prefix}orders
catalog: prod
schema: public
table: orders
mode: published
columns:
  - name: region
    type: string
    attributes:
      - dimension
"""
        spec = SourceSpec(
            name="${prefix}orders",
            namespace="demo.main",
            catalog="prod",
            schema_="public",
            table="orders",
            columns=[
                ColumnSpec(name="region", type="string", attributes=["dimension"]),
            ],
        )
        assert self._check(yaml_str, spec) is True

    def test_column_attributes_changed(self):
        from datajunction_server.models.deployment import ColumnSpec, SourceSpec

        yaml_str = """node_type: source
name: ${prefix}orders
catalog: prod
schema: public
table: orders
mode: published
columns:
  - name: region
    type: string
    attributes:
      - dimension
"""
        spec = SourceSpec(
            name="${prefix}orders",
            namespace="demo.main",
            catalog="prod",
            schema_="public",
            table="orders",
            columns=[
                ColumnSpec(
                    name="region",
                    type="string",
                    attributes=[],
                ),  # dimension removed
            ],
        )
        assert self._check(yaml_str, spec) is False

    def test_column_primary_key_attribute_ignored(self):
        """primary_key is stripped before comparison — it's managed at the node level,
        not as a column attribute. Adding or removing it does not trigger a sync."""
        from datajunction_server.models.deployment import ColumnSpec, SourceSpec

        yaml_str = """node_type: source
name: ${prefix}orders
catalog: prod
schema: public
table: orders
mode: published
columns:
  - name: id
    type: int
    attributes:
      - primary_key
"""
        spec = SourceSpec(
            name="${prefix}orders",
            namespace="demo.main",
            catalog="prod",
            schema_="public",
            table="orders",
            columns=[
                ColumnSpec(name="id", type="int", attributes=[]),
            ],  # primary_key absent
        )
        assert self._check(yaml_str, spec) is True

    def test_column_description_changed(self):
        from datajunction_server.models.deployment import ColumnSpec, SourceSpec

        yaml_str = """node_type: source
name: ${prefix}orders
catalog: prod
schema: public
table: orders
mode: published
columns:
  - name: id
    type: int
    description: The order identifier
"""
        spec = SourceSpec(
            name="${prefix}orders",
            namespace="demo.main",
            catalog="prod",
            schema_="public",
            table="orders",
            columns=[
                ColumnSpec(
                    name="id",
                    type="int",
                    description="Order primary key",
                ),  # changed
            ],
        )
        assert self._check(yaml_str, spec) is False

    def test_empty_yaml_treated_as_changed(self):
        """Empty YAML document (null parse result) should return False — trigger sync."""
        from datajunction_server.models.deployment import TransformSpec

        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT 1",
        )
        assert self._check("", spec) is False

    def test_invalid_yaml_treated_as_changed(self):
        """Malformed YAML should return False (safe fallback — trigger sync)."""
        from datajunction_server.models.deployment import TransformSpec

        spec = TransformSpec(
            name="${prefix}revenue",
            namespace="demo.main",
            query="SELECT 1",
        )
        assert self._check("this is not: valid: yaml: [[[", spec) is False


class TestGitSyncEdgeCases:
    """Tests for git sync edge cases like non-prefixed node names."""

    @pytest.mark.asyncio
    async def test_sync_node_without_namespace_prefix(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test syncing a node whose name doesn't start with namespace prefix."""
        # Create a namespace and author the node BEFORE configuring git — a git
        # repo owner rejects direct node creates.
        await client_with_service_setup.post("/namespaces/edge_test")

        # Create a source node that has a short name matching namespace
        # (edge case where node_name doesn't start with "namespace.")
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "edge_test.test_node",
                "description": "Test node",
                "catalog": "default",
                "schema_": "test",
                "table": "test_table",
                "columns": [{"name": "id", "type": "int"}],
            },
        )
        assert response.status_code <= HTTPStatus.CREATED

        await client_with_service_setup.patch(
            "/namespaces/edge_test/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.branch_exists = AsyncMock(return_value=True)
            mock_github.get_file = AsyncMock(return_value=None)
            mock_github.commit_file = AsyncMock(
                return_value={
                    "commit": {
                        "sha": "abc123",
                        "html_url": "https://github.com/myorg/myrepo/commit/abc123",
                    },
                },
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/nodes/edge_test.test_node/sync-to-git",
                json={},
            )

            assert response.status_code == HTTPStatus.OK
            # File path should be just the short name
            assert response.json()["file_path"] == "test_node.yaml"


class TestSyncFromGit:
    """Tests for sync-from-git endpoint (DJ-pull model)."""

    @pytest_asyncio.fixture
    async def raw_dates_source(self, client_with_service_setup: AsyncClient):
        """Source relation for the date dimensions used in hierarchy sync tests."""
        response = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "default.raw_dates",
                "catalog": "default",
                "schema_": "test",
                "table": "raw_dates",
                "columns": [
                    {"name": "date_id", "type": "int"},
                    {"name": "month_id", "type": "int"},
                    {"name": "year_id", "type": "int"},
                ],
            },
        )
        assert response.status_code == HTTPStatus.OK, response.text

    @pytest.mark.asyncio
    async def test_sync_from_git_success(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test successfully syncing a namespace from git."""
        # Create namespace with git config
        await client_with_service_setup.post("/namespaces/sync_test")
        await client_with_service_setup.patch(
            "/namespaces/sync_test/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "nodes",
            },
        )

        # Create mock tarball with node YAML files
        node_yaml = """
name: ${prefix}test_source
node_type: source
description: Test source node
catalog: default
schema_: test
table: test_table
columns:
  - name: id
    type: int
  - name: name
    type: string
"""
        tarball = create_mock_tarball({"nodes/test_source.yaml": node_yaml})

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123def456")
            mock_github.get_commit_author = AsyncMock(
                return_value=("Alice Smith", "alice@example.com"),
            )
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/sync_test/sync-from-git",
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["namespace"] == "sync_test"
            assert data["status"] == "success"
            assert len(data["results"]) >= 1

            # Verify resolve_ref_to_sha was called with the configured branch
            mock_github.resolve_ref_to_sha.assert_called_once_with(
                "myorg/myrepo",
                "main",
            )

            # Verify download_archive was called with resolved SHA
            mock_github.download_archive.assert_called_once_with(
                repo_path="myorg/myrepo",
                branch="abc123def456",
                format="tarball",
            )

            # Verify commit author is recorded in source metadata
            mock_github.get_commit_author.assert_called_once_with(
                "myorg/myrepo",
                "abc123def456",
            )
            assert data["source"]["branch"] == "main"
            assert data["source"]["commit_author_name"] == "Alice Smith"
            assert data["source"]["commit_author_email"] == "alice@example.com"

    @pytest.mark.asyncio
    async def test_sync_from_git_deploys_tags_from_project_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """
        Tags declared in dj.yaml must be deployed by sync-from-git, with their
        tag_metadata intact.
        """
        await client_with_service_setup.post("/namespaces/sync_tags")
        await client_with_service_setup.patch(
            "/namespaces/sync_tags/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "nodes",
            },
        )

        project_yaml = """
namespace: sync_tags
tags:
  - name: inventory
    display_name: Inventory
    description: Inventory tag
    tag_type: group
    tag_metadata:
      order: 1
      display:
        color: blue
"""
        node_yaml = """
name: ${prefix}tagged_source
node_type: source
description: Test source node
catalog: default
schema_: test
table: test_table
tags:
  - inventory
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball(
            {
                "nodes/dj.yaml": project_yaml,
                "nodes/tagged_source.yaml": node_yaml,
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123def456")
            mock_github.get_commit_author = AsyncMock(
                return_value=("Alice Smith", "alice@example.com"),
            )
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/sync_tags/sync-from-git",
            )

        assert response.status_code == HTTPStatus.OK
        assert response.json()["status"] == "success"

        response = await client_with_service_setup.get("/tags/inventory/")
        assert response.json() == {
            "name": "inventory",
            "display_name": "Inventory",
            "description": "Inventory tag",
            "tag_type": "group",
            "tag_metadata": {"order": 1, "display": {"color": "blue"}},
            "owned_by_namespace": None,
        }

    @pytest.mark.asyncio
    async def test_sync_from_git_skips_malformed_tag_entries(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """
        Malformed entries in the dj.yaml `tags:` list (a bare string, or a
        mapping with no name) are skipped, while well-formed tags in the same
        file are still deployed.
        """
        await client_with_service_setup.post("/namespaces/sync_bad_tags")
        await client_with_service_setup.patch(
            "/namespaces/sync_bad_tags/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "nodes",
            },
        )

        project_yaml = """
namespace: sync_bad_tags
tags:
  - just_a_string
  - description: a mapping with no name
    tag_type: group
  - name: well_formed
    display_name: Well Formed
    description: Well formed tag
    tag_type: group
    tag_metadata:
      order: 1
"""
        node_yaml = """
name: ${prefix}tagged_source
node_type: source
description: Test source node
catalog: default
schema_: test
table: test_table
tags:
  - well_formed
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball(
            {
                "nodes/dj.yaml": project_yaml,
                "nodes/tagged_source.yaml": node_yaml,
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123def456")
            mock_github.get_commit_author = AsyncMock(
                return_value=("Alice Smith", "alice@example.com"),
            )
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/sync_bad_tags/sync-from-git",
            )

        assert response.status_code == HTTPStatus.OK
        assert response.json()["status"] == "success"

        # The well-formed tag was deployed
        response = await client_with_service_setup.get("/tags/well_formed/")
        assert response.json() == {
            "name": "well_formed",
            "display_name": "Well Formed",
            "description": "Well formed tag",
            "tag_type": "group",
            "tag_metadata": {"order": 1},
            "owned_by_namespace": None,
        }

        # The bare string was not turned into a tag
        response = await client_with_service_setup.get("/tags/just_a_string/")
        assert response.status_code == HTTPStatus.NOT_FOUND

        # ...and neither was the mapping without a name
        response = await client_with_service_setup.get("/tags/")
        assert [
            tag
            for tag in response.json()
            if tag["description"] == "a mapping with no name"
        ] == []

    @pytest.mark.asyncio
    async def test_sync_from_git_ignores_non_mapping_project_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """
        A dj.yaml that does not parse to a mapping (e.g. an empty file, which
        yields None) is ignored instead of failing the deployment.
        """
        await client_with_service_setup.post("/namespaces/sync_empty_config")
        await client_with_service_setup.patch(
            "/namespaces/sync_empty_config/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "nodes",
            },
        )

        node_yaml = """
name: ${prefix}untagged_source
node_type: source
description: Test source node
catalog: default
schema_: test
table: test_table
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball(
            {
                "nodes/dj.yaml": "",
                "nodes/tagged_source.yaml": node_yaml,
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123def456")
            mock_github.get_commit_author = AsyncMock(
                return_value=("Alice Smith", "alice@example.com"),
            )
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/sync_empty_config/sync-from-git",
            )

        assert response.status_code == HTTPStatus.OK
        data = response.json()
        assert data["status"] == "success"
        assert [result["name"] for result in data["results"]] == [
            "sync_empty_config.untagged_source",
        ]

    @pytest.mark.asyncio
    async def test_sync_from_git_no_git_config(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git fails when namespace has no git config."""
        await client_with_service_setup.post("/namespaces/no_git_ns")

        response = await client_with_service_setup.post(
            "/namespaces/no_git_ns/sync-from-git",
        )

        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "does not have github_repo_path configured" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_sync_from_git_no_git_branch(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git fails when namespace has no git_branch configured."""
        await client_with_service_setup.post("/namespaces/no_branch_ns")
        await client_with_service_setup.patch(
            "/namespaces/no_branch_ns/git",
            json={"github_repo_path": "myorg/myrepo"},
        )

        response = await client_with_service_setup.post(
            "/namespaces/no_branch_ns/sync-from-git",
        )

        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert "does not have git_branch configured" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_sync_from_git_branch_not_found(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git fails when the configured branch doesn't exist in the repo."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_service_setup.post("/namespaces/sync_test2")
        await client_with_service_setup.patch(
            "/namespaces/sync_test2/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "deleted-branch"},
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(
                side_effect=GitHubServiceError(
                    "Ref 'deleted-branch' not found in repository 'myorg/myrepo'",
                    http_status_code=400,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/sync_test2/sync-from-git",
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert "not found" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_sync_from_git_empty_repo(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git fails when no YAML files found."""
        await client_with_service_setup.post("/namespaces/empty_sync")
        await client_with_service_setup.patch(
            "/namespaces/empty_sync/git",
            json={"github_repo_path": "myorg/emptyrepo", "git_branch": "main"},
        )

        # Empty tarball with no YAML files
        tarball = create_mock_tarball({})

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/empty_sync/sync-from-git",
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert (
                "No node or hierarchy definitions found" in response.json()["message"]
            )

    @pytest.mark.asyncio
    async def test_sync_from_git_source_records_branch_and_sha(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test that source metadata always records the configured branch and resolved SHA."""
        await client_with_service_setup.post("/namespaces/sha_sync")
        await client_with_service_setup.patch(
            "/namespaces/sha_sync/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        node_yaml = """
name: ${prefix}sha_test
node_type: source
description: Test
catalog: default
schema_: test
table: test
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball({"sha_test.yaml": node_yaml})

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(
                return_value="abc123def456789012345678901234567890abcd",
            )
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/sha_sync/sync-from-git",
            )

            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["status"] == "success"
            assert data["source"]["branch"] == "main"
            assert (
                data["source"]["commit_sha"]
                == "abc123def456789012345678901234567890abcd"
            )

    @pytest.mark.asyncio
    async def test_sync_from_git_with_git_path(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git respects git_path subdirectory."""
        await client_with_service_setup.post("/namespaces/path_sync")
        await client_with_service_setup.patch(
            "/namespaces/path_sync/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "definitions/metrics",
            },
        )

        node_yaml = """
name: ${prefix}metric_source
node_type: source
description: Test
catalog: default
schema_: test
table: test
columns:
  - name: id
    type: int
"""
        # File is inside the git_path subdirectory
        tarball = create_mock_tarball(
            {
                "definitions/metrics/metric_source.yaml": node_yaml,
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/path_sync/sync-from-git",
            )

            assert response.status_code == HTTPStatus.OK
            assert response.json()["status"] == "success"

    @pytest.mark.asyncio
    async def test_sync_from_git_empty_archive(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git fails when the downloaded archive extracts to nothing."""
        await client_with_service_setup.post("/namespaces/empty_archive_ns")
        await client_with_service_setup.patch(
            "/namespaces/empty_archive_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        # Build a tarball with no entries at all (no root directory)
        tar_buffer = io.BytesIO()
        with tarfile.open(fileobj=tar_buffer, mode="w:gz"):
            pass
        tar_buffer.seek(0)
        empty_tarball = tar_buffer.read()

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=empty_tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/empty_archive_ns/sync-from-git",
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert "Failed to extract archive" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_sync_from_git_invalid_git_path(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git fails when git_path subdirectory doesn't exist in the repo."""
        await client_with_service_setup.post("/namespaces/bad_path_ns")
        await client_with_service_setup.patch(
            "/namespaces/bad_path_ns/git",
            json={
                "github_repo_path": "myorg/myrepo",
                "git_branch": "main",
                "git_path": "nonexistent/subdir",
            },
        )

        # Tarball has no "nonexistent/subdir" directory
        tarball = create_mock_tarball(
            {"some_other_dir/node.yaml": "name: foo\nnode_type: source\n"},
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/bad_path_ns/sync-from-git",
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert "nonexistent/subdir" in response.json()["message"]
            assert "not found in repository" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_sync_from_git_skips_dj_yaml(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git skips dj.yaml project files."""
        await client_with_service_setup.post("/namespaces/dj_yaml_ns")
        await client_with_service_setup.patch(
            "/namespaces/dj_yaml_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        node_yaml = """
name: ${prefix}real_source
node_type: source
description: Real node
catalog: default
schema_: test
table: test_table
columns:
  - name: id
    type: int
"""
        # dj.yaml has a name field but should be skipped
        dj_yaml = "name: my_project\nversion: 1\n"
        tarball = create_mock_tarball(
            {
                "dj.yaml": dj_yaml,
                "real_source.yaml": node_yaml,
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(
                return_value=("Alice Smith", "alice@example.com"),
            )
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/dj_yaml_ns/sync-from-git",
            )

            assert response.status_code == HTTPStatus.OK
            # Only the real node should be deployed, not the dj.yaml content
            results = response.json()["results"]
            node_names = [r["name"] for r in results]
            assert not any("my_project" in n for n in node_names)

    @pytest.mark.asyncio
    async def test_sync_from_git_skips_yaml_without_name(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git silently skips YAML files that aren't dicts with a 'name' key."""
        await client_with_service_setup.post("/namespaces/noname_yaml_ns")
        await client_with_service_setup.patch(
            "/namespaces/noname_yaml_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        node_yaml = """
name: ${prefix}valid_source
node_type: source
description: Valid node
catalog: default
schema_: test
table: test_table
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball(
            {
                "valid_source.yaml": node_yaml,
                "list_file.yaml": "- item1\n- item2\n",  # list, not a dict
                "no_name.yaml": "key: value\nother: stuff\n",  # dict without 'name'
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/noname_yaml_ns/sync-from-git",
            )

            # Only the valid node should be deployed
            assert response.status_code == HTTPStatus.OK
            assert len(response.json()["results"]) >= 1

    @pytest.mark.asyncio
    async def test_sync_from_git_skips_invalid_yaml(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git logs a warning and skips unparseable YAML files."""
        await client_with_service_setup.post("/namespaces/bad_yaml_ns")
        await client_with_service_setup.patch(
            "/namespaces/bad_yaml_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        node_yaml = """
name: ${prefix}good_source
node_type: source
description: Good node
catalog: default
schema_: test
table: test_table
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball(
            {
                "good_source.yaml": node_yaml,
                "broken.yaml": "key: [\nunclosed bracket: bad yaml",  # malformed YAML
            },
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/bad_yaml_ns/sync-from-git",
            )

            # The valid node should still be deployed despite the broken file
            assert response.status_code == HTTPStatus.OK
            assert len(response.json()["results"]) >= 1

    @pytest.mark.asyncio
    async def test_sync_from_git_download_fails(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git returns 400 when archive download raises GitHubServiceError."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_service_setup.post("/namespaces/dl_fail_ns")
        await client_with_service_setup.patch(
            "/namespaces/dl_fail_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(
                side_effect=GitHubServiceError(
                    "Repository not found or access denied",
                    http_status_code=404,
                ),
            )
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/dl_fail_ns/sync-from-git",
            )

            assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
            assert "Failed to fetch from git" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_sync_from_git_orchestrator_raises(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git propagates exceptions from the deployment orchestrator."""
        await client_with_service_setup.post("/namespaces/orch_fail_ns")
        await client_with_service_setup.patch(
            "/namespaces/orch_fail_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        node_yaml = """
name: ${prefix}orch_source
node_type: source
description: Test
catalog: default
schema_: test
table: test_table
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball({"orch_source.yaml": node_yaml})

        with (
            patch(
                "datajunction_server.api.git_sync.GitHubService",
            ) as mock_github_class,
            patch(
                "datajunction_server.api.git_sync.DeploymentOrchestrator",
            ) as mock_orch_class,
        ):
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(return_value=(None, None))
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            mock_orch = MagicMock()
            mock_orch.execute = AsyncMock(
                side_effect=RuntimeError("Unexpected deploy failure"),
            )
            mock_orch_class.return_value = mock_orch

            with pytest.raises(RuntimeError, match="Unexpected deploy failure"):
                await client_with_service_setup.post(
                    "/namespaces/orch_fail_ns/sync-from-git",
                )

    @pytest.mark.asyncio
    async def test_sync_from_git_commit_author_fetch_fails(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Test sync-from-git proceeds normally when get_commit_author raises GitHubServiceError."""
        from datajunction_server.internal.git.github_service import GitHubServiceError

        await client_with_service_setup.post("/namespaces/author_fail_ns")
        await client_with_service_setup.patch(
            "/namespaces/author_fail_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        node_yaml = """
name: ${prefix}author_source
node_type: source
description: Test
catalog: default
schema_: test
table: test_table
columns:
  - name: id
    type: int
"""
        tarball = create_mock_tarball({"author_source.yaml": node_yaml})

        with patch(
            "datajunction_server.api.git_sync.GitHubService",
        ) as mock_github_class:
            mock_github = MagicMock()
            mock_github.resolve_ref_to_sha = AsyncMock(return_value="abc123")
            mock_github.get_commit_author = AsyncMock(
                side_effect=GitHubServiceError(
                    "Could not fetch commit",
                    http_status_code=500,
                ),
            )
            mock_github.download_archive = AsyncMock(return_value=tarball)
            mock_github_class.return_value = mock_github

            response = await client_with_service_setup.post(
                "/namespaces/author_fail_ns/sync-from-git",
            )

            # Deployment should still succeed without author info
            assert response.status_code == HTTPStatus.OK
            data = response.json()
            assert data["status"] == "success"
            assert data["source"]["commit_author_name"] is None
            assert data["source"]["commit_author_email"] is None

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("raw_dates_source")
    async def test_sync_from_git_hierarchy_only_push_applies_hierarchies(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Hierarchy-only pushes (no node changes) must not be silently dropped.

        Regression test for: _setup_hierarchies was gated on plan.to_deploy,
        so a push with only hierarchy changes never applied them.
        Two pushes: first creates the dimension nodes, second has only a hierarchy.
        """
        await client_with_service_setup.post("/namespaces/hier_only_ns")
        await client_with_service_setup.patch(
            "/namespaces/hier_only_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        # Single-dimension node — same node referenced at two grains
        # (single-dimension hierarchies skip the inter-level link check)
        dim_date_yaml = """
name: ${prefix}dim_date
node_type: dimension
query: "SELECT date_id, month_id FROM default.raw_dates"
primary_key: [date_id]
"""
        # First push: create the dimension node
        first_tarball = create_mock_tarball({"dim_date.yaml": dim_date_yaml})
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha000")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=first_tarball)
            mock_cls.return_value = mock_gh
            r = await client_with_service_setup.post(
                "/namespaces/hier_only_ns/sync-from-git",
            )
            assert r.status_code == HTTPStatus.OK, r.text

        # Second push: same node YAML (no node changes) plus a new hierarchy
        hierarchy_yaml = """
type: hierarchy
name: hier_only_date_hierarchy
levels:
  - name: month
    dimension_node: hier_only_ns.dim_date
    grain_columns: [month_id]
  - name: day
    dimension_node: hier_only_ns.dim_date
    grain_columns: [date_id]
"""
        second_tarball = create_mock_tarball(
            {
                "dim_date.yaml": dim_date_yaml,
                "hier_only_date_hierarchy.yaml": hierarchy_yaml,
            },
        )
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha001")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=second_tarball)
            mock_cls.return_value = mock_gh
            response = await client_with_service_setup.post(
                "/namespaces/hier_only_ns/sync-from-git",
            )

        assert response.status_code == HTTPStatus.OK, response.text
        hier_response = await client_with_service_setup.get(
            "/hierarchies/hier_only_ns.hier_only_date_hierarchy",
        )
        assert hier_response.status_code == HTTPStatus.OK
        data = hier_response.json()
        assert data["name"] == "hier_only_ns.hier_only_date_hierarchy"
        assert len(data["levels"]) == 2

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("raw_dates_source")
    async def test_sync_from_git_hierarchy_with_single_level_rejected(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """A hierarchy YAML with fewer than 2 levels must be rejected, not silently accepted.

        Regression test for: HierarchySpec.levels had no min_length=2 constraint,
        allowing 1-level hierarchies that POST /hierarchies correctly rejects.
        """
        await client_with_service_setup.post("/namespaces/single_level_ns")
        await client_with_service_setup.patch(
            "/namespaces/single_level_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        # Hierarchy with only one level — invalid per HierarchyCreateRequest rules
        hierarchy_yaml = """
type: hierarchy
name: bad_hierarchy
levels:
  - name: only_level
    dimension_node: single_level_ns.dim_date
    grain_columns: [date_id]
"""
        node_yaml = """
name: ${prefix}dim_date
node_type: dimension
query: "SELECT date_id FROM default.raw_dates"
primary_key: [date_id]
"""
        tarball = create_mock_tarball(
            {
                "dim_date.yaml": node_yaml,
                "bad_hierarchy.yaml": hierarchy_yaml,
            },
        )

        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha002")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=tarball)
            mock_cls.return_value = mock_gh

            await client_with_service_setup.post(
                "/namespaces/single_level_ns/sync-from-git",
            )

        # The deployment itself may succeed (node deploys), but the hierarchy must not be created
        hier_response = await client_with_service_setup.get(
            "/hierarchies/single_level_ns.bad_hierarchy",
        )
        assert hier_response.status_code == HTTPStatus.NOT_FOUND

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("raw_dates_source")
    async def test_sync_from_git_hierarchies_in_subdirectory_are_loaded(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Hierarchy files nested under hierarchies/ subdirectories must be loaded.

        Regression test for: hierarchy loop used glob() (depth-1 only) while the
        node exclusion used is_relative_to() (recursive), causing files at
        hierarchies/subdir/foo.yaml to be silently dropped from both collections.
        """
        await client_with_service_setup.post("/namespaces/nested_hier_ns")
        await client_with_service_setup.patch(
            "/namespaces/nested_hier_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        node_yaml = """
name: ${prefix}dim_date
node_type: dimension
query: "SELECT date_id, month_id, year_id FROM default.raw_dates"
primary_key: [date_id]
"""
        hierarchy_yaml = """
type: hierarchy
name: nested_date_hierarchy
levels:
  - name: year
    dimension_node: nested_hier_ns.dim_date
    grain_columns: [year_id]
  - name: month
    dimension_node: nested_hier_ns.dim_date
    grain_columns: [year_id, month_id]
  - name: day
    dimension_node: nested_hier_ns.dim_date
    grain_columns: [year_id, month_id, date_id]
"""
        # Hierarchy YAML is inside a subdirectory (no longer requires hierarchies/ dir)
        tarball = create_mock_tarball(
            {
                "dim_date.yaml": node_yaml,
                "time/nested_date_hierarchy.yaml": hierarchy_yaml,
            },
        )

        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha003")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=tarball)
            mock_cls.return_value = mock_gh

            response = await client_with_service_setup.post(
                "/namespaces/nested_hier_ns/sync-from-git",
            )

        assert response.status_code == HTTPStatus.OK, response.text
        # Hierarchy must have been parsed and is present in the response
        hier_response = await client_with_service_setup.get(
            "/hierarchies/nested_hier_ns.nested_date_hierarchy",
        )
        assert hier_response.status_code == HTTPStatus.OK
        assert hier_response.json()["name"] == "nested_hier_ns.nested_date_hierarchy"

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("raw_dates_source")
    async def test_sync_from_git_hierarchy_update_replaces_levels(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """A second push that changes an existing hierarchy's levels must update it.

        Exercises the update branch of _setup_hierarchies (clear + re-add), not just create.
        """
        await client_with_service_setup.post("/namespaces/hier_update_ns")
        await client_with_service_setup.patch(
            "/namespaces/hier_update_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        dim_yaml = """
name: ${prefix}dim_date
node_type: dimension
query: "SELECT date_id, month_id FROM default.raw_dates"
primary_key: [date_id]
"""
        v1_hierarchy_yaml = """
type: hierarchy
name: updateable_hierarchy
display_name: Old Display Name
description: Old description
levels:
  - name: month
    dimension_node: hier_update_ns.dim_date
    grain_columns: [month_id]
  - name: day
    dimension_node: hier_update_ns.dim_date
    grain_columns: [date_id]
"""
        # First push: create hierarchy with 2 levels
        first_tarball = create_mock_tarball(
            {
                "dim_date.yaml": dim_yaml,
                "updateable_hierarchy.yaml": v1_hierarchy_yaml,
            },
        )
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha010")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=first_tarball)
            mock_cls.return_value = mock_gh
            r = await client_with_service_setup.post(
                "/namespaces/hier_update_ns/sync-from-git",
            )
            assert r.status_code == HTTPStatus.OK, r.text

        data = (
            await client_with_service_setup.get(
                "/hierarchies/hier_update_ns.updateable_hierarchy",
            )
        ).json()
        assert len(data["levels"]) == 2

        # Second push: updated hierarchy with 3 levels (add year)
        v2_hierarchy_yaml = """
type: hierarchy
name: updateable_hierarchy
display_name: New Display Name
description: New description
levels:
  - name: year
    dimension_node: hier_update_ns.dim_date
    grain_columns: [year_id]
  - name: month
    dimension_node: hier_update_ns.dim_date
    grain_columns: [month_id]
  - name: day
    dimension_node: hier_update_ns.dim_date
    grain_columns: [date_id]
"""
        v2_dim_yaml = """
name: ${prefix}dim_date
node_type: dimension
query: "SELECT date_id, month_id, year_id FROM default.raw_dates"
primary_key: [date_id]
"""
        second_tarball = create_mock_tarball(
            {
                "dim_date.yaml": v2_dim_yaml,
                "updateable_hierarchy.yaml": v2_hierarchy_yaml,
            },
        )
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha011")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=second_tarball)
            mock_cls.return_value = mock_gh
            r = await client_with_service_setup.post(
                "/namespaces/hier_update_ns/sync-from-git",
            )
            assert r.status_code == HTTPStatus.OK, r.text

        data = (
            await client_with_service_setup.get(
                "/hierarchies/hier_update_ns.updateable_hierarchy",
            )
        ).json()
        assert len(data["levels"]) == 3
        assert [lvl["name"] for lvl in data["levels"]] == ["year", "month", "day"]
        assert data["display_name"] == "New Display Name"
        assert data["description"] == "New description"

        # Third push: same levels, no display_name/description — covers the
        # spec.display_name is None and spec.description is None branches in _setup_hierarchies
        v3_hierarchy_yaml = """
type: hierarchy
name: updateable_hierarchy
levels:
  - name: year
    dimension_node: hier_update_ns.dim_date
    grain_columns: [year_id]
  - name: month
    dimension_node: hier_update_ns.dim_date
    grain_columns: [month_id]
  - name: day
    dimension_node: hier_update_ns.dim_date
    grain_columns: [date_id]
"""
        third_tarball = create_mock_tarball(
            {
                "dim_date.yaml": v2_dim_yaml,
                "updateable_hierarchy.yaml": v3_hierarchy_yaml,
            },
        )
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha012")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=third_tarball)
            mock_cls.return_value = mock_gh
            r = await client_with_service_setup.post(
                "/namespaces/hier_update_ns/sync-from-git",
            )
            assert r.status_code == HTTPStatus.OK, r.text

        data = (
            await client_with_service_setup.get(
                "/hierarchies/hier_update_ns.updateable_hierarchy",
            )
        ).json()
        assert len(data["levels"]) == 3

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("raw_dates_source")
    async def test_sync_from_git_hierarchy_files_not_treated_as_nodes(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Files under hierarchies/ must be excluded from node deployment.

        A hierarchy YAML has a 'name' key, so without the exclusion it would be
        picked up as a node spec and cause a deployment error.
        """
        await client_with_service_setup.post("/namespaces/hier_excl_ns")
        await client_with_service_setup.patch(
            "/namespaces/hier_excl_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        dim_yaml = """
name: ${prefix}dim_date
node_type: dimension
query: "SELECT date_id, month_id FROM default.raw_dates"
primary_key: [date_id]
"""
        # Hierarchy YAML has type: hierarchy — routed to hierarchy path, not node path
        hierarchy_yaml = """
type: hierarchy
name: excl_test_hierarchy
levels:
  - name: month
    dimension_node: hier_excl_ns.dim_date
    grain_columns: [month_id]
  - name: day
    dimension_node: hier_excl_ns.dim_date
    grain_columns: [date_id]
"""
        tarball = create_mock_tarball(
            {
                "dim_date.yaml": dim_yaml,
                "excl_test_hierarchy.yaml": hierarchy_yaml,
            },
        )

        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha020")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=tarball)
            mock_cls.return_value = mock_gh
            response = await client_with_service_setup.post(
                "/namespaces/hier_excl_ns/sync-from-git",
            )

        assert response.status_code == HTTPStatus.OK, response.text
        results = response.json()["results"]
        # Only the dim_date node should appear in deployment results — not the hierarchy
        result_names = [r["name"] for r in results]
        assert not any("excl_test_hierarchy" in n for n in result_names)
        # Hierarchy was still deployed correctly via the hierarchy path
        hier_response = await client_with_service_setup.get(
            "/hierarchies/hier_excl_ns.excl_test_hierarchy",
        )
        assert hier_response.status_code == HTTPStatus.OK

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("raw_dates_source")
    async def test_sync_from_git_invalid_hierarchy_preserves_existing(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """Failing hierarchy validation must NOT delete the pre-existing hierarchy.

        Regression test for: deletion was staged before validation, so a fully-
        invalid push would wipe the existing hierarchy from the namespace before
        discovering the spec was broken.
        """
        await client_with_service_setup.post("/namespaces/hier_preserve_ns")
        await client_with_service_setup.patch(
            "/namespaces/hier_preserve_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        # First push: create a valid hierarchy (single-dimension, no link check needed)
        dim_yaml = """
name: ${prefix}dim_date
node_type: dimension
query: "SELECT date_id, month_id FROM default.raw_dates"
primary_key: [date_id]
"""
        valid_hierarchy_yaml = """
type: hierarchy
name: existing_hier
levels:
  - name: month
    dimension_node: hier_preserve_ns.dim_date
    grain_columns: [month_id]
  - name: day
    dimension_node: hier_preserve_ns.dim_date
    grain_columns: [date_id]
"""
        first_tarball = create_mock_tarball(
            {
                "dim_date.yaml": dim_yaml,
                "existing_hier.yaml": valid_hierarchy_yaml,
            },
        )
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha_preserve_001")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=first_tarball)
            mock_cls.return_value = mock_gh
            r = await client_with_service_setup.post(
                "/namespaces/hier_preserve_ns/sync-from-git",
            )
            assert r.status_code == HTTPStatus.OK, r.text

        # Confirm hierarchy was created
        assert (
            await client_with_service_setup.get(
                "/hierarchies/hier_preserve_ns.existing_hier",
            )
        ).status_code == HTTPStatus.OK

        # Second push: a hierarchy spec that references a nonexistent dimension node
        # (will fail validation) — the existing hierarchy must survive.
        invalid_hierarchy_yaml = """
type: hierarchy
name: existing_hier
levels:
  - name: level_a
    dimension_node: hier_preserve_ns.nonexistent_dim
    grain_columns: [col_a]
  - name: level_b
    dimension_node: hier_preserve_ns.nonexistent_dim
    grain_columns: [col_b]
"""
        second_tarball = create_mock_tarball(
            {
                "existing_hier.yaml": invalid_hierarchy_yaml,
            },
        )
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha_preserve_002")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=second_tarball)
            mock_cls.return_value = mock_gh
            r2 = await client_with_service_setup.post(
                "/namespaces/hier_preserve_ns/sync-from-git",
            )
            assert r2.status_code == HTTPStatus.OK, r2.text

        # The existing hierarchy must still be present (validation failure = no delete)
        survive_response = await client_with_service_setup.get(
            "/hierarchies/hier_preserve_ns.existing_hier",
        )
        assert survive_response.status_code == HTTPStatus.OK

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("raw_dates_source")
    async def test_sync_from_git_node_type_hierarchy_routed_to_nodes(
        self,
        client_with_service_setup: AsyncClient,
    ):
        """A YAML with both type: hierarchy AND node_type must be routed to nodes, not hierarchies.

        Regression test for: the routing check only tested spec.get("type") == "hierarchy"
        without verifying the absence of node_type, so a node YAML that happened to set
        type: hierarchy (a valid node field) would be misrouted to the hierarchy path.
        """
        await client_with_service_setup.post("/namespaces/routing_test_ns")
        await client_with_service_setup.patch(
            "/namespaces/routing_test_ns/git",
            json={"github_repo_path": "myorg/myrepo", "git_branch": "main"},
        )

        # A YAML that has BOTH type: hierarchy AND node_type: dimension
        # This should be treated as a node spec, not a hierarchy spec.
        ambiguous_yaml = """
name: ${prefix}dim_with_type
node_type: dimension
type: hierarchy
query: "SELECT date_id FROM default.raw_dates"
primary_key: [date_id]
"""
        tarball = create_mock_tarball({"dim_with_type.yaml": ambiguous_yaml})
        with patch("datajunction_server.api.git_sync.GitHubService") as mock_cls:
            mock_gh = MagicMock()
            mock_gh.resolve_ref_to_sha = AsyncMock(return_value="sha_routing_001")
            mock_gh.get_commit_author = AsyncMock(
                return_value=("Bot", "bot@example.com"),
            )
            mock_gh.download_archive = AsyncMock(return_value=tarball)
            mock_cls.return_value = mock_gh
            response = await client_with_service_setup.post(
                "/namespaces/routing_test_ns/sync-from-git",
            )

        assert response.status_code == HTTPStatus.OK, response.text
        results = response.json()["results"]
        result_names = [r["name"] for r in results]
        # The spec must have been routed to the node path, not ignored as a hierarchy
        assert any("dim_with_type" in n for n in result_names)


class TestHierarchySpecRenderedName:
    """Unit tests for HierarchySpec.rendered_name double-prefix guard."""

    def test_rendered_name_no_double_prefix(self):
        """HierarchySpec.rendered_name must not double-prefix an already-qualified name.

        Regression test for: rendered_name blindly prepended namespace+SEPARATOR without
        checking whether the name already started with that prefix.
        """
        from datajunction_server.models.deployment import HierarchySpec

        spec = HierarchySpec(
            name="common.date_hier",
            levels=[
                {"name": "year", "dimension_node": "common.year_dim"},
                {"name": "month", "dimension_node": "common.month_dim"},
            ],
        )
        spec.namespace = "common"
        assert spec.rendered_name == "common.date_hier"

    def test_rendered_name_adds_prefix_when_missing(self):
        """rendered_name should still prefix an unqualified name."""
        from datajunction_server.models.deployment import HierarchySpec

        spec = HierarchySpec(
            name="date_hier",
            levels=[
                {"name": "year", "dimension_node": "common.year_dim"},
                {"name": "month", "dimension_node": "common.month_dim"},
            ],
        )
        spec.namespace = "common"
        assert spec.rendered_name == "common.date_hier"

    def test_rendered_name_with_prefix_placeholder(self):
        """rendered_name resolves ${prefix} when present in name."""
        from datajunction_server.models.deployment import HierarchySpec

        spec = HierarchySpec(
            name="${prefix}date_hier",
            levels=[
                {"name": "year", "dimension_node": "common.year_dim"},
                {"name": "month", "dimension_node": "common.month_dim"},
            ],
        )
        spec.namespace = "common"
        assert spec.rendered_name == "common.date_hier"

    def test_rendered_name_no_namespace(self):
        """rendered_name returns bare name when namespace is not set."""
        from datajunction_server.models.deployment import HierarchySpec

        spec = HierarchySpec(
            name="date_hier",
            levels=[
                {"name": "year", "dimension_node": "common.year_dim"},
                {"name": "month", "dimension_node": "common.month_dim"},
            ],
        )
        assert spec.rendered_name == "date_hier"

    def test_deployment_spec_skips_namespace_injection_when_already_set(self):
        """set_namespaces must not overwrite a namespace that is already set on a HierarchySpec."""
        from datajunction_server.models.deployment import DeploymentSpec, HierarchySpec

        spec = HierarchySpec(
            name="other.date_hier",
            levels=[
                {"name": "year", "dimension_node": "other.year_dim"},
                {"name": "month", "dimension_node": "other.month_dim"},
            ],
        )
        spec.namespace = "other"
        deployment = DeploymentSpec(namespace="common", nodes=[], hierarchies=[spec])
        # Namespace was already set to "other"; set_namespaces must not overwrite it
        assert deployment.hierarchies[0].namespace == "other"
