"""
Keeps feature branches from starting workflows or backfills.
"""

from http import HTTPStatus

from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.errors import DJInvalidInputException
from datajunction_server.internal.namespaces import get_git_info_for_namespace
from datajunction_server.utils import SEPARATOR


async def is_branch_node(session: AsyncSession, node_name: str) -> bool:
    """
    Whether the node lives in a git branch other than the default one.
    """
    if SEPARATOR not in node_name:
        return False
    namespace = node_name.rsplit(SEPARATOR, 1)[0]
    git_info = await get_git_info_for_namespace(session, namespace)
    return git_info is not None and not git_info["is_default_branch"]


async def reject_on_branch(session: AsyncSession, node_name: str, action: str) -> None:
    """
    Raise a 400 when the node is on a non-default branch.
    """
    if await is_branch_node(session, node_name):
        raise DJInvalidInputException(
            message=f"{action} is not allowed on `{node_name}`: "
            "it is on a non-default branch.",
            http_status_code=HTTPStatus.BAD_REQUEST,
        )
