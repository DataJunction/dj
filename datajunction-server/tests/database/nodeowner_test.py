import pytest
import pytest_asyncio
from sqlalchemy import event, select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import selectinload
from sqlalchemy.ext.asyncio import AsyncSession

import datajunction_server.sql.parsing.types as ct
from datajunction_server.database.node import Column, Node, NodeRevision, NodeType
from datajunction_server.database.nodeowner import NodeOwner
from datajunction_server.database.user import OAuthProvider, User


@pytest_asyncio.fixture
async def user(session: AsyncSession) -> User:
    """
    A user fixture.
    """
    user = User(
        username="testuser",
        oauth_provider=OAuthProvider.BASIC,
    )
    session.add(user)
    await session.commit()
    return user


@pytest_asyncio.fixture
async def another_user(session: AsyncSession) -> User:
    """
    Another user fixture.
    """
    user = User(
        username="anotheruser",
        oauth_provider=OAuthProvider.BASIC,
    )
    session.add(user)
    await session.commit()
    return user


@pytest_asyncio.fixture
async def transform_node(session: AsyncSession, user: User) -> Node:
    """
    A transform node fixture.
    """
    node = Node(
        name="basic.users",
        type=NodeType.TRANSFORM,
        current_version="v1",
        display_name="Users Transform",
        created_by_id=user.id,
    )
    node_revision = NodeRevision(
        node=node,
        name=node.name,
        type=node.type,
        version="v1",
        query="SELECT user_id, username FROM users",
        columns=[
            Column(name="user_id", display_name="ID", type=ct.IntegerType()),
            Column(name="username", type=ct.StringType()),
        ],
        created_by_id=user.id,
    )
    session.add_all([node, node_revision])
    await session.commit()
    return node


@pytest.mark.asyncio
async def test_create_node_owner(
    session: AsyncSession,
    user: User,
    transform_node: Node,
):
    # This node initially has no owners
    await session.refresh(transform_node, ["owners"])
    assert transform_node.owners == []

    # Assign ownership to the user
    owner_association = NodeOwner(
        user_id=user.id,
        node_id=transform_node.id,
        ownership_type="domain",
    )
    session.add(owner_association)
    await session.commit()
    await session.refresh(owner_association)
    await session.refresh(user)
    await session.refresh(transform_node)

    # Check that the ownership relationship was created correctly
    assert owner_association.user_id == user.id
    assert owner_association.node_id == transform_node.id
    assert owner_association.ownership_type == "domain"

    # Test relationships
    assert owner_association.user.username == user.username
    assert owner_association.node.name == transform_node.name

    await session.refresh(transform_node, ["owners", "owner_associations"])
    assert transform_node.owners == [user]
    assert transform_node.owner_associations == [owner_association]

    await session.refresh(user, ["owned_nodes", "owned_associations"])
    assert user.owned_nodes == [transform_node]
    assert user.owned_associations == [owner_association]


@pytest.mark.asyncio
async def test_remove_node_owner(
    session: AsyncSession,
    user: User,
    transform_node: Node,
):
    # Add the ownership association
    owner_association = NodeOwner(
        user_id=user.id,
        node_id=transform_node.id,
        ownership_type="domain",
    )
    session.add(owner_association)
    await session.commit()

    # Confirm ownership exists
    await session.refresh(transform_node, ["owners", "owner_associations"])
    assert transform_node.owners == [user]
    assert transform_node.owner_associations == [owner_association]

    await session.refresh(user, ["owned_nodes", "owned_associations"])
    assert user.owned_nodes == [transform_node]
    assert user.owned_associations == [owner_association]

    # Delete the association
    await session.delete(owner_association)
    await session.commit()

    # Refresh and confirm it's removed
    await session.refresh(transform_node)
    await session.refresh(user)

    await session.refresh(transform_node, ["owners", "owner_associations"])
    assert transform_node.owners == []
    assert transform_node.owner_associations == []

    await session.refresh(user, ["owned_nodes", "owned_associations"])
    assert user.owned_nodes == []
    assert user.owned_associations == []

    # Optional: double-check DB-level deletion
    result = await session.execute(
        select(NodeOwner).where(
            NodeOwner.user_id == user.id,
            NodeOwner.node_id == transform_node.id,
        ),
    )
    assert result.scalar_one_or_none() is None


@pytest.mark.asyncio
async def test_add_multiple_node_owners(
    session: AsyncSession,
    user: User,
    another_user: User,
    transform_node: Node,
):
    # Initially, no owners
    await session.refresh(transform_node, ["owners", "owner_associations"])
    assert transform_node.owners == []

    # Create multiple associations
    owner_1 = NodeOwner(
        user_id=user.id,
        node_id=transform_node.id,
        ownership_type="domain",
    )
    owner_2 = NodeOwner(
        user_id=another_user.id,
        node_id=transform_node.id,
        ownership_type="technical",
    )

    session.add_all([owner_1, owner_2])
    await session.commit()

    # Refresh node and users
    await session.refresh(transform_node, ["owners", "owner_associations"])
    await session.refresh(user, ["owned_nodes", "owned_associations"])
    await session.refresh(another_user, ["owned_nodes", "owned_associations"])

    # Confirm relationships on node
    owner_usernames = {u.username for u in transform_node.owners}
    assert owner_usernames == {user.username, another_user.username}
    assert len(transform_node.owner_associations) == 2

    # Confirm relationships on users
    assert transform_node in user.owned_nodes
    assert transform_node in another_user.owned_nodes
    assert len(user.owned_associations) == 1
    assert len(another_user.owned_associations) == 1

    # Confirm ownership types
    types = {assoc.ownership_type for assoc in transform_node.owner_associations}
    assert types == {"domain", "technical"}


@pytest.mark.asyncio
async def test_apply_table_owner_records_a_group_principal(
    session: AsyncSession,
    user: User,
    transform_node: Node,
):
    """
    A table owned by a group creates a GROUP principal, not a USER.

    Some catalogs only name a group for a table. Recording it as a USER would
    misstate what it is, and would collide with the group principal that group
    membership sync creates under the same username.
    """
    from datajunction_server.database.user import PrincipalKind
    from datajunction_server.internal.nodes import apply_table_owner
    from datajunction_server.models.table_metadata import TableOwner

    async def save_history(event, session):  # pylint: disable=redefined-outer-name
        session.add(event)

    changed = await apply_table_owner(
        session,
        transform_node,
        TableOwner(
            username="data-eng@example.com",
            email="data-eng@example.com",
            display_name="Data Engineering",
            is_group=True,
        ),
        save_history,
        user,
    )
    assert changed is True

    owner = await User.get_by_username(session, "data-eng@example.com")
    assert owner is not None
    assert owner.kind == PrincipalKind.GROUP
    assert owner.name == "Data Engineering"


@pytest.mark.asyncio
async def test_loading_a_revision_does_not_load_its_creators_owned_nodes(
    session: AsyncSession,
    user: User,
    transform_node: Node,
):
    """
    Loading a node revision loads its creator, but not every node that creator owns.
    """
    session.add(
        NodeOwner(user_id=user.id, node_id=transform_node.id, ownership_type="domain"),
    )
    await session.commit()
    session.expunge_all()

    statements: list[str] = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(Engine, "before_cursor_execute", capture)
    try:
        revision = (
            await session.execute(
                select(NodeRevision).where(NodeRevision.name == "basic.users"),
            )
        ).scalar_one()
        assert revision.created_by.username == "testuser"
    finally:
        event.remove(Engine, "before_cursor_execute", capture)
    assert not [sql for sql in statements if "node_owners" in sql]

    # Callers that need the owned nodes still ask for them explicitly.
    session.expunge_all()
    loaded = (
        await session.execute(
            select(User)
            .where(User.id == user.id)
            .options(selectinload(User.owned_nodes)),
        )
    ).scalar_one()
    assert [owned.name for owned in loaded.owned_nodes] == ["basic.users"]
