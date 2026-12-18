"""Convert metricmetadata.unit from the metricunit enum to varchar

Storing the unit as a native Postgres enum meant every new ``MetricUnit``
member needed its own migration (and a painful downgrade, since Postgres
can't drop enum values). The column becomes a plain VARCHAR holding the same
member names (``SECOND``, ``DOLLAR``, ...), so existing rows keep their values
and the Python ``MetricUnit`` enum stays the source of truth for validation.

Revision ID: mu0001varchar
Revises: hb0001heartbeat
Create Date: 2026-12-08 00:00:00.000000

"""

import sqlalchemy as sa
from alembic import op

revision = "mu0001varchar"
down_revision = "hb0001heartbeat"
branch_labels = None
depends_on = None

# The enum values as of the last migration that touched the metricunit type
# (3f8c2b1d4e9a). Used to recreate the type on downgrade.
METRIC_UNIT_VALUES = (
    "UNKNOWN",
    "UNITLESS",
    "PERCENTAGE",
    "PROPORTION",
    "DOLLAR",
    "SECOND",
    "MINUTE",
    "HOUR",
    "DAY",
    "WEEK",
    "MONTH",
    "YEAR",
    "MILLISECOND",
    "BIT",
    "BYTE",
)


def upgrade():
    with op.batch_alter_table("metricmetadata", schema=None) as batch_op:
        batch_op.alter_column(
            "unit",
            existing_type=sa.Enum(*METRIC_UNIT_VALUES, name="metricunit"),
            type_=sa.String(length=255),
            existing_nullable=True,
            postgresql_using="unit::text",
        )
    op.execute("DROP TYPE IF EXISTS metricunit")


def downgrade():
    metricunit = sa.Enum(*METRIC_UNIT_VALUES, name="metricunit")
    metricunit.create(op.get_bind(), checkfirst=True)

    # Units added after this migration have no enum value to map to, so clear
    # them rather than fail the cast.
    values = ", ".join(f"'{value}'" for value in METRIC_UNIT_VALUES)
    op.execute(
        f"UPDATE metricmetadata SET unit = NULL "
        f"WHERE unit IS NOT NULL AND unit NOT IN ({values})",
    )

    with op.batch_alter_table("metricmetadata", schema=None) as batch_op:
        batch_op.alter_column(
            "unit",
            existing_type=sa.String(length=255),
            type_=metricunit,
            existing_nullable=True,
            postgresql_using="unit::metricunit",
        )
