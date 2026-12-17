#!/usr/bin/env bash
# Provision the shared template databases on a Postgres the caller started.
#
# Usage: provision_templates.sh <dump_dir>
#
# If <dump_dir> holds a complete set of dumps from an earlier build, restore
# them and verify the result. Otherwise (or if restoring or verifying fails)
# build the templates from scratch with the populate scripts, then write the
# dumps to <dump_dir> so a CI cache can keep them. Running the suite never
# depends on the dumps being usable: the fallback is always a real build.
#
# Env: DJ_PG_PORT (default 5432) and DJ_PG_CONTAINER (default: the container
# publishing that port). Dumps are taken and restored with the tools inside
# that container, so their version always matches the server's.
set -euo pipefail

DUMP_DIR=${1:?usage: provision_templates.sh <dump_dir>}
PORT=${DJ_PG_PORT:-5432}
PG="postgresql://dj:dj@localhost:$PORT"
PGX="postgresql+psycopg://dj:dj@localhost:$PORT"
TEMPLATES="template_all_examples template_preaggs template_dimension_links"
cd "$(dirname "$0")/../.."

CID=${DJ_PG_CONTAINER:-$(docker ps -q --filter "publish=$PORT" 2>/dev/null | head -1 || true)}
if [ -n "$CID" ]; then
  pgtool() { docker exec -i "$CID" "$@"; }
else
  export PGHOST=localhost PGPORT=$PORT PGPASSWORD=dj
  pgtool() { "$@"; }
fi

sql() { psql "$PG/$1" -v ON_ERROR_STOP=1 -Atc "$2"; }

# One line per template that a wrong or partial restore would change.
fingerprint() {
  for t in $TEMPLATES; do
    echo "$t $(sql "$t" "SELECT (SELECT count(*) FROM node), (SELECT count(*) FROM pre_aggregation), (SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public')")"
  done
}

# The suite refuses to run unless each template has its marker row on `dj`.
markers_present() {
  for t in $TEMPLATES; do
    [ "$(sql dj "SELECT count(*) FROM test_template_status WHERE template_name = '$t'")" = 1 ] || return 1
  done
}

reset_databases() {
  for t in $TEMPLATES; do sql dj "DROP DATABASE IF EXISTS $t" >/dev/null; done
  sql dj "DROP TABLE IF EXISTS test_template_status" >/dev/null
}

ensure_role() {
  sql dj "DO \$\$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'readonly_user') THEN CREATE ROLE readonly_user WITH LOGIN PASSWORD 'readonly'; END IF; END \$\$" >/dev/null
}

restore() {
  for f in $TEMPLATES marker; do [ -s "$DUMP_DIR/$f.dump" ] || return 1; done
  [ -s "$DUMP_DIR/fingerprint.txt" ] || return 1
  # `set -e` is off inside an `if`, so each step has to bail out itself.
  reset_databases || return 1
  for t in $TEMPLATES; do
    sql dj "CREATE DATABASE $t" >/dev/null || return 1
    pgtool pg_restore -U dj --exit-on-error -d "$t" <"$DUMP_DIR/$t.dump" || return 1
  done
  pgtool pg_restore -U dj --exit-on-error -d dj <"$DUMP_DIR/marker.dump" || return 1
  markers_present || return 1
  [ "$(fingerprint)" = "$(cat "$DUMP_DIR/fingerprint.txt")" ]
}

build() {
  reset_databases
  sql dj "CREATE DATABASE template_all_examples" >/dev/null
  uv run python tests/helpers/populate_template.py "$PGX/template_all_examples"

  sql dj "CREATE DATABASE template_preaggs TEMPLATE template_all_examples" >/dev/null
  uv run python tests/helpers/populate_preaggs_template.py "$PGX/template_preaggs"

  sql dj "CREATE DATABASE template_dimension_links" >/dev/null
  uv run python tests/helpers/populate_template.py \
    "$PGX/template_dimension_links" COMPLEX_DIMENSION_LINK
}

# Best effort: a failed save must not fail a build that just succeeded.
save() {
  local tmp
  tmp=$(mktemp -d)
  {
    for t in $TEMPLATES; do pgtool pg_dump -U dj -Fc "$t" >"$tmp/$t.dump"; done
    pgtool pg_dump -U dj -Fc -t test_template_status dj >"$tmp/marker.dump"
    fingerprint >"$tmp/fingerprint.txt"
  } || { echo "could not save template dumps; continuing without"; rm -rf "$tmp"; return 0; }
  mkdir -p "$DUMP_DIR"
  mv -f "$tmp"/* "$DUMP_DIR"/
  rmdir "$tmp"
}

ensure_role
if restore; then
  echo "Restored templates from $DUMP_DIR"
  exit 0
fi
echo "Building templates from scratch"
build
markers_present
save
