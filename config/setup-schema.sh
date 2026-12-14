#!/bin/sh
# Creates the Temporal schemas (persistence and SQL Visibility) on PostgreSQL 16,
# plus an empty database for the demo's own metrics (tfdp_app).
# Safe to run again: "create" and "setup-schema" fail harmlessly when the database exists.
set -eu
T="temporal-sql-tool --plugin postgres12 --ep tfdp-postgres -u temporal -p 5432"
S=/etc/temporal/schema/postgresql/v12
$T --db temporal create || true
$T --db temporal setup-schema -v 0.0 || true
$T --db temporal update-schema -d $S/temporal/versioned
$T --db temporal_visibility create || true
$T --db temporal_visibility setup-schema -v 0.0 || true
$T --db temporal_visibility update-schema -d $S/visibility/versioned
$T --db tfdp_app create || true
echo "schema ready"
