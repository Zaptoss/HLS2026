#!/usr/bin/env bash
set -euo pipefail

# Keep the image's defaults and enable materialized views for the lab schema.
sed -ri 's/^materialized_views_enabled: false$/materialized_views_enabled: true/' \
    "$CASSANDRA_CONF/cassandra.yaml"

exec docker-entrypoint.sh cassandra -f
