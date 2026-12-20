#!/bin/sh
# Fresh volumes get Inventory/CDC and Stock View roles from their entrypoints.
# Reuse those roles and never rotate existing application passwords.
set -eu
export PGCONNECT_TIMEOUT=10

provision() {
    # Existing volumes may predate the current admin password. If both
    # objects exist, the schema step below checks the real app credentials.
    ready=$(PGPASSWORD="$INVENTORY_DB_PASSWORD" psql -XAt -v ON_ERROR_STOP=1 \
        -h inventory-postgres -U "$INVENTORY_DB_USER" -d "$INVENTORY_DB_NAME" \
        -v app_role="$1" -v app_db="$2" <<'SQL'
SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = :'app_role')
   AND EXISTS (SELECT FROM pg_database WHERE datname = :'app_db');
SQL
    )
    if [ "$ready" = t ]; then
        return
    fi
    export APP_PASSWORD="$3"
    PGPASSWORD="$LOCAL_POSTGRES_ADMIN_PASSWORD" psql -Xq -v ON_ERROR_STOP=1 \
        -h inventory-postgres -U inventory_admin -d postgres \
        -v app_role="$1" -v app_db="$2" <<'SQL'
\getenv app_password APP_PASSWORD
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'app_role', :'app_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'app_role')
\gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'app_db', :'app_role')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'app_db')
\gexec
GRANT CONNECT ON DATABASE :"app_db" TO :"app_role";
SQL
    unset APP_PASSWORD
}

apply_schema() {
    echo "Checking schema for $2"
    PGPASSWORD="$4" psql -Xq -v ON_ERROR_STOP=1 -1 -h "$1" -d "$2" -U "$3" \
        -f "/schemas/$5.sql"
}

provision payment_user payment_db "$PAYMENT_DB_PASSWORD"
provision notification_user notification_db "$NOTIFICATION_DB_PASSWORD"
apply_schema inventory-postgres "$INVENTORY_DB_NAME" "$INVENTORY_DB_USER" "$INVENTORY_DB_PASSWORD" inventory
apply_schema inventory-postgres payment_db payment_user "$PAYMENT_DB_PASSWORD" payment
apply_schema inventory-postgres notification_db notification_user "$NOTIFICATION_DB_PASSWORD" notification
apply_schema stock-view-postgres "$STOCK_VIEW_DB_NAME" "$STOCK_VIEW_DB_USER" "$STOCK_VIEW_DB_PASSWORD" stock_view
