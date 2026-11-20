#!/bin/sh
set -eu

psql --set ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set api_password="$RADAR_POSTGRES_RADAR_API_PASSWORD" \
  --set index_password="$RADAR_POSTGRES_RADAR_INDEX_PASSWORD" \
  --set alert_password="$RADAR_POSTGRES_RADAR_ALERT_PASSWORD" \
  --set provision_password="$RADAR_POSTGRES_RADAR_PROVISION_PASSWORD" <<'SQL'
CREATE ROLE radar_api LOGIN PASSWORD :'api_password';
CREATE ROLE radar_index LOGIN PASSWORD :'index_password';
CREATE ROLE radar_alert LOGIN PASSWORD :'alert_password';
CREATE ROLE radar_provision LOGIN NOSUPERUSER NOCREATEROLE PASSWORD :'provision_password';
CREATE ROLE radar_definer NOLOGIN BYPASSRLS;
GRANT radar_definer TO radar_provision;
ALTER DATABASE radar OWNER TO radar_provision;
REVOKE ALL ON DATABASE radar FROM PUBLIC;
GRANT CONNECT ON DATABASE radar TO radar_api, radar_index, radar_alert;
SQL
