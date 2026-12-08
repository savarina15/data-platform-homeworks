#!/usr/bin/env bash
# Уборка: запускать только после загрузки и проверки
set -euo pipefail
source /usr/cloudberry-db/cloudberry-env.sh
psql -X -w -v ON_ERROR_STOP=1 -h team-05-nn -U team37 -d idp -c 'DROP EXTERNAL TABLE IF EXISTS team37.team37_ext;'
rm -f /srv/gpfdist/team37/taxi_small.csv
ls -la /srv/gpfdist/team37/
