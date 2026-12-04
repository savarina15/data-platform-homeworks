#!/usr/bin/env bash
# Проверка подключения и копирование CSV в каталог команды
set -euo pipefail
source /usr/cloudberry-db/cloudberry-env.sh
psql -X -w -v ON_ERROR_STOP=1 -h team-05-nn -U team37 -d idp -c 'SELECT current_user, current_database();'
install -m 644 /srv/gpfdist/taxi_small.csv /srv/gpfdist/team37/taxi_small.csv
cmp /srv/gpfdist/taxi_small.csv /srv/gpfdist/team37/taxi_small.csv
ls -l /srv/gpfdist/team37/
