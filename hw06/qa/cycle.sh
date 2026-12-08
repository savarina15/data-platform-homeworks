#!/usr/bin/env bash
# Run on the Cloudberry host. All database calls are serial.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
scripts=$here/../../hw06-cloudberry/scripts
mode=${1:-}
report=${2:-}
case "$mode" in full|verify|loaded|clean) ;; *) echo 'Usage: cycle.sh {full|verify|loaded|clean} NEW_REPORT' >&2; exit 2;; esac
[[ -n $report && $# == 2 ]] || exit 2
umask 077
(set -C; : > "$report") || exit 2
# Preserve the runner and tee statuses, and flush evidence before returning.
fail(){ echo "FAIL: $*" >&2; exit 1; }
missing(){ echo "NOT TESTED: $*" >&2; exit 2; }
source_csv=/srv/gpfdist/taxi_small.csv
team_dir=/srv/gpfdist/team37
file=$team_dir/${TEAM_CSV_NAME:-taxi_small.csv}
PREPARE=${PREPARE:-$scripts/01_prepare.sh}
EXTERNAL=${EXTERNAL:-$scripts/02_external.sql}
LOAD=${LOAD:-$scripts/load_taxi.sql}
ANALYTICS=${ANALYTICS:-$scripts/analytics.sql}
CLEANUP=${CLEANUP:-$scripts/03_cleanup.sh}
db(){ psql -X -w -v ON_ERROR_STOP=1 -At -F '|' -U team37 -d idp "$@"; }
component(){
  echo "RUN $1"
  case "$1" in *.sql) db -f "$1";; *.sh) bash "$1";; esac
}
absent(){ [[ $(db -c "select to_regclass('team37.$1') is null") == t ]]; }
cleanup_check(){
  absent team37_ext || fail 'external relation still exists'
  [[ -d $team_dir && -x $team_dir ]] || missing 'team directory inaccessible'
  [[ ! -e $file && ! -L $file ]] || fail "temporary CSV still present: $file"
  echo 'PASS cleanup: external table and team CSV absent'
}
run(){
  [[ ${TEAM_CSV_NAME:-taxi_small.csv} =~ ^[[:alnum:]_-][[:alnum:]_.-]*\.csv$ ]] || fail 'invalid team CSV basename'
  export PGHOST="${PGHOST:-team-05-nn}" PGCONNECT_TIMEOUT=12
  export PGOPTIONS="-c search_path=team37,pg_catalog -c statement_timeout=600000"
  command -v psql >/dev/null || missing 'psql missing; source cloudberry-env.sh'
  local identity rows bytes ext internal stage
  identity=$(db -c 'select current_user,current_database()')
  [[ $identity == 'team37|idp' ]] || fail "unexpected session $identity"
  echo "PASS connection $identity"
  if [[ $mode == clean ]]; then cleanup_check; return; fi
  [[ -r $source_csv ]] || missing "$source_csv unreadable"
  # Standard CSV parser counts records (including quoted embedded newlines).
  rows=$(python3 - "$source_csv" <<'PY'
import csv, sys
with open(sys.argv[1], newline='', encoding='utf-8-sig') as f:
    records = csv.reader(f, strict=True)
    header = next(records)
    if not any('pickup' in c.lower() for c in header):
        sys.exit('Unrecognized taxi CSV header')
    n = 0
    for row in records:
        if len(row) != len(header): sys.exit('Malformed CSV record')
        n += 1
    print(n)
PY
)
  bytes=$(stat -c %s -- "$source_csv")
  [[ $rows -gt 0 && $bytes -le 1000000000 ]] || fail 'empty input or size limit'
  echo "PASS source csv_records=$rows csv_bytes=$bytes (header excluded)"
  if [[ $mode == full ]]; then
    for stage in PREPARE EXTERNAL LOAD ANALYTICS CLEANUP; do
      [[ -n ${!stage:-} && -f ${!stage} && -r ${!stage} ]] || missing "set $stage to a reviewed team script"
      case "${!stage}" in *.sql|*.sh) ;; *) missing "unsupported $stage script";; esac
    done
    for stage in team37_taxi team37_daily team37_ext; do absent "$stage" || fail "existing $stage; use verify/loaded"; done
    [[ -d $team_dir && -x $team_dir && ! -e $file && ! -L $file ]] || fail 'team file exists or directory inaccessible'
    component "$PREPARE"
    component "$EXTERNAL"
  fi
  if [[ $mode != loaded ]]; then
    cmp -s -- "$source_csv" "$file" || fail 'team CSV differs or unavailable'
    local uri
    uri=$(db -c "
      SELECT options.option_value
      FROM pg_catalog.pg_foreign_table AS ext
      CROSS JOIN LATERAL pg_catalog.pg_options_to_table(ext.ftoptions) AS options
      WHERE ext.ftrelid='team37.team37_ext'::regclass
        AND options.option_name='location_uris'
        AND 'is_writable=false'=ANY(ext.ftoptions)")
    [[ $uri == "gpfdist://team-05-en:8081/team37/${file##*/}" ]] || fail "unexpected external gpfdist URI: $uri"
    echo "PASS gpfdist=$uri"
    ext=$(db -c "select count(*) from team37.team37_ext")
    [[ $ext == "$rows" ]] || fail "external=$ext expected=$rows"
    echo "PASS external=$ext; team CSV identical"
  fi
  if [[ $mode == full ]]; then component "$LOAD"; fi
  internal=$(db -c 'select count(*) from team37.team37_taxi')
  [[ $internal == "$rows" ]] || fail "internal=$internal expected=$rows"
  echo "PASS internal=$internal"
  if [[ $mode == full ]]; then
    component "$ANALYTICS"
  else
    component "$scripts/analytics_queries.sql"
  fi
  db -v pickup="${PICKUP:-pickup_day}" -v revenue="${REVENUE:-amount_cents}" \
     -v distance="${DISTANCE:-trip_distance}" -v zone="${PICKUP_ZONE:-pickup_zone_id}" \
     -v zone_key="${ZONE_KEY:-location_id}" -v day="${DAY:-trip_date}" -v trips="${TRIPS:-trip_count}" \
     -v daily_rev="${DAILY_REVENUE:-revenue_cents}" -v avg_dist="${AVG_DISTANCE:-avg_distance}" -f "$here/check.sql"
  if [[ $mode == full ]]; then component "$CLEANUP"; cleanup_check; fi
  echo "PASS requested stages: $mode"
}
# A pipeline subshell retains errexit; do not invoke run in an if/|| condition.
run 2>&1 | tee -a -- "$report"
