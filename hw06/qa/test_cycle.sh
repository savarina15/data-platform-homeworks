#!/usr/bin/env bash
# Offline orchestration regression. No cluster access.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cd "$(dirname "$0")"
sed "s|/srv/gpfdist|$tmp|g" cycle.sh > "$tmp/cycle.sh"
cd "$tmp"
mkdir team37 bin
printf 'pickup,id\n"line\none",1\n' > taxi_small.csv
cat > bin/psql <<'MOCK'
#!/usr/bin/env bash
case "${*: -1}" in
  *current_user*) echo 'team37|idp';;
  *to_regclass*) [[ ! -e "${*: -1}.exists" ]] && echo t || echo f;;
  *pg_exttable*) echo gpfdist://host:8081/team37/taxi_small.csv;;
  *team37_ext) echo 1;;
  *team37_taxi) echo "${N:-1}";;
  *check.sql) exit "${SQL_RC:-0}";;
  ANALYZE*) :;;
  *) exit 99;;
esac
MOCK
chmod +x bin/psql
export PATH="$PWD/bin:$PATH" PREPARE=p.sh EXTERNAL=e.sh LOAD=l.sh ANALYTICS=a.sh CLEANUP=c.sh
echo 'cp taxi_small.csv team37/' > p.sh
for s in e l a; do echo "echo $s >> calls" > "$s.sh"; done
echo 'rm team37/taxi_small.csv' > c.sh
if N=2 bash cycle.sh full mismatch; then exit 1; fi
[[ -f team37/taxi_small.csv && $(cat calls) == $'e\nl' ]]
rm team37/taxi_small.csv
if SQL_RC=3 bash cycle.sh full failedsql; then exit 1; fi
[[ -f team37/taxi_small.csv ]]
rm team37/taxi_small.csv
bash cycle.sh full success
[[ ! -e team37/taxi_small.csv ]]
bash cycle.sh clean final
if bash cycle.sh clean final; then exit 1; fi
touch "select to_regclass('team37.team37_taxi') is null.exists"
if bash cycle.sh full repeat; then exit 1; fi
[[ ! -e team37/taxi_small.csv ]]
echo 'PASS offline shell sequencing and failure gates'
