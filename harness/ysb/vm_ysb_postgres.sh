#!/usr/bin/env bash
# usage: vm_ysb_postgres.sh DEV.sql DEV.csv GATE.sql GATE.csv
set -euo pipefail
DSQL=$(readlink -f $1); DCSV=$(readlink -f $2); GSQL=$(readlink -f $3); GCSV=$(readlink -f $4)
if ! command -v postgresql-setup > /dev/null; then
  for v in 16 15 17; do sudo dnf install -y -q postgresql$v-server postgresql$v > /dev/null 2>&1 && break; done
fi
command -v psql > /dev/null || { echo "PostgreSQL could not be installed"; exit 1; }
PGD=/var/lib/pgsql/data
sudo test -f $PGD/PG_VERSION || sudo postgresql-setup --initdb > /dev/null
sudo sed -i -E 's/^(host[[:space:]]+all[[:space:]]+all[[:space:]]+(127\.0\.0\.1\/32|::1\/128)[[:space:]]+)[a-z0-9-]+/\1scram-sha-256/' $PGD/pg_hba.conf
sudo grep -qE "^listen_addresses" $PGD/postgresql.conf || echo "listen_addresses = 'localhost'" | sudo tee -a $PGD/postgresql.conf > /dev/null
sudo systemctl enable postgresql > /dev/null 2>&1; sudo systemctl restart postgresql
for i in $(seq 30); do sudo -u postgres psql -qtAc "SELECT 1" > /dev/null 2>&1 && break; sleep 1; done
su_psql() { (cd /tmp && sudo -u postgres psql -v ON_ERROR_STOP=1 -qtA "$@"); }
sudo mkdir -p /etc/ysb && sudo chmod 755 /etc/ysb
GPW=$(sudo sed -n 's/^password=//p' /etc/ysb/gate.properties 2>/dev/null || true)
[[ -n $GPW ]] || GPW=$(python3 -c "import secrets; print(secrets.token_hex(16))")
for r in "ysb ysb" "ysb_gate $GPW"; do set -- $r
  su_psql -c "DO \$\$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$1') THEN CREATE ROLE $1 LOGIN; END IF; END \$\$;"
  su_psql -c "ALTER ROLE $1 LOGIN PASSWORD '$2'" > /dev/null
done
for d in "ysb_dev ysb" "ysb_gate ysb_gate"; do set -- $d
  su_psql -c "SELECT 1 FROM pg_database WHERE datname = '$1'" | grep -q 1 || (cd /tmp && sudo -u postgres createdb -O $2 $1)
done
su_psql -c "REVOKE CONNECT ON DATABASE ysb_gate FROM PUBLIC" -c "GRANT CONNECT ON DATABASE ysb_gate TO ysb_gate" > /dev/null
printf 'url=jdbc:postgresql://localhost:5432/ysb_dev\nuser=ysb\npassword=ysb\n' | sudo tee /etc/ysb/dev.properties > /dev/null
printf 'url=jdbc:postgresql://localhost:5432/ysb_gate\nuser=ysb_gate\npassword=%s\n' "$GPW" | sudo tee /etc/ysb/gate.properties > /dev/null
sudo chown root:root /etc/ysb/dev.properties; sudo chmod 644 /etc/ysb/dev.properties
sudo chown root:ec2-user /etc/ysb/gate.properties; sudo chmod 640 /etc/ysb/gate.properties
load() {
  PGPASSWORD=$3 psql -h localhost -U $2 -d $1 -v ON_ERROR_STOP=1 -q -f $4 > /dev/null
  local got want n
  got=$(PGPASSWORD=$3 psql -h localhost -U $2 -d $1 -tAc "COPY (SELECT x FROM (SELECT ad_id || ',' || campaign_id AS x FROM campaigns) t ORDER BY x COLLATE \"C\") TO STDOUT" | sha256sum | cut -c1-64)
  want=$(tail -n +2 $5 | LC_ALL=C sort | sha256sum | cut -c1-64)
  n=$(PGPASSWORD=$3 psql -h localhost -U $2 -d $1 -tAc "SELECT count(*) FROM campaigns")
  [[ $got == $want && $n == 1000 ]] && echo "postgres: $1.campaigns $n rows, identical to $(basename $5)" \
    || { echo "postgres: $1.campaigns differs from $(basename $5) ($n rows)"; exit 1; }
}
load ysb_dev ysb ysb $DSQL $DCSV
load ysb_gate ysb_gate "$GPW" $GSQL $GCSV
PGPASSWORD=ysb psql -h localhost -U ysb -d ysb_gate -tAc "SELECT 1" > /dev/null 2>&1 && { echo "postgres: role ysb CAN connect to ysb_gate"; exit 1; }
if id exp1agent > /dev/null 2>&1; then
  sudo -u exp1agent cat /etc/ysb/gate.properties > /dev/null 2>&1 && { echo "postgres: exp1agent CAN read /etc/ysb/gate.properties"; exit 1; }
fi
echo "postgres: ysb_gate closed to role ysb and to exp1agent ($(PGPASSWORD=ysb psql -h localhost -U ysb -d ysb_dev -tAc 'SHOW server_version'))"
