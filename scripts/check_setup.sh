#!/usr/bin/env zsh
# =============================================================================
# check_setup.sh - verify the installation before the first run.
# Prints OK / MISSING for every tool and version the project needs.
# Usage:  ./scripts/check_setup.sh
# =============================================================================
source "${0:A:h}/env.sh"
fail=0
ok()   { echo "  OK       $1"; }
bad()  { echo "  MISSING  $1  ->  $2"; fail=1; }

echo "Project: $PROJECT_DIR"

# Java 21
if [[ -x "$JAVA_HOME/bin/java" ]] && "$JAVA_HOME/bin/java" -version 2>&1 | grep -q '"21'; then
  ok "Java 21        ($JAVA_HOME)"
else
  bad "Java 21" "install JDK 21 (README section 1)"
fi

# Python 3.12 + venv packages
if [[ -x "$PROJECT_DIR/.venv/bin/python" ]]; then
  pyv=$("$PROJECT_DIR/.venv/bin/python" -c 'import sys; print("%d.%d" % sys.version_info[:2])')
  [[ "$pyv" == "3.12" ]] && ok "Python 3.12    (.venv)" || bad "Python 3.12 in .venv (found $pyv)" "rm -rf .venv; python3.12 -m venv .venv"
  pkgs=$("$PROJECT_DIR/.venv/bin/python" -c 'import pyspark, kafka; print(pyspark.__version__, kafka.__version__)' 2>/dev/null)
  if [[ "$pkgs" == "4.2.1 2.2.15" ]]; then ok "PySpark 4.2.1, kafka-python 2.2.15"
  else bad "PySpark 4.2.1 / kafka-python 2.2.15 (found: ${pkgs:-none})" ".venv/bin/pip install -r requirements.txt"; fi
else
  bad ".venv" "python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt"
fi

# Kafka 4.3.2
if [[ -x "$KAFKA_HOME/bin/kafka-topics.sh" ]]; then
  kv=$("$KAFKA_HOME/bin/kafka-topics.sh" --version 2>/dev/null | head -1)
  [[ "$kv" == 4.3.2* ]] && ok "Kafka $kv     ($KAFKA_HOME)" || bad "Kafka 4.3.2 (found $kv)" "re-extract kafka_2.13-4.3.2 to ~/kafka"
else
  bad "Kafka in $KAFKA_HOME" "download kafka_2.13-4.3.2.tgz (README section 1)"
fi

# NiFi 2.13.0
if [[ -x "$NIFI_HOME/bin/nifi.sh" ]]; then
  ls "$NIFI_HOME/lib" | grep -q 'nifi-runtime-2.13.0' && ok "NiFi 2.13.0    ($NIFI_HOME)" \
    || bad "NiFi 2.13.0 (other version in $NIFI_HOME)" "re-extract nifi-2.13.0 to ~/nifi"
else
  bad "NiFi in $NIFI_HOME" "download nifi-2.13.0-bin.zip (README section 1)"
fi

# PostgreSQL 16 client + server login
if command -v psql >/dev/null 2>&1; then
  pv=$(psql --version | awk '{print $3}')
  [[ "$pv" == 16* ]] && ok "psql $pv" || bad "PostgreSQL 16 (found $pv)" "install postgresql 16"
  if pg_isready -h localhost -q; then
    if psql -d postgres -tAc 'SELECT 1' >/dev/null 2>&1; then ok "PostgreSQL login as $PGUSER"
    else bad "PostgreSQL login as $PGUSER" "create the role (README section 1, Postgres user)"; fi
  else
    echo "  --       PostgreSQL server not running (start_all.sh starts it)"
  fi
else
  bad "psql" "install PostgreSQL 16"
fi

# small tools the scripts use
for t in nc curl unzip; do
  command -v $t >/dev/null 2>&1 && ok "$t" || bad "$t" "install $t"
done

echo
if (( fail )); then echo "Fix the MISSING lines, then run this again."; exit 1
else echo "All good. Next: ./scripts/start_all.sh"; fi
