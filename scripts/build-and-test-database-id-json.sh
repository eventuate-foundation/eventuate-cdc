#! /bin/bash -e

# Runs the message table tests against a database that generates the IDs and stores JSON payloads and headers,
# with the application generating the IDs, and then the database
# Usage: build-and-test-database-id-json.sh mysql8|postgres|mssql

case "$1" in
  mysql8) tasks=(testMysql8DbIdJson testMysql8DbIdJsonOutboxId) ;;
  postgres) tasks=(testPostgresDbIdJsonWal testPostgresDbIdJsonWalOutboxId testPostgresDbIdJsonPolling testPostgresDbIdJsonPollingOutboxId) ;;
  mssql) tasks=(testMssqlDbIdJson testMssqlDbIdJsonOutboxId) ;;
  *) echo "usage: $0 mysql8|postgres|mssql" >&2 ; exit 1 ;;
esac

./scripts/_run-against-stack.sh "${1}DbIdJson" "${tasks[@]}"
