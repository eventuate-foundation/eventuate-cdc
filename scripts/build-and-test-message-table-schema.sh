#! /bin/bash -e

# Runs a message table schema change test against a new database
# Usage: build-and-test-message-table-schema.sh mysqlBinlog|mssqlPolling|postgresWal ColumnReordering|Recreation

READER=${1?"usage: $0 mysqlBinlog|mssqlPolling|postgresWal ColumnReordering|Recreation"}
CHANGE=${2?"usage: $0 mysqlBinlog|mssqlPolling|postgresWal ColumnReordering|Recreation"}

# Capitalised without Bash 4's ${READER^}, so that it works with macOS's Bash 3.2
./scripts/_run-against-stack.sh "${READER}MessageTable" "test$(echo "${READER:0:1}" | tr '[:lower:]' '[:upper:]')${READER:1}MessageTable${CHANGE}"
