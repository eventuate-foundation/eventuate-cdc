#! /bin/bash -e

set -o pipefail

SCRIPTS="
./scripts/build-and-test-mysql8.sh
./scripts/build-and-test-mssql-polling.sh
./scripts/build-and-test-postgres-polling.sh
./scripts/build-and-test-postgres-wal.sh
./scripts/build-and-test-database-id-json.sh mysql8
./scripts/build-and-test-database-id-json.sh postgres
./scripts/build-and-test-database-id-json.sh mssql
./scripts/build-and-test-message-table-schema.sh mysqlBinlog ColumnReordering
./scripts/build-and-test-message-table-schema.sh mysqlBinlog Recreation
./scripts/build-and-test-message-table-schema.sh mssqlPolling ColumnReordering
./scripts/build-and-test-message-table-schema.sh mssqlPolling Recreation
./scripts/build-and-test-message-table-schema.sh postgresWal ColumnReordering
./scripts/build-and-test-message-table-schema.sh postgresWal Recreation
./scripts/build-and-test-all-eventuate-local-cdc-mysql8-binlog.sh
./scripts/build-and-test-all-eventuate-local-cdc-postgres-polling.sh
./scripts/build-and-test-all-eventuate-local-cdc-postgres-wal.sh
./scripts/build-and-test-all-tram-cdc-mysql8-binlog.sh
./scripts/build-and-test-all-tram-cdc-mysql8-polling.sh
./scripts/build-and-test-all-tram-cdc-mssql-polling.sh
./scripts/build-and-test-all-tram-cdc-postgres-polling.sh
./scripts/build-and-test-all-tram-cdc-postgres-wal.sh
./scripts/build-and-test-all-cdc-unified.sh
"

date > build-and-test-everything.log

echo "$SCRIPTS" | while read -r script ; do
   [ -z "$script" ] && continue
   echo '****************************************** Running' "$script"
   date >> build-and-test-everything.log
   echo '****************************************** Running' "$script" >> build-and-test-everything.log
   # shellcheck disable=SC2086
   $script | tee -a build-and-test-everything.log
done

echo 'Finished successfully!!!'
