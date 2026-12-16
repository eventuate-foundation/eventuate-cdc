#! /bin/bash -e

# Runs the end-to-end tests against the unified CDC service, which reads MySQL, Postgres with polling and Postgres with WAL at once.
# Each pass's ComposeUp restarts the CDC service with the pass's Spring profiles

PASSES="MysqlBinlog PostgresPolling PostgresWal"

# The MysqlBinlog pass runs against its parent's stack, whose CDC service has no extra Spring profiles
compose_configuration() {
  if [ "$2" = MysqlBinlog ] ; then
    echo "$1"
  else
    echo "$1$2"
  fi
}

./gradlew testClasses

./gradlew unifiedComposeDown

for pass in $PASSES ; do
  ./gradlew "$(compose_configuration unified "$pass")ComposeUp"
  ./gradlew "testUnified${pass}"
done

./scripts/wait-for-services.sh localhost readers/MYSQLREADER/finished "8099"
./scripts/wait-for-services.sh localhost readers/POSTGRESPOLLINGREADER/finished "8099"
./scripts/wait-for-services.sh localhost readers/POSTGRESWALREADER/finished "8099"

./gradlew unifiedComposeDown

# A new stack, whose databases generate the IDs
for pass in $PASSES ; do
  ./gradlew "$(compose_configuration unifiedDbId "$pass")ComposeUp"
  ./gradlew "testUnifiedDbId${pass}"
done

./gradlew unifiedDbIdComposeDown
