#! /bin/bash -e

export DATABASE=mysql
export DATABASE_VERSION=8
export MODE=binlog-multi-arch
export READER=MySqlReader

./scripts/_build-and-test-all-tram-cdc.sh
