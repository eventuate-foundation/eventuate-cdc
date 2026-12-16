#! /bin/bash -e

# Runs each broker's tram CDC end-to-end tests against a new stack
# Usage: _build-and-test-all-tram-cdc.sh <stack, such as Mysql8Binlog> <broker, such as Kafka>...

STACK=${1?"usage: $0 <stack> <broker>..."}
shift

for broker in "$@" ; do
  # eventuateio/eventuate-rabbitmq is amd64 only (eventuate-messaging-rabbitmq#19)
  if [[ "$broker" == RabbitMQ ]] && [[ "$(uname -m)" == aarch64 || "$(uname -m)" == arm64 ]] ; then
    echo "Arm platform: skipping $broker"
    continue
  fi
  ./scripts/_run-against-stack.sh "tram${STACK}${broker}" "testTram${STACK}${broker}"
done
