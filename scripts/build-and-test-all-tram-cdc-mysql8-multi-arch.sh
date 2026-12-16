#! /bin/bash -e

# Tests the multi-arch image EVENTUATE_CDC_SERVICE_MULTI_ARCH_IMAGE
./scripts/_build-and-test-all-tram-cdc.sh Mysql8BinlogMultiArch Kafka ActiveMQ RabbitMQ Redis
