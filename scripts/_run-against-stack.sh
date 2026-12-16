#! /bin/bash -e

# Starts the stack of a dockerCompose configuration, runs Gradle against it, such as a test variant's task, and stops it
# Usage: _run-against-stack.sh <dockerCompose configuration> <gradle arguments>...

CONFIGURATION=${1?"usage: $0 <dockerCompose configuration> <gradle arguments>..."}
shift

# The CDC service's Dockerfile copies eventuate-cdc-service-*SNAPSHOT.jar, which would match a jar left by an earlier version too
./gradlew :eventuate-cdc-service:clean testClasses

./gradlew "${CONFIGURATION}ComposeDown"
./gradlew "${CONFIGURATION}ComposeUp"

./gradlew "$@"

./gradlew "${CONFIGURATION}ComposeDown"
