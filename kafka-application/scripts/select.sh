#!/usr/bin/env bash
# Source this file in each terminal. Optional project and env filename override defaults.
case "${1:-}" in
  local) export STACK_MODE=local COMPOSE_PROJECT_NAME="${2:-nt132-kafka-test-4b}" STACK_ENV="${3:-.env.test4b}" ;;
  distributed) export STACK_MODE=distributed COMPOSE_PROJECT_NAME="${2:-nt132-kafka}" STACK_ENV="${3:-.env.vm}" ;;
  *) echo 'source scripts/select.sh local|distributed [project] [env-file]' >&2; return 1 ;;
esac
unset COMPOSE_PROFILES
export MSYS_NO_PATHCONV=1 PYTHONUTF8=1
echo "$STACK_MODE | $COMPOSE_PROJECT_NAME | $STACK_ENV"
