#!/bin/bash
set -euo pipefail
case "${1:-}" in
  namenode)
    if [ ! -f /hadoop/name/current/VERSION ]; then hdfs namenode -format -nonInteractive; fi
    exec hdfs namenode ;;
  datanode) exec hdfs datanode ;;
  resourcemanager) exec yarn resourcemanager ;;
  nodemanager) exec yarn nodemanager ;;
  *) exec "$@" ;;
esac
