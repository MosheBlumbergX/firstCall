#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
need docker
need java
docker info >/dev/null 2>&1 || die "Docker is not running"
ok "Prerequisites OK: docker, java $(java -version 2>&1 | head -1)"
