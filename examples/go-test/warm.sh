#!/usr/bin/env bash
set -euo pipefail

# warmGitSync has checked out the target revision in this directory, /ws.
go mod download
go test -run=^$ ./...
