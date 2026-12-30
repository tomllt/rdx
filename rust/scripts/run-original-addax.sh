#!/bin/sh
set -e
SCRIPT_DIR="$(cd -- "$(dirname "$0")" >/dev/null 2>&1 && pwd -P)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/../.." && pwd -P)"
ADDAX_BIN="$REPO_ROOT/reference/addax-dist/bin/addax.sh"
if [ ! -f "$ADDAX_BIN" ]; then
  echo "Addax distribution not built at $ADDAX_BIN" >&2
  exit 127
fi
export JAVA_OPTS="${JAVA_OPTS:-} -XX:-UsePerfData"
exec sh "$ADDAX_BIN" "$@"
