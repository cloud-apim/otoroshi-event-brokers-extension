#!/usr/bin/env bash
# Assembles the extension jar, links it into the dev otoroshi and nudges otoroshi into reloading it.
# An assembly and not a plain package: the rabbitmq and mqtt clients are not on otoroshi's classpath.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
OTOROSHI="${OTOROSHI_HOME:-$HERE/../otoroshi/otoroshi}"
JAR="$HERE/target/scala-3.8.4/otoroshi-event-brokers-extension-assembly_3-dev.jar"
LINK="$OTOROSHI/lib/vendor-event-brokers.jar"

# the front of Events Studio is not committed: the assembly refuses to run without it
(cd "$HERE/ui/events-studio" && ([ -d node_modules ] || npm install --no-audit --no-fund) && npm run build)
(cd "$HERE" && sbt assembly)

if [ -e "$LINK" ] && [ ! -L "$LINK" ]; then
  echo "$LINK exists and is not a symlink, leaving it alone" >&2
  exit 1
fi
if [ "$(readlink "$LINK" 2>/dev/null)" != "$JAR" ]; then
  ln -sfn "$JAR" "$LINK"
  echo "linked $LINK -> $JAR"
fi

date > "$OTOROSHI/app/reload.diff"
