#!/usr/bin/env bash
# usage: fetch_jars.sh DIR
set -euo pipefail
D=$(mkdir -p $1 && readlink -f $1); L=$(dirname $(readlink -f $0))/jars.txt
grep -v '^#' $L | while read sum f p; do
  [[ -f $D/$f ]] && echo "$sum  $D/$f" | sha256sum -c --quiet 2>/dev/null && continue
  curl -sfL -o $D/$f https://repo1.maven.org/maven2/$p
  echo "$sum  $D/$f" | sha256sum -c --quiet || { echo "checksum mismatch: $f"; exit 1; }
done
echo "jars OK in $D"
