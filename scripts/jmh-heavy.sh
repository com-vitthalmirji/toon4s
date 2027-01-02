#!/usr/bin/env bash
set -euo pipefail

# Heavy JMH run measures throughput and sample time.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

SBTCMD=(
  sbt -Dsbt.log.noformat=true \
  "jmh/jmh:run -i 5 -wi 5 -r 2s -w 2s -f1 -t1 -bm thrpt,sample -rf json -rff /tmp/jmh.json \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.decode_tabular \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.decode_list \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.decode_nested \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.encode_object"
)

rm -f /tmp/jmh.json
"${SBTCMD[@]}"
