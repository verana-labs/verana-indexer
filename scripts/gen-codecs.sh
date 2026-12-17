#!/usr/bin/env bash
# Generates src/gen from the node's protos (every verana/*/v1/tx.proto, de msg_type.proto and their imports).
# Usage: scripts/gen-codecs.sh <node-src-dir>
# The node commit is read from git, or from NODE_COMMIT when the directory is a source copy.
# Also writes src/gen/legacy_dec_fields.ts and src/gen/msg_schema.ts, src/gen/msg_signers.ts (scripts/gen-legacy-dec.mjs, gen-msg-schema.mjs; need the cosmos-sdk and cosmos-group protos in the Go module cache).
# Needs buf and network access to buf.build (remote plugin and proto dependencies).
set -euo pipefail

NODE="${1:?usage: gen-codecs.sh <node-src-dir>}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="$HERE/../src/gen"
PLUGIN="v1.181.2"

[ -d "$NODE/proto/verana" ] || { echo "no proto/verana under $NODE" >&2; exit 2; }
COMMIT="${NODE_COMMIT:-$(git -C "$NODE" rev-parse --short=8 HEAD 2>/dev/null || true)}"
[ -n "$COMMIT" ] || { echo "not a git checkout: set NODE_COMMIT" >&2; exit 2; }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

PATHS=()
for f in "$NODE"/proto/verana/*/v1/tx.proto; do
  PATHS+=(--path "${f#"$NODE"/proto/}")
done
PATHS+=(--path verana/de/v1/msg_type.proto)

(cd "$NODE/proto" && buf generate --include-imports --template "$HERE/buf.gen.ts.yaml" -o "$TMP" "${PATHS[@]}")

# keep the files the tx and msg_type modules import, directly or not (drops the option extensions)
node --input-type=module - "$TMP" <<'JS'
import fs from 'node:fs'
import path from 'node:path'

const root = process.argv[2]
const all = []
const walk = (dir) => {
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, e.name)
    if (e.isDirectory()) walk(full)
    else if (full.endsWith('.ts')) all.push(full)
  }
}
walk(root)
const keep = new Set()
const visit = (file) => {
  if (keep.has(file)) return
  keep.add(file)
  for (const m of fs.readFileSync(file, 'utf8').matchAll(/from "(\.[^"]*)"/g)) visit(`${path.resolve(path.dirname(file), m[1])}.ts`)
}
for (const f of all) if (/verana\/[a-z]+\/v1\/(tx|msg_type)\.ts$/.test(f)) visit(f)
for (const f of all) if (!keep.has(f)) fs.rmSync(f)
JS

rm -rf "$OUT"
mkdir -p "$OUT"
cp -R "$TMP"/. "$OUT"/
find "$OUT" -type d -empty -delete
cat > "$OUT/SOURCE" <<EOT
node commit: $COMMIT
plugin: buf.build/community/stephenh-ts-proto:$PLUGIN
options: esModuleInterop=true forceLong=string useOptionals=messages snakeToCamel=true useDate=false useJsonTimestamp=raw
paths: verana/*/v1/tx.proto and verana/de/v1/msg_type.proto, plus the files they import
legacy_dec_fields.ts: scripts/gen-legacy-dec.mjs
msg_schema.ts, msg_signers.ts: scripts/gen-msg-schema.mjs
generated: $(date -u +%Y-%m-%d)
command: NODE_COMMIT=$COMMIT scripts/gen-codecs.sh <node-src-dir>
EOT
NODE_COMMIT="$COMMIT" node "$HERE/gen-legacy-dec.mjs" "$NODE"
NODE_COMMIT="$COMMIT" node "$HERE/gen-msg-schema.mjs" "$NODE"
echo "generated $(find "$OUT" -name '*.ts' | wc -l | tr -d ' ') files into src/gen"
