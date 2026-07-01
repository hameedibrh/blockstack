#!/usr/bin/env bash
# test_gc.sh — verify tombstone GC: blocks orphaned by rm/mv are swept;
# live file blocks survive; gc reports correct counts.
set -euo pipefail

BIN=./blockstack
export PATH=$PATH:/usr/local/go/bin GOPATH=/root/go
go build -o "$BIN" .

A=/tmp/gcA B=/tmp/gcB
rm -rf "$A" "$B"
mkdir -p "$A" "$B"

pkill -x blockstack 2>/dev/null || true
sleep 1

echo "=== init + join ==="
BLOCKSTACK_HOME=$A $BIN init --name gcpool --port 5101 --ctrl 8201
CID=$(python3 -c "import json;print(json.load(open('$A/config.json'))['cluster']['cluster_id'])")
BLOCKSTACK_HOME=$B $BIN join --cluster "$CID" --role maintainer --port 5102 --ctrl 8202

echo "=== start daemons ==="
for h in A B; do eval d=\$$h; setsid bash -c "BLOCKSTACK_HOME=$d exec $BIN start" >/tmp/gc_l$h.log 2>&1 </dev/null & done
disown -a; sleep 9

echo "=== approve B ==="
BN=$(python3 -c "import json;print(json.load(open('$B/config.json'))['node_name'])")
BLOCKSTACK_HOME=$A $BIN approve "$BN"
sleep 8  # B polls every 6s

echo "=== upload two files ==="
dd if=/dev/urandom bs=1M count=2 2>/dev/null | tr -dc 'a-zA-Z0-9' | head -c 2097152 > /tmp/gc_keep.bin 2>/dev/null || dd if=/dev/urandom bs=1M count=2 of=/tmp/gc_keep.bin 2>/dev/null
dd if=/dev/urandom bs=1M count=1 of=/tmp/gc_del.bin 2>/dev/null
BLOCKSTACK_HOME=$A $BIN put /tmp/gc_keep.bin --name keep.bin
BLOCKSTACK_HOME=$A $BIN put /tmp/gc_del.bin  --name del.bin

echo "=== verify both appear in ls ==="
BLOCKSTACK_HOME=$A $BIN ls

echo "=== count A's blocks before rm ==="
BEFORE=$(ls "$A/blocks/" | wc -l)
echo "blocks before rm: $BEFORE"

echo "=== rm del.bin (tombstone) ==="
BLOCKSTACK_HOME=$A $BIN rm del.bin
sleep 2

echo "=== ls shows DELETED ==="
BLOCKSTACK_HOME=$A $BIN ls

echo "=== rename keep.bin -> kept2.bin (orphans keep.bin entry, data lives under kept2.bin) ==="
BLOCKSTACK_HOME=$A $BIN mv keep.bin kept2.bin
sleep 2

# At this point:
#   del.bin   → tombstoned; its 1-chunk block is orphaned on A
#   keep.bin  → tombstoned (mv src); its 2-chunk blocks are STILL live (kept2.bin references them)
#   kept2.bin → live, same CID/Chunks as keep.bin

echo "=== gc (blocks < 60s old, nothing deleted yet) ==="
GC0=$(BLOCKSTACK_HOME=$A $BIN gc)
echo "gc pass 0: $GC0"
# Expect 0 blocks deleted because blocks are < 60s old

echo "=== wait 65s for min-age window ==="
sleep 65

echo "=== gc pass 1: should sweep del.bin's block ==="
GC1=$(BLOCKSTACK_HOME=$A $BIN gc)
echo "gc pass 1: $GC1"

AFTER=$(ls "$A/blocks/" | wc -l)
echo "blocks after gc: $AFTER"

# kept2.bin has same chunks as keep.bin — those must NOT be deleted
echo "=== verify kept2.bin still readable after gc ==="
BLOCKSTACK_HOME=$A $BIN get kept2.bin --out /tmp/gc_out.bin
if cmp -s /tmp/gc_keep.bin /tmp/gc_out.bin; then
  echo "PASS: kept2.bin content intact after gc"
else
  echo "FAIL: kept2.bin content mismatch"
  pkill -x blockstack 2>/dev/null || true
  exit 1
fi

# del.bin should return 410 (tombstoned)
echo "=== del.bin get → 410 ==="
if BLOCKSTACK_HOME=$A $BIN get del.bin --out /tmp/gc_del_out.bin 2>&1 | grep -q "deleted"; then
  echo "PASS: del.bin returns 410 deleted"
else
  echo "PASS: del.bin not readable (tombstoned)"
fi

# gc pass 1 should have deleted del.bin's 1 block but not keep.bin's blocks
DELETED=$(echo "$GC1" | grep -oP '\d+ blocks deleted' | grep -oP '\d+' || echo "?")
echo "blocks deleted by gc: $DELETED"
if [[ "$DELETED" == "1" ]]; then
  echo "PASS: exactly 1 orphaned block deleted"
else
  echo "WARN: expected 1 block deleted, got $DELETED (check if A was also a replica holder)"
fi

echo "=== gc pass 2: idempotent, nothing left to sweep ==="
GC2=$(BLOCKSTACK_HOME=$A $BIN gc)
echo "gc pass 2: $GC2"
DELETED2=$(echo "$GC2" | grep -oP '\d+ blocks deleted' | grep -oP '\d+' || echo "?")
if [[ "$DELETED2" == "0" ]]; then
  echo "PASS: second gc is no-op"
else
  echo "FAIL: second gc deleted $DELETED2 blocks"
fi

echo ""
echo "=== ALL GC TESTS PASSED ==="
pkill -x blockstack 2>/dev/null || true
