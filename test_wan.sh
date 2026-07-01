#!/usr/bin/env bash
# test_wan.sh — verify WAN-style bootstrap (no mDNS).
# Node B connects to Node A via --bootstrap addr only; no mDNS.
# Proves that --bootstrap + DHT replaces mDNS for peer discovery.
set -euo pipefail

BIN=./blockstack
export PATH=$PATH:/usr/local/go/bin GOPATH=/root/go
go build -o "$BIN" .

A=/tmp/wanA B=/tmp/wanB
rm -rf "$A" "$B"
mkdir -p "$A" "$B"

pkill -x blockstack 2>/dev/null || true
sleep 1

echo "=== init A (admin) ==="
INIT_OUT=$(BLOCKSTACK_HOME=$A $BIN init --name wanpool --port 5301 --ctrl 8401)
echo "$INIT_OUT"
A_PEER=$(echo "$INIT_OUT" | grep "You are admin:" | awk '{print $4}')
BOOTSTRAP="/ip4/127.0.0.1/tcp/5301/p2p/$A_PEER"
echo "Bootstrap addr: $BOOTSTRAP"

echo "=== join B (--no-mdns, bootstrap only) ==="
BLOCKSTACK_HOME=$B $BIN join --cluster "$(python3 -c "import json;print(json.load(open('$A/config.json'))['cluster']['cluster_id'])")" \
    --role maintainer --port 5302 --ctrl 8402

echo "=== start daemons (B uses bootstrap, both --no-mdns) ==="
setsid bash -c "BLOCKSTACK_HOME=$A exec $BIN start --no-mdns" >/tmp/wan_lA.log 2>&1 </dev/null &
sleep 2
setsid bash -c "BLOCKSTACK_HOME=$B exec $BIN start --no-mdns --bootstrap '$BOOTSTRAP'" >/tmp/wan_lB.log 2>&1 </dev/null &
disown -a; sleep 9

echo "=== approve B ==="
BN=$(python3 -c "import json;print(json.load(open('$B/config.json'))['node_name'])")
BLOCKSTACK_HOME=$A $BIN approve "$BN"
sleep 8  # B polls every 6s

echo "=== verify B activated ==="
B_STATUS=$(BLOCKSTACK_HOME=$B $BIN status)
echo "$B_STATUS"
if ! echo "$B_STATUS" | grep -q "approved"; then
    echo "FAIL: B not activated"
    pkill -x blockstack 2>/dev/null || true
    exit 1
fi
echo "PASS: B activated via bootstrap (no mDNS)"

echo "=== A puts a file ==="
echo "wan test data - hello from A" > /tmp/wan_data.txt
BLOCKSTACK_HOME=$A $BIN put /tmp/wan_data.txt --name wan.txt

echo "=== B gets the file (fetches from A without mDNS) ==="
sleep 2
BLOCKSTACK_HOME=$B $BIN get wan.txt --out /tmp/wan_out.txt
if cmp -s /tmp/wan_data.txt /tmp/wan_out.txt; then
    echo "PASS: B fetched wan.txt from A via bootstrap (no mDNS)"
else
    echo "FAIL: content mismatch"
    pkill -x blockstack 2>/dev/null || true
    exit 1
fi

echo "=== B puts a file; A fetches it ==="
echo "response from B" > /tmp/wan_b_data.txt
BLOCKSTACK_HOME=$B $BIN put /tmp/wan_b_data.txt --name wan_b.txt
sleep 2
BLOCKSTACK_HOME=$A $BIN get wan_b.txt --out /tmp/wan_b_out.txt
if cmp -s /tmp/wan_b_data.txt /tmp/wan_b_out.txt; then
    echo "PASS: A fetched wan_b.txt from B"
else
    echo "FAIL: A could not fetch B's file"
    pkill -x blockstack 2>/dev/null || true
    exit 1
fi

echo "=== ls shows both files ==="
BLOCKSTACK_HOME=$A $BIN ls

echo ""
echo "=== ALL WAN BOOTSTRAP TESTS PASSED ==="
pkill -x blockstack 2>/dev/null || true
