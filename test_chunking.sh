#!/usr/bin/env bash
# Live test: content chunking — multi-chunk files, reassembly, per-chunk failover,
# multi-chunk write-through mount.
set -u
export PATH=$PATH:/usr/local/go/bin GOPATH=/root/go
cd /root/workspace/blockaid

say(){ echo; echo "==== $* ===="; }
fail(){ echo "FAIL: $*"; CLEAN; exit 1; }
jq_py(){ python3 -c "import json,sys;print($1)"; }

export A=/tmp/nA B=/tmp/nB C=/tmp/nC MNT=/tmp/poolmnt
CLEAN(){ pkill -x blockstack 2>/dev/null; sleep 1; fusermount3 -u "$MNT" 2>/dev/null; }
CLEAN
rm -rf "$A" "$B" "$C" "$MNT"; mkdir -p "$MNT"

go build -o blockstack . || fail "build"

say "cluster: init A(admin), join B(maintainer) C(maintainer)"
BLOCKSTACK_HOME=$A ./blockstack init --name chunkpool --port 4001 --ctrl 7654 >/dev/null || fail "init"
CID=$(python3 -c "import json;print(json.load(open('$A/config.json'))['cluster']['cluster_id'])")
BLOCKSTACK_HOME=$B ./blockstack join --cluster "$CID" --role maintainer --port 4002 --ctrl 7655 >/dev/null || fail "join B"
BLOCKSTACK_HOME=$C ./blockstack join --cluster "$CID" --role maintainer --port 4003 --ctrl 7656 >/dev/null || fail "join C"

for h in A B C; do eval d=\$$h
  if [ "$h" = "A" ]; then ex="--mount $MNT"; else ex=""; fi
  setsid bash -c "BLOCKSTACK_HOME=$d exec ./blockstack start $ex" >/tmp/l$h.log 2>&1 </dev/null & done
disown -a; sleep 9

BN=$(python3 -c "import json;print(json.load(open('$B/config.json'))['node_name'])")
CN=$(python3 -c "import json;print(json.load(open('$C/config.json'))['node_name'])")
BLOCKSTACK_HOME=$A ./blockstack approve "$BN" >/dev/null || fail "approve B"
BLOCKSTACK_HOME=$A ./blockstack approve "$CN" >/dev/null || fail "approve C"
for i in $(seq 1 12); do
  ba=$(python3 -c "import json;c=json.load(open('$B/config.json'))['cluster'];print(c.get('status')=='approved' and bool(c.get('pool_key')))")
  ca=$(python3 -c "import json;c=json.load(open('$C/config.json'))['cluster'];print(c.get('status')=='approved' and bool(c.get('pool_key')))")
  [ "$ba" = True ] && [ "$ca" = True ] && break; sleep 2
done
[ "$ba" = True ] && [ "$ca" = True ] || fail "members did not activate (B=$ba C=$ca)"
echo "B,C activated"

say "put a 3 MiB random file on A (chunkSize=1MiB -> expect 3 chunks)"
head -c $((3*1024*1024)) /dev/urandom > /tmp/big.bin
SUM=$(sha256sum /tmp/big.bin | awk '{print $1}')
BLOCKSTACK_HOME=$A ./blockstack put /tmp/big.bin --name big.bin >/dev/null || fail "put big"
sleep 3
NCHUNKS=$(python3 -c "import json;e=[x for x in json.load(open('$A/index.json')) if x['name']=='big.bin'][0];print(len(e['chunks']))")
ESIZE=$(python3 -c "import json;e=[x for x in json.load(open('$A/index.json')) if x['name']=='big.bin'][0];print(e['size'])")
ECID=$(python3 -c "import json;e=[x for x in json.load(open('$A/index.json')) if x['name']=='big.bin'][0];print(e['cid'])")
echo "chunks=$NCHUNKS size=$ESIZE cid=${ECID:0:16}…"
[ "$NCHUNKS" = 3 ] || fail "expected 3 chunks, got $NCHUNKS"
[ "$ESIZE" = $((3*1024*1024)) ] || fail "size mismatch"

say "distinct chunk blocks exist on disk (A blocks dir)"
ls -1 "$A/blocks" | grep -v '\.tmp' | wc -l

say "B reassembles the file byte-identical"
BLOCKSTACK_HOME=$B ./blockstack get big.bin --out /tmp/got_big.bin || fail "B get"
GSUM=$(sha256sum /tmp/got_big.bin | awk '{print $1}')
echo "orig=$SUM"; echo "got =$GSUM"
[ "$SUM" = "$GSUM" ] || fail "reassembled content differs"

say "PER-CHUNK FAILOVER: holders are [A,B]; kill A(uploader), C fetches every chunk from B"
HOLDERS=$(python3 -c "import json;e=[x for x in json.load(open('$A/index.json')) if x['name']=='big.bin'][0];print(' '.join(h[-6:] for h in e['holders']))")
echo "holders(tail)=$HOLDERS"
# kill node A only (match its listen port via its log is hard; kill by home is not possible -> kill all, restart B,C)
pkill -x blockstack >/dev/null 2>&1; sleep 1; fusermount3 -u "$MNT" 2>/dev/null
setsid bash -c "BLOCKSTACK_HOME=$B exec ./blockstack start" >/tmp/lB.log 2>&1 </dev/null &
setsid bash -c "BLOCKSTACK_HOME=$C exec ./blockstack start" >/tmp/lC.log 2>&1 </dev/null &
disown -a; sleep 7   # A stays DOWN (not a holder-only test: A was holder, now offline; B still holds)
rm -f /tmp/got_c.bin
BLOCKSTACK_HOME=$C ./blockstack get big.bin --out /tmp/got_c.bin || fail "C get with A offline"
CSUM=$(sha256sum /tmp/got_c.bin | awk '{print $1}')
[ "$SUM" = "$CSUM" ] || fail "C failover content differs"
echo "C reassembled identical with A offline (served by B) ✓"

say "MULTI-CHUNK WRITE-THROUGH MOUNT: remount on B, write 2.5 MiB into mount"
pkill -x blockstack >/dev/null 2>&1; sleep 1
setsid bash -c "BLOCKSTACK_HOME=$A exec ./blockstack start" >/tmp/lA.log 2>&1 </dev/null &
setsid bash -c "BLOCKSTACK_HOME=$B exec ./blockstack start --mount $MNT" >/tmp/lB.log 2>&1 </dev/null &
setsid bash -c "BLOCKSTACK_HOME=$C exec ./blockstack start" >/tmp/lC.log 2>&1 </dev/null &
disown -a; sleep 8
head -c $((2*1024*1024 + 512*1024)) /dev/urandom > /tmp/mw.bin
MWSUM=$(sha256sum /tmp/mw.bin | awk '{print $1}')
cp /tmp/mw.bin "$MNT/mw.bin" || fail "write multi-chunk into mount"
sync; sleep 4
MWCHUNKS=$(python3 -c "import json;e=[x for x in json.load(open('$B/index.json')) if x['name']=='mw.bin'][0];print(len(e['chunks']))")
echo "mount-written file chunks=$MWCHUNKS (expect 3 for 2.5MiB)"
[ "$MWCHUNKS" = 3 ] || fail "expected 3 chunks for 2.5MiB, got $MWCHUNKS"
BLOCKSTACK_HOME=$A ./blockstack get mw.bin --out /tmp/got_mw.bin || fail "A get mount-written"
[ "$MWSUM" = "$(sha256sum /tmp/got_mw.bin | awk '{print $1}')" ] || fail "mount-written reassembly differs"
echo "A reassembled mount-written multi-chunk file identical ✓"

say "ALL CHUNKING CHECKS PASSED"
CLEAN
echo DONE
