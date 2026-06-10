#!/usr/bin/env bash
# End-to-end live test: cluster approval flow + writable FUSE mount.
set -u
export PATH=$PATH:/usr/local/go/bin GOPATH=/root/go
cd /root/workspace/blockaid

say(){ echo; echo "==== $* ===="; }
fail(){ echo "FAIL: $*"; CLEAN; exit 1; }

export A=/tmp/nA B=/tmp/nB C=/tmp/nC MNT=/tmp/poolmnt
CLEAN(){
  pkill -x blockstack 2>/dev/null
  sleep 1
  fusermount3 -u "$MNT" 2>/dev/null
}
CLEAN
rm -rf "$A" "$B" "$C" "$MNT"; mkdir -p "$MNT"

go build -o blockstack . || fail "build"

say "init admin A, join B(maintainer) C(contributor)"
BLOCKSTACK_HOME=$A ./blockstack init --name testpool --port 4001 --ctrl 7654 || fail "init"
CID=$(BLOCKSTACK_HOME=$A python3 -c "import json;print(json.load(open('$A/config.json'))['cluster']['cluster_id'])")
echo "cluster id = $CID"
BLOCKSTACK_HOME=$B ./blockstack join --cluster "$CID" --role maintainer  --port 4002 --ctrl 7655 || fail "join B"
BLOCKSTACK_HOME=$C ./blockstack join --cluster "$CID" --role contributor --port 4003 --ctrl 7656 || fail "join C"

say "launch daemons detached (A mounts pool read-write at $MNT)"
setsid bash -c "BLOCKSTACK_HOME=$A exec ./blockstack start --mount $MNT" >/tmp/lA.log 2>&1 </dev/null &
setsid bash -c "BLOCKSTACK_HOME=$B exec ./blockstack start"            >/tmp/lB.log 2>&1 </dev/null &
setsid bash -c "BLOCKSTACK_HOME=$C exec ./blockstack start"            >/tmp/lC.log 2>&1 </dev/null &
disown -a
sleep 9

say "admin sees pending join requests"
BLOCKSTACK_HOME=$A ./blockstack requests || fail "requests"

say "approve B and C by node name"
BN=$(python3 -c "import json;print(json.load(open('$B/config.json'))['node_name'])")
CN=$(python3 -c "import json;print(json.load(open('$C/config.json'))['node_name'])")
BLOCKSTACK_HOME=$A ./blockstack approve "$BN" || fail "approve B"
BLOCKSTACK_HOME=$A ./blockstack approve "$CN" || fail "approve C"

say "wait for B and C to poll + activate"
for i in $(seq 1 12); do
  bact=$(python3 -c "import json;c=json.load(open('$B/config.json'))['cluster'];print(c.get('status')=='approved' and bool(c.get('pool_key')))")
  cact=$(python3 -c "import json;c=json.load(open('$C/config.json'))['cluster'];print(c.get('status')=='approved' and bool(c.get('pool_key')))")
  [ "$bact" = "True" ] && [ "$cact" = "True" ] && break
  sleep 2
done
echo "B activated=$bact  C activated=$cact"
[ "$bact" = "True" ] || fail "B never activated"
[ "$cact" = "True" ] || fail "C never activated"

say "WRITE-THROUGH: drop a file into A's mount dir"
echo "hello from the writable mount $(date +%s)" > "$MNT/mountwrite.txt" || fail "write into mount"
sync; sleep 4
echo "--- mount listing ---"; ls -la "$MNT"
echo "--- A ls ---";  BLOCKSTACK_HOME=$A ./blockstack ls

say "B sees the mount-written file via gossip and can fetch+decrypt it"
sleep 3
BLOCKSTACK_HOME=$B ./blockstack ls
BLOCKSTACK_HOME=$B ./blockstack get mountwrite.txt --out /tmp/got_b.txt || fail "B get"
echo "B fetched: [$(cat /tmp/got_b.txt)]"
grep -q "hello from the writable mount" /tmp/got_b.txt || fail "B content mismatch"

say "READ-THROUGH: put a file on B, read it back through A's mount with cat"
echo "uploaded-on-B payload xyz" > /tmp/bfile.txt
BLOCKSTACK_HOME=$B ./blockstack put /tmp/bfile.txt --name bfile.txt || fail "B put"
sleep 4
echo "--- cat through mount ---"
cat "$MNT/bfile.txt" || fail "cat through mount"
grep -q "uploaded-on-B payload xyz" "$MNT/bfile.txt" || fail "mount read content mismatch"

say "ROLE GATE through mount: contributor C cannot write"
# C is contributor (storage-only). Mount C and attempt a write -> expect failure.
export CMNT=/tmp/cmnt; fusermount3 -u "$CMNT" 2>/dev/null; rm -rf "$CMNT"; mkdir -p "$CMNT"
pkill -x blockstack >/dev/null 2>&1; sleep 1; fusermount3 -u "$MNT" 2>/dev/null
# restart all, with C mounting
setsid bash -c "BLOCKSTACK_HOME=$A exec ./blockstack start"            >/tmp/lA.log 2>&1 </dev/null &
setsid bash -c "BLOCKSTACK_HOME=$B exec ./blockstack start"            >/tmp/lB.log 2>&1 </dev/null &
setsid bash -c "BLOCKSTACK_HOME=$C exec ./blockstack start --mount $CMNT" >/tmp/lC.log 2>&1 </dev/null &
disown -a; sleep 8
echo "--- C mount listing (should show pool files read-only) ---"; ls -la "$CMNT"
if echo "should be denied" > "$CMNT/illegal.txt" 2>/tmp/cerr.txt; then
  fail "contributor write through mount SUCCEEDED (should be denied)"
else
  echo "contributor write correctly denied: $(cat /tmp/cerr.txt)"
fi

say "ALL CHECKS PASSED"
fusermount3 -u "$CMNT" 2>/dev/null
CLEAN
echo "DONE"
