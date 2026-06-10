#!/usr/bin/env bash
# Live test: deletes + renames through CLI and FUSE mount.
#  - CLI rm tombstones a file pool-wide (vanishes from every node's ls + get 410)
#  - CLI mv renames (data stays put; new name fetchable, old gone)
#  - contributor rm/mv denied (403)
#  - FUSE: rm mnt/f (Unlink) and mv mnt/a mnt/b (Rename) propagate to other nodes
set -u
export PATH=$PATH:/usr/local/go/bin GOPATH=/root/go
cd /root/workspace/blockaid

say(){ echo; echo "==== $* ===="; }
fail(){ echo "FAIL: $*"; CLEAN; exit 1; }

export A=/tmp/nA B=/tmp/nB C=/tmp/nC MNT=/tmp/poolmnt
CLEAN(){ pkill -x blockstack 2>/dev/null; sleep 1; fusermount3 -u "$MNT" 2>/dev/null; }
CLEAN
rm -rf "$A" "$B" "$C" "$MNT"; mkdir -p "$MNT"

go build -o blockstack . || fail "build"

say "cluster: init A(admin,+mount), join B(maintainer), C(contributor)"
BLOCKSTACK_HOME=$A ./blockstack init --name delpool --port 4001 --ctrl 7654 >/dev/null || fail "init"
CID=$(python3 -c "import json;print(json.load(open('$A/config.json'))['cluster']['cluster_id'])")
BLOCKSTACK_HOME=$B ./blockstack join --cluster "$CID" --role maintainer  --port 4002 --ctrl 7655 >/dev/null || fail "join B"
BLOCKSTACK_HOME=$C ./blockstack join --cluster "$CID" --role contributor --port 4003 --ctrl 7656 >/dev/null || fail "join C"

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

# helper: does B's index list `name` as live (present and not deleted)?
b_live(){ python3 -c "import json,sys
idx=json.load(open('$B/index.json'))
m=[x for x in idx if x['name']=='$1']
print(bool(m) and not m[0].get('deleted'))"; }
b_deleted(){ python3 -c "import json,sys
idx=json.load(open('$B/index.json'))
m=[x for x in idx if x['name']=='$1']
print(bool(m) and bool(m[0].get('deleted')))"; }

say "seed: A puts del.txt and mv.txt"
echo "delete me"   > /tmp/del.txt
echo "rename me"   > /tmp/mv.txt
BLOCKSTACK_HOME=$A ./blockstack put /tmp/del.txt --name del.txt >/dev/null || fail "put del"
BLOCKSTACK_HOME=$A ./blockstack put /tmp/mv.txt  --name mv.txt  >/dev/null || fail "put mv"
sleep 3
[ "$(b_live del.txt)" = True ] || fail "B never saw del.txt"
[ "$(b_live mv.txt)"  = True ] || fail "B never saw mv.txt"
echo "B sees del.txt and mv.txt"

say "CLI rm del.txt on A -> tombstone propagates; B no longer lists it, get->410"
BLOCKSTACK_HOME=$A ./blockstack rm del.txt || fail "rm del.txt"
sleep 3
[ "$(b_deleted del.txt)" = True ] || fail "tombstone did not reach B"
# ls intentionally surfaces tombstones with STATUS=DELETED (the mount hides them).
BLOCKSTACK_HOME=$B ./blockstack ls | grep -q 'del.txt .*DELETED' || fail "del.txt not shown DELETED by B ls"
BLOCKSTACK_HOME=$B ./blockstack get del.txt --out /tmp/x >/tmp/geterr 2>&1 && fail "get on deleted should fail"
grep -qi "deleted" /tmp/geterr || fail "expected 'deleted' error, got: $(cat /tmp/geterr)"
echo "del.txt tombstoned pool-wide (B ls hides it, get -> 410) ✓"

say "CLI mv mv.txt -> moved.txt on A; B fetches moved.txt identical, old name gone"
MVSUM=$(sha256sum /tmp/mv.txt | awk '{print $1}')
BLOCKSTACK_HOME=$A ./blockstack mv mv.txt moved.txt || fail "mv"
sleep 3
[ "$(b_live moved.txt)" = True ] || fail "B never saw moved.txt"
[ "$(b_deleted mv.txt)" = True ] || fail "old name mv.txt not tombstoned on B"
BLOCKSTACK_HOME=$B ./blockstack get moved.txt --out /tmp/got_moved.txt || fail "B get moved.txt"
[ "$MVSUM" = "$(sha256sum /tmp/got_moved.txt | awk '{print $1}')" ] || fail "moved content differs"
echo "mv.txt -> moved.txt: data intact on B, old name gone ✓"

say "ROLE GATE: contributor C rm/mv denied (403)"
BLOCKSTACK_HOME=$C ./blockstack rm moved.txt >/tmp/crm 2>&1 && fail "contributor rm should fail"
grep -qi "may not modify" /tmp/crm || fail "expected role error on C rm, got: $(cat /tmp/crm)"
BLOCKSTACK_HOME=$C ./blockstack mv moved.txt nope.txt >/tmp/cmv 2>&1 && fail "contributor mv should fail"
grep -qi "may not modify" /tmp/cmv || fail "expected role error on C mv, got: $(cat /tmp/cmv)"
echo "contributor rm/mv denied ✓"

say "FUSE Unlink: rm through A's mount tombstones moved.txt pool-wide"
ls "$MNT" | tr '\n' ' '; echo
[ -e "$MNT/moved.txt" ] || fail "moved.txt not visible in mount"
rm "$MNT/moved.txt" || fail "rm through mount failed"
sleep 3
[ "$(b_deleted moved.txt)" = True ] || fail "mount unlink did not propagate to B"
[ -e "$MNT/moved.txt" ] && fail "moved.txt still visible in mount after unlink"
echo "mount Unlink propagated ✓"

say "FUSE Rename: put keep.txt, mv it through the mount, B sees the new name"
echo "keep me" > /tmp/keep.txt
KSUM=$(sha256sum /tmp/keep.txt | awk '{print $1}')
BLOCKSTACK_HOME=$A ./blockstack put /tmp/keep.txt --name keep.txt >/dev/null || fail "put keep"
sleep 2
[ -e "$MNT/keep.txt" ] || fail "keep.txt not in mount"
mv "$MNT/keep.txt" "$MNT/kept.txt" || fail "mv through mount failed"
sleep 3
[ "$(b_live kept.txt)" = True ] || fail "renamed kept.txt did not reach B"
[ "$(b_deleted keep.txt)" = True ] || fail "old keep.txt not tombstoned on B"
BLOCKSTACK_HOME=$B ./blockstack get kept.txt --out /tmp/got_kept.txt || fail "B get kept.txt"
[ "$KSUM" = "$(sha256sum /tmp/got_kept.txt | awk '{print $1}')" ] || fail "renamed-through-mount content differs"
[ -e "$MNT/kept.txt" ] || fail "kept.txt not visible in mount after rename"
[ -e "$MNT/keep.txt" ] && fail "old keep.txt still visible in mount"
echo "mount Rename propagated, data intact ✓"

say "ALL DELETE/RENAME CHECKS PASSED"
CLEAN
echo DONE
