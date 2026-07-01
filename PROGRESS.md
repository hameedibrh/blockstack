# BlockStack — Build Progress / Context Restore

> Read this first when resuming. Captures state, decisions, how to run, gotchas.

**Project**: `BlockStack` — open-source decentralized **encrypted** storage pool.
Each machine runs one binary → becomes a node. Nodes pledge disk into a shared
pool. Any member lists/reads every file; no node can read the ciphertext blocks
on its own disk. Redundancy + failover; files marked OFFLINE when all holders down.

**Location**: `/root/workspace/blockaid/`
**Language/stack**: Go 1.23.4, `go-libp2p` + `go-libp2p-pubsub` (gossipsub), mDNS LAN discovery.
**Build**: `export PATH=$PATH:/usr/local/go/bin GOPATH=/root/go && go build -o blockstack .`

## Locked design decisions (from user)
- Build **on libp2p/IPFS** (not from scratch).
- **Go**.
- **Pool-wide shared key** encryption (anyone with pool key reads whole pool).
- Ship as **thin vertical slices**, verify each live before next.

## File map
| File | Role |
|------|------|
| `main.go` | CLI dispatch (`init join start approve requests put get rm mv ls status`) + HTTP client. `start --mount <dir>` mounts pool |
| `config.go` | config.json, `Membership` (cluster id/role/status/sealed pool key), `JoinReq`/`AdminState` ledger, box+identity keys. `BLOCKSTACK_HOME` overrides `~/.blockstack` |
| `crypto.go` | AES-256-GCM seal/open, `cidOf` = sha256(ciphertext), `signEntry`/`verifyEntry`/`canUpload`, NaCl sealed-box `sealToBox`/`openBox`/`boxPub*`/`loadOrCreateBoxKey` |
| `store.go` | content-addressed block store (opaque ciphertext on disk, CID-keyed) |
| `index.go` | pool manifest `Entry` (`cid`=manifest root, `chunks`=ordered chunk CIDs, +`uploader`/`uploader_role`/`sig`/`Deleted`/`Size`), LWW merge, holder-set union, `addHolder` |
| `node.go` | libp2p host, mDNS, protocols `/blockstack/{get,put,index,join}/1.0.0`, replication, gossip, re-replication loop, `acceptEntry` (sig verify), join/approval + sealed-key poll loop |
| `control.go` | local HTTP control API (`/put`+activation+role gate+sign, `/get /ls /status /requests /approve`), streaming `putStream`/`readStream` (+buffered `putFile`/`readFile` wrappers for the mount), `canWrite` |
| `mount.go` | FUSE filesystem (build tag `linux`): read/write + `Unlink`/`Rename` (flat namespace, role-gated) |
| `mount_other.go` | non-linux stub |
| `README.md` | user-facing docs |

## Architecture (daemon model)
CLI commands are HTTP clients to a long-running local daemon (`blockstack start`)
on `127.0.0.1:<ctrl_port>`. Daemon = libp2p host + gossipsub + block protocols +
re-replication heartbeat + control HTTP server.

- **Encryption**: client-side AES-256-GCM under pool key BEFORE store. CID = sha256 of ciphertext.
- **Index**: gossiped over pubsub topic `blockstack/index/v1`; every node holds full manifest = "view as one".
- **Replication factor = 2** (`replicationFactor` const in control.go). One extra copy pushed to a peer on put.
- **Failover**: `get` tries each holder, reads from whichever online; caches locally.
- **Offline**: all holders unreachable → `ls` STATUS=OFFLINE, `get` → 503.

## DONE + verified live (multi-node mesh)
- [x] Slice 1: mesh, pool-wide encryption (disk=ciphertext confirmed via xxd), content addressing, gossip index, replication factor 2, remote fetch, failover, offline marking.
- [x] Slice 2: **index back-fill on join** (`/blockstack/index/1.0.0` — late joiner pulls full manifest on connect), **self-healing re-replication** (12s heartbeat; leader = lowest peer ID among online holders restores factor when a holder dies), `ls` COPIES = online-holder count.
- [x] Slice 3: **role enforcement** — `canUpload` gate (contributor → 403), every index `Entry` signed (ed25519 via libp2p identity, `signEntry`/`verifyEntry` in crypto.go; fields `uploader`/`uploader_role`/`sig`), verified on every inbound merge via `acceptEntry` (forged/tampered entries dropped).
- [x] Slice 4: **FUSE mount (Linux)** — `start --mount <dir>` (`mount.go`, build-tagged `linux`; `mount_other.go` stub for other OS). Read fetches+decrypts whole file to memory. Offline file → listed but `cat` = EIO. Uses `github.com/hanwen/go-fuse/v2`.
- [x] Slice 5: **cluster join-approval + sealed pool-key distribution** — replaces paste-the-key. `init` makes you admin (cluster id, auto pool key); members `join --cluster <id>` then `start` → pending. Admin `requests` lists the ledger, `approve <name|peer-id>` admits them. Member's `joinPollLoop` polls discovered peers over `/blockstack/join/1.0.0`; admin returns the pool key **sealed to the member's NaCl box pubkey** (`sealToBox`/`openBox`), member opens it and activates. Pre-activation `put` → 403 ("not yet approved"). Verified live: 2 members went pending → approved → activated and read/wrote pool files.
- [x] Slice 6: **writable FUSE mount (write-through)** — `Create`/`Open(O_WRONLY|O_RDWR)` buffer plaintext in memory, commit on Flush/Release via shared `node.putFile` (encrypt+store+replicate+gossip). Role-gated: contributor mount is 0444, new-file write → EACCES (mirrors HTTP 403). Verified live: file dropped into A's mount became a 2-copy ONLINE pool object, gossiped to B, fetched+decrypted; B-uploaded file `cat`s through A's mount; contributor write denied.
- [x] Slice 7: **content chunking + manifest CID** — files split into 1 MiB plaintext chunks (`chunkSize` in crypto.go); each chunk encrypted/stored/replicated as its own CID block. `Entry.CID` is now a **manifest root** = `manifestCID` (sha256 over the ordered chunk CIDs); `Entry.Chunks` holds the list. Signature still covers CID, and `acceptEntry` checks `CID == manifestCID(Chunks)`, so the signed root transitively authenticates the chunk list (no swapping chunks under a valid sig). All chunks of a file co-locate on one holder set, keeping failover/offline/re-replication file-grained (`holdsFile` replaces `store.has(CID)`). Verified live: 3 MiB file → 3 distinct blocks; reassembly byte-identical; per-chunk failover (uploader offline, served by another holder); 2.5 MiB written through the mount → 3 chunks, reassembled identical on another node.
- [x] Slice 9: **deletes + renames (CLI + mount)** — `rm <name>` / `mv <old> <new>` CLI commands → `/rm` `/mv` control endpoints → `deleteEntry`/`renameEntry` in control.go. Delete writes a **signed tombstone** (Deleted=true, fresh ModTime, same CID/Chunks so `acceptEntry`'s CID==manifestCID check still holds); rename signs a fresh entry under the new name carrying the same CID/Chunks/Holders (data never moves) then tombstones the old name. Both win the LWW merge by ModTime and gossip pool-wide. `entryCanon` already covered Name+Deleted+ModTime, so tombstones/renames verify with no signing change. Role-gated (contributor → 403/EACCES). FUSE `Unlink`+`Rename` on `poolRoot` route through the same funcs (flat namespace: cross-dir move → EXDEV). `ls` still surfaces tombstones as STATUS=DELETED; the mount's Readdir hides them; `get` on a tombstone → 410. Chunk blocks are left on disk (reclamation is a later GC pass). Verified live (`./test_delrename.sh`): CLI rm tombstones pool-wide (B get→410), CLI mv keeps data intact under new name + tombstones old, contributor rm/mv denied, mount Unlink + Rename both propagate to peers with data intact.
- [x] Slice 8: **streaming chunk I/O** — put/get no longer buffer the whole file in RAM. CLI `put` streams the file as the request body (`http.NewRequest` with `ContentLength`); `get` `io.Copy`s the response straight to disk/stdout. Daemon side: `putStream(name, io.Reader)` picks the replica holder set once, then loops `io.ReadFull(chunkSize)` → encrypt → store → push-to-replicas, one chunk in memory at a time; `readStream(entry, io.Writer)` verifies the manifest then fetches+decrypts+writes each chunk in order. Replaced `splitChunks` (whole-slice) and `replicateChunks` (whole-file blob set). Buffered `putFile`/`readFile` kept as thin wrappers so the in-memory FUSE mount is unchanged. Control-API put/get timeout raised 15s→10min for large files. Verified live: 3 MiB chunking test still green; 12 MiB exact-multiple → 12 chunks, byte-identical round-trip (no spurious trailing chunk); empty file → 0 chunks/size 0 round-trips clean; per-chunk failover + multi-chunk write-through mount unchanged.
- [x] Slice 10: **tombstone GC** — `blockstack gc` sweeps orphaned chunk blocks left behind by `rm`/`mv`. `index.liveCIDs()` returns the set of chunk CIDs referenced by non-deleted entries; `store.gc(liveCIDs, 60s)` deletes every local block not in that set and older than 60s (60s minAge prevents racing with in-progress `putStream` uploads, which store chunks before calling `index.put`). HTTP `/gc` endpoint returns `{blocks_deleted, bytes_freed}`; `httpGC` in control.go serves it. Background `gcLoop` in node.go fires hourly automatically (only when activated). Verified live (`./test_gc.sh`): rm→gc deletes exactly 1 orphaned block; mv keeps live data blocks (renamed entry same CID/Chunks, so live set still references them); first gc pass at <60s = 0 deletions; second pass = idempotent no-op; kept2.bin readable byte-identical after gc.

- [x] Slice 11: **DHT + WAN bootstrap** — nodes connect without mDNS by passing `--bootstrap /ip4/<ip>/tcp/<port>/p2p/<id>` to `start`. Addrs persisted to config so subsequent restarts don't need the flag again. `go-libp2p-kad-dht` v0.41.0 added; `libp2p.NATPortMap()` (UPnP/NAT-PMP) + `libp2p.EnableRelayService()` (circuit relay v2) enabled on all nodes. `findAndConnect` resolves holder peer IDs via DHT before `fetchBlock` falls through. `--no-mdns` flag for bootstrap-only testing. `init` prints the WAN bootstrap addr hint. Verified live (`./test_wan.sh`): B joined A with `--no-mdns --bootstrap <A-addr>`, approved, activated; A→B and B→A file put/get both worked without any mDNS.

## IN PROGRESS / NEXT (roadmap order)
1. **macFUSE / WinFSP** backends (mount currently Linux-only; can't verify in this Linux sandbox).
2. Holder-set pruning + configurable replication factor.
3. Public relay node support (static relay addrs for fully NAT-ed clusters).

> NOTE: streaming chunk I/O on the HTTP path is done (slice 8). The FUSE **mount** still
> buffers whole files via the `putFile`/`readFile` wrappers — fine for small files,
> but a true streaming mount (chunk-backed page cache) is a later refinement.
>
> NOTE: `blockstack gc` sweeps orphaned blocks on the local node only. Run it on each
> node in the cluster to reclaim disk across the pool. The hourly background loop does
> this automatically once a node is activated.

## How to run (3 nodes on one host)
```bash
cd /root/workspace/blockaid
export PATH=$PATH:/usr/local/go/bin GOPATH=/root/go
go build -o blockstack .

export A=/tmp/nA B=/tmp/nB C=/tmp/nC
rm -rf $A $B $C
BLOCKSTACK_HOME=$A ./blockstack init --name pool --port 4001 --ctrl 7654   # you are admin; pool key auto-generated
CID=$(python3 -c "import json;print(json.load(open('$A/config.json'))['cluster']['cluster_id'])")
BLOCKSTACK_HOME=$B ./blockstack join --cluster "$CID" --role maintainer  --port 4002 --ctrl 7655
BLOCKSTACK_HOME=$C ./blockstack join --cluster "$CID" --role contributor --port 4003 --ctrl 7656

# launch daemons DETACHED so they survive a tool call:
for h in A B C; do eval d=\$$h; setsid bash -c "BLOCKSTACK_HOME=$d exec ./blockstack start" >/tmp/l$h.log 2>&1 </dev/null & done
disown -a; sleep 9

# approval flow: members are PENDING until the admin admits them and the sealed key arrives
BLOCKSTACK_HOME=$A ./blockstack requests                      # lists node-xxxx pending
BLOCKSTACK_HOME=$A ./blockstack approve node-<B's name>       # name from $B/config.json .node_name
BLOCKSTACK_HOME=$A ./blockstack approve node-<C's name>
sleep 8                                                       # members poll every 6s, then activate

BLOCKSTACK_HOME=$B ./blockstack put ./file.txt --name file.txt   # maintainer may upload
BLOCKSTACK_HOME=$C ./blockstack ls                              # contributor may read/store, not upload
BLOCKSTACK_HOME=$C ./blockstack get file.txt --out ./out.txt
```

Full automated end-to-end test (approval + writable mount + role gate): `./test_writemount.sh`.

### Mount the pool as a drive (Linux)
```bash
mkdir -p /tmp/poolmnt
# add --mount to a node's start:
setsid bash -c "BLOCKSTACK_HOME=$A exec ./blockstack start --mount /tmp/poolmnt" >/tmp/lA.log 2>&1 </dev/null &
ls  /tmp/poolmnt            # every pool file appears here
cat /tmp/poolmnt/file.txt   # transparently fetched + decrypted
fusermount3 -u /tmp/poolmnt # unmount when done
```

## GOTCHAS (learned the hard way)
- **`pkill -f blockstack` kills the test script itself** — the bash `-c` cmdline contains the word "blockstack". ALWAYS use `pkill -x blockstack` (exact process-name match → only the compiled binary, comm=`blockstack`).
- Go `flag` stops parsing at the first positional. For `put <file> --name X` / `get <name> --out X`, parse flags from `args[1:]` (already fixed in main.go).
- Background daemons in a Bash tool call die when the call returns unless launched via `setsid bash -c "... exec ./blockstack start" </dev/null &` then `disown`.
- Multi-node on one host: each needs distinct `BLOCKSTACK_HOME`, `--port`, `--ctrl`.
- Killed node's disk blocks persist; on restart it re-counts as a live holder.
- Go not on default PATH: `/usr/local/go/bin`. `GOPATH=/root/go`.
- FUSE is available in the sandbox (`/dev/fuse`, `fusermount3`, `libfuse3`). Always `fusermount3 -u <dir>` before re-running a mount test, else "transport endpoint not connected".
- Replication always picks the first connected peer as the extra holder. To make a node a *non-holder* of a file (e.g. to test offline-through-mount), upload while that node is offline, then start it — it back-fills the index but not the block.
- Approval flow: members are PENDING after `join`; they only get the pool key after the admin runs `approve` AND the member's daemon is running (it polls every 6s over `/blockstack/join/1.0.0`). If a member never activates, check it's connected to the admin via mDNS and the admin daemon is up. Pool key is delivered as a NaCl sealed box (member's `box.key`), so each member needs its box key created at `join`/first-run (`loadOrCreateBoxKey`).
- Approve by `node_name` (from `<home>/config.json` → `.node_name`) or peer ID; the admin ledger is `admin_state.json`.
- Writable mount commits the WHOLE file into RAM then `putFile` on Flush/Release — fine for small files, will need chunking before large-file writes.

## Test evidence (last run)
- Back-fill: B joined after A's put → B `ls` showed `backfill.txt`, fetched OK.
- Re-replication: killed holder B → leader A pushed `redun.txt` to C, online copies restored to 2.
- Encryption: on-disk block = random bytes (xxd), CID matches sha256.
- Roles: contributor `put` → `403 forbidden ... storage-only`; maintainer + admin `put` OK; signed entries (`sig`,`uploader_role`) propagated + verified to peers.
- Mount: A `start --mount /tmp/poolmnt`; `ls` + `cat` of a B-uploaded file worked through the mount. Offline file (holders B+C killed, A non-holder) stayed **listed** in the mount but `cat` → `Input/output error` (EIO).
- Approval (slice 5): A `init` → B/C `join` → both pending in `requests`; A `approve <name>` ×2 → B/C polled, opened sealed grant, `config.json` flipped to `status=approved` + populated `pool_key` within ~6–8s. Sealed box means the key is never sent in clear over the wire.
- Writable mount (slice 6): wrote `mountwrite.txt` into A's mount → `ls` showed 41 B / 2 COPIES / ONLINE; B fetched + decrypted identical content. B-uploaded `bfile.txt` read back via `cat $MNT/bfile.txt`. Contributor C's mount listed files `-r--r--r--`; `echo x > $CMNT/illegal.txt` → `Permission denied` (Create EACCES).
- Chunking (slice 7): 3 MiB put → `Entry.chunks` len 3, three distinct blocks on disk; B `get` byte-identical (sha256). Failover: holders [A,B], killed A → C reassembled identical from B. Mount: 2.5 MiB `cp` into B's mount → 3 chunks, A reassembled identical. Run `./test_chunking.sh`.
- GOTCHA found + fixed during slice 7: `cp` into the mount failed (`cannot fstat ... No such file or directory`) because `poolFile.Getattr` consulted the index for a not-yet-committed file → ENOENT. `echo >` never stats so it slipped through earlier. Fix: `Getattr` reports the live buffer size when fh is a `*poolWriteHandle`.
