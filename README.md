# BlockStack

Open-source decentralized, **encrypted** storage pool. Every machine that runs
the binary becomes a node. Nodes pledge disk into one shared pool; any member can
list and read every file, but **no node can read the ciphertext blocks sitting on
its own disk** — data is encrypted client-side under a pool-wide key before it
ever leaves the uploader.

This is the **thin vertical slice** (MVP). It proves the core end-to-end on a LAN.

## What works now

- Single Go binary, cross-platform (windows/linux/mac), `go build`.
- P2P over **libp2p**, LAN peer discovery over **mDNS**.
- **Pool-wide AES-256-GCM** encryption. Pool key = membership secret.
- **Content addressing**: `CID = sha256(ciphertext)`; dedup for free.
- **Pool index gossiped over GossipSub** → every node sees the pool "as one".
- **Redundancy**: replication factor 2 (one extra copy pushed to a peer).
- **Index back-fill on join**: a late-joining node pulls every peer's full
  manifest on connect, so it learns files gossiped before it was online.
- **Self-healing redundancy**: a heartbeat loop restores the replication factor
  when a holder goes offline. To avoid duplicate work, only the deterministic
  leader (lowest peer ID among an entry's online holders) performs the repair.
- **Failover**: `get` tries each holder; reads from whichever is online.
- **Offline marking**: when all holders of a file are unreachable, it still shows
  in `ls` but is tagged `OFFLINE` and `get` returns `503 offline`.
- **Roles enforced**: `admin` / `maintainer` may upload; `contributor` pledges
  storage only and is refused uploads (`403`). Every index entry is **signed**
  with the uploader's libp2p identity key and verified on receipt, so peers
  reject forged or tampered manifest entries.
- **Mounted drive (Linux/FUSE)**: `start --mount <dir>` exposes the whole pool as
  a read-only filesystem. `ls`/`cat` work like normal files; reads transparently
  fetch + decrypt from an online holder. Offline files stay listed but fail to
  open (`EIO`).

## Architecture

```
CLI (put/get/ls/status)  --HTTP-->  local daemon (blockstack start)
                                       |
                 +---------------------+----------------------+
                 |              |              |               |
            BlockStore     GossipSub      libp2p host     pool key (AES)
          (ciphertext on   (index = pool   (/get, /put     encrypt before
           disk, CID-keyed) manifest)       block streams)  store; decrypt
                                                             only on read)
```

- `config.go` — config, pool key, persisted libp2p identity.
- `crypto.go` — AES-256-GCM seal/open, CID.
- `store.go`  — content-addressed block store (opaque ciphertext only).
- `index.go`  — pool manifest, last-writer-wins merge, holder-set union.
- `node.go`   — libp2p host, mDNS, block `/get` `/put` protocols, replication, gossip.
- `control.go`— local HTTP control API the CLI talks to.
- `main.go`   — CLI dispatch + client.

## Build

```
go build -o blockstack .
```

## Run (single host, 3 nodes via BLOCKSTACK_HOME)

```bash
# admin creates the pool — prints the pool key
BLOCKSTACK_HOME=/tmp/a ./blockstack init --port 4001 --ctrl 7654 --role admin

# members join with that key
BLOCKSTACK_HOME=/tmp/b ./blockstack join --pool-key <KEY> --port 4002 --ctrl 7655 --role maintainer
BLOCKSTACK_HOME=/tmp/c ./blockstack join --pool-key <KEY> --port 4003 --ctrl 7656 --role contributor

# start each daemon (long-running)
BLOCKSTACK_HOME=/tmp/a ./blockstack start &
BLOCKSTACK_HOME=/tmp/b ./blockstack start &
BLOCKSTACK_HOME=/tmp/c ./blockstack start &

# upload, list, download, rename, delete
BLOCKSTACK_HOME=/tmp/a ./blockstack put ./photo.jpg --name photo.jpg
BLOCKSTACK_HOME=/tmp/b ./blockstack ls
BLOCKSTACK_HOME=/tmp/c ./blockstack get photo.jpg --out ./out.jpg
BLOCKSTACK_HOME=/tmp/a ./blockstack mv photo.jpg album/photo.jpg   # rename (data stays put)
BLOCKSTACK_HOME=/tmp/a ./blockstack rm album/photo.jpg            # tombstone pool-wide
```

`rm`/`mv` are role-gated like `put` (admin/maintainer only) and propagate as
signed tombstones; a deleted file shows as `DELETED` in `ls` and `get` returns
410. Through a `--mount`, `rm file` and `mv a b` work as normal filesystem ops.

On separate machines, drop `BLOCKSTACK_HOME` (uses `~/.blockstack`) and they
discover each other automatically on the same LAN.

## Security model

- The **pool key grants read access to the entire pool.** Anyone you give it to
  can decrypt every file. Treat it like a shared password.
- Nodes store only ciphertext + a sha256 name. A node operator cannot read what
  they host.
- No transport eavesdropper learns plaintext (libp2p is encrypted; payload is
  double-encrypted under the pool key).

## Known limitations (this slice)

- FUSE mount is **read-only** and **Linux-only** (macFUSE/WinFSP planned). Mounted
  names are flat — no nested directories yet.
- Uploader *role* in a signed entry is self-asserted; full admin-issued role
  grants (a node proving it was authorized as maintainer) are roadmap. The local
  upload gate + signature give honest-node enforcement and tamper-evidence today.
- `ls` `COPIES` counts currently-online holders; a dead node's ID lingers in the
  raw holder set (not pruned) but is excluded from the live count and `STATUS`.
- Replication factor fixed at 2.
- Whole-file = one block (no chunking); large files load into memory.
- mDNS = LAN only; no WAN/DHT/NAT traversal wired yet.

## Roadmap (next slices)

1. **Writable mount** (write-through: create/modify files in the mounted dir →
   encrypt + put + gossip).
2. **macFUSE / WinFSP** mount backends for mac + windows.
3. **Admin-issued role grants** (signed capability a node presents to prove its role).
4. **Chunking + Merkle DAG** for large files and partial reads.
5. **DHT + relay** for WAN pools beyond a single LAN.
6. **Holder-set pruning** + configurable replication factor.
