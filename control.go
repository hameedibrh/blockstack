package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

const gcMinAge = 60 * time.Second

const replicationFactor = 2

// lsRow is the per-file view returned to the CLI.
type lsRow struct {
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	CID     string `json:"cid"`
	Holders int    `json:"holders"`
	Online  bool   `json:"online"`
	Deleted bool   `json:"deleted"`
}

// serveControl runs the local HTTP control API used by the CLI client.
func (n *Node) serveControl(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/put", n.httpPut)
	mux.HandleFunc("/get", n.httpGet)
	mux.HandleFunc("/rm", n.httpRm)
	mux.HandleFunc("/mv", n.httpMv)
	mux.HandleFunc("/ls", n.httpLs)
	mux.HandleFunc("/status", n.httpStatus)
	mux.HandleFunc("/requests", n.httpRequests)
	mux.HandleFunc("/approve", n.httpApprove)
	mux.HandleFunc("/gc", n.httpGC)
	return http.ListenAndServe(addr, mux)
}

func (n *Node) httpPut(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.activated() {
		http.Error(w, "forbidden: node not yet approved into a cluster (await admin approval)", 403)
		return
	}
	if !canUpload(n.cfg.role()) {
		http.Error(w, "forbidden: role "+n.cfg.role()+" may not upload (storage-only)", 403)
		return
	}
	name := r.URL.Query().Get("name")
	if name == "" {
		http.Error(w, "missing name", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	cid, size, holders, err := n.putStream(ctx, name, r.Body)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, map[string]any{"cid": cid, "holders": holders, "size": size})
}

// canWrite reports whether this node may add files to the pool: it must be an
// approved (activated) cluster member whose role permits upload.
func (n *Node) canWrite() bool {
	return n.cfg.activated() && canUpload(n.cfg.role())
}

// putFile is the buffered convenience wrapper around putStream, used by the FUSE
// mount which already holds the whole file in memory.
func (n *Node) putFile(ctx context.Context, name string, plain []byte) (string, []string, error) {
	cid, _, holders, err := n.putStream(ctx, name, bytes.NewReader(plain))
	return cid, holders, err
}

// putStream reads src one chunk at a time, encrypting + storing + replicating each
// chunk block as it goes, so a file never has to fit in memory whole. It picks the
// replica peer set once (up to factor-1 connected peers) and pushes every chunk to
// that same set, keeping a file's chunks co-located. Returns the manifest CID, the
// total plaintext size, and the holder set. Caller is responsible for the role gate
// (canUpload) before invoking.
func (n *Node) putStream(ctx context.Context, name string, src io.Reader) (string, int64, []string, error) {
	key, err := n.cfg.poolKey()
	if err != nil {
		return "", 0, nil, err
	}
	// Choose replica targets once so all chunks land on the same holder set.
	want := replicationFactor - 1
	var replicas []peer.ID
	for _, pid := range n.connectedPeers() {
		if want <= 0 {
			break
		}
		replicas = append(replicas, pid)
		want--
	}
	replicaOK := make([]bool, len(replicas))
	for i := range replicaOK {
		replicaOK[i] = true
	}

	var chunkCIDs []string
	var total int64
	buf := make([]byte, chunkSize)
	for {
		nr, rerr := io.ReadFull(src, buf)
		if nr > 0 {
			total += int64(nr)
			ciphertext, err := encrypt(key, buf[:nr])
			if err != nil {
				return "", 0, nil, err
			}
			cid := cidOf(ciphertext)
			if err := n.store.put(cid, ciphertext); err != nil {
				return "", 0, nil, err
			}
			chunkCIDs = append(chunkCIDs, cid)
			for i, pid := range replicas {
				if replicaOK[i] && n.sendBlock(ctx, pid, cid, ciphertext) != nil {
					replicaOK[i] = false // peer dropped mid-file; stop counting it
				}
			}
		}
		if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
			break
		}
		if rerr != nil {
			return "", 0, nil, rerr
		}
	}

	holders := []string{n.selfID()}
	for i, pid := range replicas {
		if replicaOK[i] {
			holders = append(holders, pid.String())
		}
	}
	manifest := manifestCID(chunkCIDs)
	e := Entry{
		Name:         name,
		Size:         total,
		CID:          manifest,
		Chunks:       chunkCIDs,
		Holders:      holders,
		ModTime:      time.Now().UnixNano(),
		Uploader:     n.selfID(),
		UploaderRole: n.cfg.role(),
	}
	sig, err := signEntry(n.priv, e)
	if err != nil {
		return "", 0, nil, err
	}
	e.Sig = sig
	n.index.put(e)
	_ = n.publishEntry(ctx, e)
	return manifest, total, holders, nil
}

// deleteEntry writes a signed tombstone for name: a new revision with Deleted=true
// that keeps the original CID/Chunks (so acceptEntry's CID==manifestCID(Chunks)
// check still holds and the signed root authenticates the chunk list). The newer
// ModTime makes it win the LWW merge pool-wide; gossip propagates it. The chunk
// blocks are left on disk to be reclaimed later — only the manifest is tombstoned.
// Caller is responsible for the role gate (canWrite) before invoking.
func (n *Node) deleteEntry(ctx context.Context, name string) error {
	e, ok := n.index.get(name)
	if !ok {
		return fmt.Errorf("no such file: %s", name)
	}
	if e.Deleted {
		return nil // already tombstoned; idempotent
	}
	e.Deleted = true
	e.ModTime = time.Now().UnixNano()
	e.Uploader = n.selfID()
	e.UploaderRole = n.cfg.role()
	sig, err := signEntry(n.priv, e)
	if err != nil {
		return err
	}
	e.Sig = sig
	n.index.put(e)
	_ = n.publishEntry(ctx, e)
	return nil
}

// renameEntry moves a pool file from old to new without touching any chunk block:
// it signs a fresh entry under the new name carrying the same CID/Chunks/Holders/
// Size (the data already lives on those holders), then tombstones the old name.
// Both revisions are signed by this node and gossiped. Caller is responsible for
// the role gate (canWrite) before invoking.
func (n *Node) renameEntry(ctx context.Context, oldName, newName string) error {
	if oldName == newName {
		return nil
	}
	src, ok := n.index.get(oldName)
	if !ok || src.Deleted {
		return fmt.Errorf("no such file: %s", oldName)
	}
	if dst, ok := n.index.get(newName); ok && !dst.Deleted {
		return fmt.Errorf("destination exists: %s", newName)
	}
	now := time.Now().UnixNano()
	moved := Entry{
		Name:         newName,
		Size:         src.Size,
		CID:          src.CID,
		Chunks:       src.Chunks,
		Holders:      src.Holders,
		ModTime:      now,
		Uploader:     n.selfID(),
		UploaderRole: n.cfg.role(),
	}
	sig, err := signEntry(n.priv, moved)
	if err != nil {
		return err
	}
	moved.Sig = sig
	n.index.put(moved)
	if err := n.publishEntry(ctx, moved); err != nil {
		return err
	}
	return n.deleteEntry(ctx, oldName)
}

// readFile is the buffered convenience wrapper around readStream, used by the FUSE
// mount which serves reads from an in-memory copy.
func (n *Node) readFile(ctx context.Context, e Entry) ([]byte, error) {
	var buf bytes.Buffer
	if err := n.readStream(ctx, e, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// readStream reassembles a file to dst one chunk at a time: it verifies the chunk
// list hashes to the signed manifest CID, then fetches (with per-chunk failover),
// decrypts and writes each chunk in order. No more than one chunk is held in memory.
func (n *Node) readStream(ctx context.Context, e Entry, dst io.Writer) error {
	if manifestCID(e.Chunks) != e.CID {
		return fmt.Errorf("manifest mismatch: chunk list does not match signed CID")
	}
	key, err := n.cfg.poolKey()
	if err != nil {
		return err
	}
	for _, cid := range e.Chunks {
		ciphertext, err := n.fetchBlock(ctx, cid, e.Holders)
		if err != nil {
			return err
		}
		plain, err := decrypt(key, ciphertext)
		if err != nil {
			return err
		}
		if _, err := dst.Write(plain); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) httpGet(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	e, ok := n.index.get(name)
	if !ok {
		http.Error(w, "not found", 404)
		return
	}
	if e.Deleted {
		http.Error(w, "deleted", 410)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	w.Header().Set("Content-Type", "application/octet-stream")
	if err := n.readStream(ctx, e, w); err != nil {
		// Headers may already be sent for a large file; the truncated body plus a
		// logged error is the best we can do once streaming has begun.
		http.Error(w, "offline: "+err.Error(), 503)
		return
	}
}

// httpRm tombstones a pool file. Same write gate as put: an approved member whose
// role may upload. The file disappears from every node's listing as the tombstone
// gossips.
func (n *Node) httpRm(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.activated() {
		http.Error(w, "forbidden: node not yet approved into a cluster (await admin approval)", 403)
		return
	}
	if !canUpload(n.cfg.role()) {
		http.Error(w, "forbidden: role "+n.cfg.role()+" may not modify the pool (storage-only)", 403)
		return
	}
	name := r.URL.Query().Get("name")
	if name == "" {
		http.Error(w, "missing name", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if err := n.deleteEntry(ctx, name); err != nil {
		http.Error(w, err.Error(), 404)
		return
	}
	writeJSON(w, map[string]any{"deleted": name})
}

// httpMv renames a pool file (data stays put; only the manifest's name changes).
// Same write gate as put.
func (n *Node) httpMv(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.activated() {
		http.Error(w, "forbidden: node not yet approved into a cluster (await admin approval)", 403)
		return
	}
	if !canUpload(n.cfg.role()) {
		http.Error(w, "forbidden: role "+n.cfg.role()+" may not modify the pool (storage-only)", 403)
		return
	}
	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")
	if from == "" || to == "" {
		http.Error(w, "missing from/to", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if err := n.renameEntry(ctx, from, to); err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	writeJSON(w, map[string]any{"from": from, "to": to})
}

func (n *Node) httpLs(w http.ResponseWriter, r *http.Request) {
	var rows []lsRow
	for _, e := range n.index.list() {
		rows = append(rows, lsRow{
			Name: e.Name, Size: e.Size, CID: e.CID,
			Holders: len(n.onlineHolders(e)), Online: n.holderOnline(e), Deleted: e.Deleted,
		})
	}
	writeJSON(w, rows)
}

func (n *Node) httpStatus(w http.ResponseWriter, r *http.Request) {
	clusterID, clusterName, status := "", "", "unaffiliated"
	if n.cfg.Cluster != nil {
		clusterID = n.cfg.Cluster.ClusterID
		clusterName = n.cfg.Cluster.ClusterName
		status = n.cfg.Cluster.Status
	}
	writeJSON(w, map[string]any{
		"peer_id":      n.selfID(),
		"role":         n.cfg.role(),
		"cluster_id":   clusterID,
		"cluster_name": clusterName,
		"membership":   status,
		"activated":    n.cfg.activated(),
		"share_gb":     n.cfg.ShareGB,
		"peers":        len(n.connectedPeers()),
		"used_bytes":   n.store.usedBytes(),
		"file_count":   len(n.index.list()),
		"listen_port":  n.cfg.ListenPort,
	})
}

// httpRequests lists the admin's join-request ledger (admin only).
func (n *Node) httpRequests(w http.ResponseWriter, r *http.Request) {
	if n.cfg.Cluster == nil || n.cfg.Cluster.Role != roleAdmin {
		http.Error(w, "forbidden: only the cluster admin has a join ledger", 403)
		return
	}
	writeJSON(w, n.listRequests())
}

// httpApprove approves a pending member by peer ID or node name (admin only).
// The pool key is sealed to the member on its next poll.
func (n *Node) httpApprove(w http.ResponseWriter, r *http.Request) {
	if n.cfg.Cluster == nil || n.cfg.Cluster.Role != roleAdmin {
		http.Error(w, "forbidden: only the cluster admin may approve members", 403)
		return
	}
	who := r.URL.Query().Get("peer")
	if who == "" {
		http.Error(w, "missing peer (peer id or node name)", 400)
		return
	}
	role := r.URL.Query().Get("role")
	jr, ok := n.approveJoin(who, role)
	if !ok {
		http.Error(w, "no such pending request: "+who, 404)
		return
	}
	writeJSON(w, map[string]any{
		"approved":  jr.PeerID,
		"node_name": jr.NodeName,
		"role":      jr.GrantedRole,
	})
}

// runGC sweeps the local block store, deleting any block not referenced by a
// live (non-deleted) index entry and older than gcMinAge. Returns (blocksDeleted, bytesFreed).
func (n *Node) runGC() (int, int64, error) {
	return n.store.gc(n.index.liveCIDs(), gcMinAge)
}

func (n *Node) httpGC(w http.ResponseWriter, r *http.Request) {
	if !n.cfg.activated() {
		http.Error(w, "forbidden: node not yet approved", 403)
		return
	}
	deleted, freed, err := n.runGC()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, map[string]any{"blocks_deleted": deleted, "bytes_freed": freed})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	b, _ := json.MarshalIndent(v, "", "  ")
	_, _ = w.Write(b)
	fmt.Fprintln(w)
}
