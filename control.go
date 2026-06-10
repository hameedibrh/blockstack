package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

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
	mux.HandleFunc("/ls", n.httpLs)
	mux.HandleFunc("/status", n.httpStatus)
	mux.HandleFunc("/requests", n.httpRequests)
	mux.HandleFunc("/approve", n.httpApprove)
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
	plain, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	cid, holders, err := n.putFile(ctx, name, plain)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, map[string]any{"cid": cid, "holders": holders, "size": len(plain)})
}

// canWrite reports whether this node may add files to the pool: it must be an
// approved (activated) cluster member whose role permits upload.
func (n *Node) canWrite() bool {
	return n.cfg.activated() && canUpload(n.cfg.role())
}

// putFile splits plain into chunks, encrypts each under the pool key, stores +
// replicates every chunk block, then builds, signs, indexes and gossips the
// entry whose CID is the manifest root over the chunk CIDs. Shared by the HTTP
// control API and the writable FUSE mount. Caller is responsible for the role
// gate (canUpload) before invoking.
func (n *Node) putFile(ctx context.Context, name string, plain []byte) (string, []string, error) {
	key, err := n.cfg.poolKey()
	if err != nil {
		return "", nil, err
	}
	parts := splitChunks(plain)
	chunkCIDs := make([]string, len(parts))
	blobs := make([][]byte, len(parts))
	for i, p := range parts {
		ciphertext, err := encrypt(key, p)
		if err != nil {
			return "", nil, err
		}
		cid := cidOf(ciphertext)
		if err := n.store.put(cid, ciphertext); err != nil {
			return "", nil, err
		}
		chunkCIDs[i] = cid
		blobs[i] = ciphertext
	}
	manifest := manifestCID(chunkCIDs)
	holders := n.replicateChunks(ctx, chunkCIDs, blobs, replicationFactor)
	e := Entry{
		Name:         name,
		Size:         int64(len(plain)),
		CID:          manifest,
		Chunks:       chunkCIDs,
		Holders:      holders,
		ModTime:      time.Now().UnixNano(),
		Uploader:     n.selfID(),
		UploaderRole: n.cfg.role(),
	}
	sig, err := signEntry(n.priv, e)
	if err != nil {
		return "", nil, err
	}
	e.Sig = sig
	n.index.put(e)
	_ = n.publishEntry(ctx, e)
	return manifest, holders, nil
}

// readFile reassembles a file from its chunks: it verifies the chunk list hashes
// to the signed manifest CID, then fetches (with per-chunk failover), decrypts
// and concatenates each chunk. Returns an error if any chunk is unreachable.
func (n *Node) readFile(ctx context.Context, e Entry) ([]byte, error) {
	if manifestCID(e.Chunks) != e.CID {
		return nil, fmt.Errorf("manifest mismatch: chunk list does not match signed CID")
	}
	key, err := n.cfg.poolKey()
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for _, cid := range e.Chunks {
		ciphertext, err := n.fetchBlock(ctx, cid, e.Holders)
		if err != nil {
			return nil, err
		}
		plain, err := decrypt(key, ciphertext)
		if err != nil {
			return nil, err
		}
		buf.Write(plain)
	}
	return buf.Bytes(), nil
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
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	plain, err := n.readFile(ctx, e)
	if err != nil {
		http.Error(w, "offline: "+err.Error(), 503)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(plain)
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

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	b, _ := json.MarshalIndent(v, "", "  ")
	_, _ = w.Write(b)
	fmt.Fprintln(w)
}
