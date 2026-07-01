package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/core/routing"
	"github.com/libp2p/go-libp2p/p2p/discovery/mdns"
)

const (
	protoGet   = protocol.ID("/blockstack/get/1.0.0")
	protoPut   = protocol.ID("/blockstack/put/1.0.0")
	protoIndex = protocol.ID("/blockstack/index/1.0.0")
	protoJoin  = protocol.ID("/blockstack/join/1.0.0")
	indexTopic = "blockstack/index/v1"
)

// joinWire is a node's join request sent to a (discovered) admin.
type joinWire struct {
	PeerID        string `json:"peer_id"`
	NodeName      string `json:"node_name"`
	BoxPubHex     string `json:"box_pub"`
	RequestedRole string `json:"requested_role"`
	ClusterID     string `json:"cluster_id"`
}

// joinResp is the admin's reply. When Status==approved, Sealed is the pool-key
// grant sealed to the requester's box public key (anonymous sealed box).
type joinResp struct {
	Status      string `json:"status"` // not-admin | pending | approved
	ClusterID   string `json:"cluster_id"`
	ClusterName string `json:"cluster_name"`
	AdminPeerID string `json:"admin_peer_id"`
	Sealed      []byte `json:"sealed,omitempty"`
}

// grant is the sealed payload a newly approved member decrypts to activate.
type grant struct {
	PoolKeyB64  string `json:"pool_key"`
	ClusterID   string `json:"cluster_id"`
	ClusterName string `json:"cluster_name"`
	AdminPeerID string `json:"admin_peer_id"`
	Role        string `json:"role"`
}

// Node is a running BlockStack daemon.
type Node struct {
	cfg   *Config
	host  host.Host
	store *BlockStore
	index *Index
	ps    *pubsub.PubSub
	topic *pubsub.Topic
	priv  crypto.PrivKey // identity key, used to sign index entries
	kad   *dht.IpfsDHT  // nil until newNode wires it up

	mu    sync.RWMutex
	peers map[peer.ID]struct{}

	adminMu sync.Mutex
	admin   *AdminState // non-nil only on the cluster admin node
}

// newNode starts a BlockStack daemon. bootstrapPeers are full /p2p/ multiaddrs
// of known cluster nodes (used for WAN connectivity in addition to mDNS).
// noMDNS disables mDNS LAN discovery (useful when testing bootstrap-only paths).
func newNode(ctx context.Context, cfg *Config, bootstrapPeers []peer.AddrInfo, noMDNS bool) (*Node, error) {
	priv, err := loadOrCreateIdentity()
	if err != nil {
		return nil, err
	}

	var kad *dht.IpfsDHT
	h, err := libp2p.New(
		libp2p.Identity(priv),
		libp2p.ListenAddrStrings(fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", cfg.ListenPort)),
		libp2p.NATPortMap(),
		libp2p.EnableRelayService(),
		libp2p.Routing(func(h host.Host) (routing.PeerRouting, error) {
			var err error
			kad, err = dht.New(ctx, h, dht.Mode(dht.ModeAutoServer))
			return kad, err
		}),
	)
	if err != nil {
		return nil, err
	}
	bs, err := newBlockStore(blocksDir())
	if err != nil {
		return nil, err
	}
	ps, err := pubsub.NewGossipSub(ctx, h)
	if err != nil {
		return nil, err
	}
	topic, err := ps.Join(indexTopic)
	if err != nil {
		return nil, err
	}

	n := &Node{
		cfg:   cfg,
		host:  h,
		store: bs,
		index: newIndex(indexPath()),
		ps:    ps,
		topic: topic,
		priv:  priv,
		kad:   kad,
		peers: map[peer.ID]struct{}{},
	}

	h.SetStreamHandler(protoGet, n.handleGet)
	h.SetStreamHandler(protoPut, n.handlePut)
	h.SetStreamHandler(protoIndex, n.handleIndexSync)
	h.SetStreamHandler(protoJoin, n.handleJoin)

	// The cluster admin keeps the join-request ledger in memory (persisted).
	if cfg.Cluster != nil && cfg.Cluster.Role == roleAdmin {
		n.admin = loadAdminState()
	}

	// LAN discovery via mDNS (skip when testing bootstrap-only WAN paths).
	if !noMDNS {
		disc := mdns.NewMdnsService(h, "blockstack", n)
		if err := disc.Start(); err != nil {
			return nil, err
		}
	}

	// WAN bootstrap: connect to explicitly provided peers, then seed the DHT.
	for _, ai := range bootstrapPeers {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := h.Connect(cctx, ai); err != nil {
			fmt.Printf("bootstrap %s: %v\n", ai.ID, err)
		} else {
			n.mu.Lock()
			n.peers[ai.ID] = struct{}{}
			n.mu.Unlock()
			n.syncIndexFrom(ai.ID)
		}
		cancel()
	}
	if kad != nil && len(bootstrapPeers) > 0 {
		_ = kad.Bootstrap(ctx)
	}

	sub, err := topic.Subscribe()
	if err != nil {
		return nil, err
	}
	go n.indexLoop(ctx, sub)
	go n.reReplicateLoop(ctx)
	go n.gcLoop(ctx)

	// A pending member polls discovered peers until an admin approves it and
	// hands back the sealed pool key.
	if cfg.Cluster != nil && cfg.Cluster.Status == statusPending {
		go n.joinPollLoop(ctx)
	}

	return n, nil
}

// HandlePeerFound implements mdns.Notifee — connect to discovered LAN peers.
func (n *Node) HandlePeerFound(pi peer.AddrInfo) {
	if pi.ID == n.host.ID() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.host.Connect(ctx, pi); err != nil {
		return
	}
	n.mu.Lock()
	n.peers[pi.ID] = struct{}{}
	n.mu.Unlock()

	// Back-fill: pull the peer's full manifest so a freshly joined node learns
	// about files that were gossiped before it came online.
	n.syncIndexFrom(pi.ID)
}

// syncIndexFrom requests a peer's full manifest and merges every entry.
func (n *Node) syncIndexFrom(pid peer.ID) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := n.host.NewStream(ctx, pid, protoIndex)
	if err != nil {
		return
	}
	defer s.Close()
	data, err := readFrame(s)
	if err != nil {
		return
	}
	var list []Entry
	if json.Unmarshal(data, &list) != nil {
		return
	}
	for _, e := range list {
		n.acceptEntry(e)
	}
}

// handleIndexSync streams this node's full manifest to a requesting peer.
func (n *Node) handleIndexSync(s network.Stream) {
	defer s.Close()
	b, _ := json.Marshal(n.index.list())
	_ = writeFrame(s, b)
}

func (n *Node) connectedPeers() []peer.ID {
	return n.host.Network().Peers()
}

// selfID returns this node's peer ID string.
func (n *Node) selfID() string { return n.host.ID().String() }

// ---- join / approval protocol ----

// handleJoin serves a join request: records it in the admin ledger and, if the
// requester is already approved, returns the pool key sealed to its box pubkey.
// A non-admin node replies "not-admin" so the requester keeps polling.
func (n *Node) handleJoin(s network.Stream) {
	defer s.Close()
	data, err := readFrame(s)
	if err != nil {
		return
	}
	var req joinWire
	if json.Unmarshal(data, &req) != nil {
		return
	}
	resp := n.processJoin(req)
	b, _ := json.Marshal(resp)
	_ = writeFrame(s, b)
}

// processJoin is the admin-side decision for one request.
func (n *Node) processJoin(req joinWire) joinResp {
	if n.admin == nil || n.cfg.Cluster == nil || n.cfg.Cluster.Role != roleAdmin || !n.cfg.activated() {
		return joinResp{Status: "not-admin"}
	}
	if req.PeerID == "" || req.BoxPubHex == "" {
		return joinResp{Status: "not-admin"}
	}
	n.adminMu.Lock()
	defer n.adminMu.Unlock()
	jr, ok := n.admin.Requests[req.PeerID]
	if !ok {
		jr = JoinReq{PeerID: req.PeerID}
	}
	// Refresh mutable fields; never clobber a prior approval decision.
	jr.NodeName = req.NodeName
	jr.BoxPubHex = req.BoxPubHex
	jr.RequestedRole = req.RequestedRole
	n.admin.Requests[req.PeerID] = jr
	_ = n.admin.save()

	cl := n.cfg.Cluster
	if !jr.Approved {
		return joinResp{Status: statusPending, ClusterID: cl.ClusterID, ClusterName: cl.ClusterName, AdminPeerID: n.selfID()}
	}
	role := jr.GrantedRole
	if role == "" {
		role = jr.RequestedRole
	}
	g := grant{
		PoolKeyB64:  cl.PoolKeyB64,
		ClusterID:   cl.ClusterID,
		ClusterName: cl.ClusterName,
		AdminPeerID: n.selfID(),
		Role:        role,
	}
	gb, _ := json.Marshal(g)
	sealed, err := sealToBox(jr.BoxPubHex, gb)
	if err != nil {
		return joinResp{Status: statusPending}
	}
	return joinResp{Status: statusApproved, ClusterID: cl.ClusterID, ClusterName: cl.ClusterName, AdminPeerID: n.selfID(), Sealed: sealed}
}

// approveJoin marks a pending request approved (matched by peer ID or node name).
// The sealed grant is produced lazily when the member next polls.
func (n *Node) approveJoin(key, role string) (JoinReq, bool) {
	n.adminMu.Lock()
	defer n.adminMu.Unlock()
	if n.admin == nil {
		return JoinReq{}, false
	}
	match := ""
	for pid, jr := range n.admin.Requests {
		if pid == key || jr.NodeName == key {
			match = pid
			break
		}
	}
	if match == "" {
		return JoinReq{}, false
	}
	jr := n.admin.Requests[match]
	jr.Approved = true
	if role != "" {
		jr.GrantedRole = role
	} else if jr.GrantedRole == "" {
		jr.GrantedRole = jr.RequestedRole
	}
	n.admin.Requests[match] = jr
	_ = n.admin.save()
	return jr, true
}

// listRequests returns the admin's join-request ledger, sorted by name.
func (n *Node) listRequests() []JoinReq {
	n.adminMu.Lock()
	defer n.adminMu.Unlock()
	out := []JoinReq{}
	if n.admin == nil {
		return out
	}
	for _, jr := range n.admin.Requests {
		out = append(out, jr)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeName < out[j].NodeName })
	return out
}

// joinPollLoop runs on a pending member: it asks each connected peer to admit it
// until an admin returns the sealed pool key, then persists the activated config.
func (n *Node) joinPollLoop(ctx context.Context) {
	pub, _ := boxPubB64()
	role, clusterID := "", ""
	if n.cfg.Cluster != nil {
		role = n.cfg.Cluster.Role
		clusterID = n.cfg.Cluster.ClusterID
	}
	t := time.NewTicker(6 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n.cfg.activated() {
				return
			}
			req := joinWire{
				PeerID: n.selfID(), NodeName: n.cfg.NodeName,
				BoxPubHex: pub, RequestedRole: role, ClusterID: clusterID,
			}
			for _, pid := range n.connectedPeers() {
				if n.tryJoin(ctx, pid, req) {
					return
				}
			}
		}
	}
}

// tryJoin sends one join request to a peer; on approval it opens the sealed grant
// and activates this node's config. Returns true once activated.
func (n *Node) tryJoin(ctx context.Context, pid peer.ID, req joinWire) bool {
	cctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	s, err := n.host.NewStream(cctx, pid, protoJoin)
	if err != nil {
		return false
	}
	defer s.Close()
	b, _ := json.Marshal(req)
	if writeFrame(s, b) != nil {
		return false
	}
	data, err := readFrame(s)
	if err != nil {
		return false
	}
	var resp joinResp
	if json.Unmarshal(data, &resp) != nil {
		return false
	}
	if resp.Status != statusApproved || len(resp.Sealed) == 0 {
		return false
	}
	plain, err := openBox(resp.Sealed)
	if err != nil {
		return false
	}
	var g grant
	if json.Unmarshal(plain, &g) != nil {
		return false
	}
	n.cfg.Cluster = &Membership{
		ClusterID: g.ClusterID, ClusterName: g.ClusterName,
		AdminPeerID: g.AdminPeerID, Role: g.Role,
		Status: statusApproved, PoolKeyB64: g.PoolKeyB64,
	}
	if err := n.cfg.save(); err != nil {
		return false
	}
	fmt.Printf("approved into cluster %q as %s — pool key received, node activated\n", g.ClusterName, g.Role)
	return true
}

// ---- block protocols (length-prefixed framing) ----

func writeFrame(w io.Writer, data []byte) error {
	var hdr [8]byte
	binary.BigEndian.PutUint64(hdr[:], uint64(len(data)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint64(hdr[:])
	if n > 1<<32 {
		return nil, fmt.Errorf("frame too large")
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// handleGet serves a block by CID: request = CID line, response = frame (empty if missing).
func (n *Node) handleGet(s network.Stream) {
	defer s.Close()
	br := bufio.NewReader(s)
	cid, err := br.ReadString('\n')
	if err != nil {
		return
	}
	cid = cid[:len(cid)-1]
	data, err := n.store.get(cid)
	if err != nil {
		_ = writeFrame(s, nil) // not found
		return
	}
	_ = writeFrame(s, data)
}

// handlePut accepts a replicated block: request = CID line + frame, response = "ok\n".
func (n *Node) handlePut(s network.Stream) {
	defer s.Close()
	br := bufio.NewReader(s)
	cid, err := br.ReadString('\n')
	if err != nil {
		return
	}
	cid = cid[:len(cid)-1]
	data, err := readFrame(br)
	if err != nil {
		return
	}
	if err := n.store.put(cid, data); err != nil {
		return
	}
	_, _ = s.Write([]byte("ok\n"))
}

// findAndConnect looks up a peer's addresses via the DHT and connects if not
// already connected. Used to reach WAN peers known only by peer ID.
func (n *Node) findAndConnect(ctx context.Context, pid peer.ID) {
	if n.host.Network().Connectedness(pid) == network.Connected {
		return
	}
	if n.kad == nil {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ai, err := n.kad.FindPeer(cctx, pid)
	if err != nil {
		return
	}
	cctx2, cancel2 := context.WithTimeout(ctx, 5*time.Second)
	defer cancel2()
	_ = n.host.Connect(cctx2, ai)
}

// fetchBlock tries local store, then each holder/connected peer until one serves it.
// On WAN, it uses the DHT to resolve addresses for holders that are not yet connected.
func (n *Node) fetchBlock(ctx context.Context, cid string, holders []string) ([]byte, error) {
	if data, err := n.store.get(cid); err == nil {
		return data, nil
	}
	// Attempt DHT lookup for any known holder that is not currently connected.
	for _, h := range holders {
		if pid, err := peer.Decode(h); err == nil && pid != n.host.ID() {
			n.findAndConnect(ctx, pid)
		}
	}

	// Build candidate peer set: known holders first, then any connected peer.
	tried := map[peer.ID]bool{}
	var candidates []peer.ID
	for _, h := range holders {
		if pid, err := peer.Decode(h); err == nil && pid != n.host.ID() {
			candidates = append(candidates, pid)
		}
	}
	candidates = append(candidates, n.connectedPeers()...)

	for _, pid := range candidates {
		if pid == n.host.ID() || tried[pid] {
			continue
		}
		tried[pid] = true
		data, err := n.requestBlock(ctx, pid, cid)
		if err == nil && len(data) > 0 && cidOf(data) == cid {
			_ = n.store.put(cid, data) // cache locally
			return data, nil
		}
	}
	return nil, fmt.Errorf("block %s unavailable: all holders offline", cid[:12])
}

func (n *Node) requestBlock(ctx context.Context, pid peer.ID, cid string) ([]byte, error) {
	s, err := n.host.NewStream(ctx, pid, protoGet)
	if err != nil {
		return nil, err
	}
	defer s.Close()
	if _, err := s.Write([]byte(cid + "\n")); err != nil {
		return nil, err
	}
	return readFrame(s)
}

// holdsFile reports whether this node stores every chunk of an entry locally.
func (n *Node) holdsFile(e Entry) bool {
	for _, cid := range e.Chunks {
		if !n.store.has(cid) {
			return false
		}
	}
	return true
}

func (n *Node) sendBlock(ctx context.Context, pid peer.ID, cid string, data []byte) error {
	s, err := n.host.NewStream(ctx, pid, protoPut)
	if err != nil {
		return err
	}
	defer s.Close()
	if _, err := s.Write([]byte(cid + "\n")); err != nil {
		return err
	}
	if err := writeFrame(s, data); err != nil {
		return err
	}
	buf := make([]byte, 3)
	_, err = io.ReadFull(s, buf)
	return err
}

// ---- index gossip ----

func (n *Node) publishEntry(ctx context.Context, e Entry) error {
	b, _ := json.Marshal(e)
	return n.topic.Publish(ctx, b)
}

// acceptEntry verifies an entry's signature before merging it. Forged or
// tampered entries (bad sig, or uploaded by a node whose role can't upload)
// are dropped, so a malicious peer can't inject or rewrite pool files.
func (n *Node) acceptEntry(e Entry) {
	if !verifyEntry(e) {
		return
	}
	// The signature commits to CID; require CID to be the true manifest root so a
	// peer can't keep a valid sig while pointing the chunk list at other blocks.
	if manifestCID(e.Chunks) != e.CID {
		return
	}
	if !canUpload(e.UploaderRole) {
		return
	}
	n.index.merge(e)
}

func (n *Node) indexLoop(ctx context.Context, sub *pubsub.Subscription) {
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			return
		}
		if msg.ReceivedFrom == n.host.ID() {
			continue
		}
		var e Entry
		if json.Unmarshal(msg.Data, &e) == nil {
			n.acceptEntry(e)
		}
	}
}

// holderOnline reports whether any holder of an entry is currently reachable.
func (n *Node) holderOnline(e Entry) bool {
	for _, h := range e.Holders {
		if h == n.selfID() && n.holdsFile(e) {
			return true
		}
		if pid, err := peer.Decode(h); err == nil {
			if n.host.Network().Connectedness(pid) == network.Connected {
				return true
			}
		}
	}
	return false
}

// onlineHolders returns the holder IDs currently reachable (incl. self if held).
func (n *Node) onlineHolders(e Entry) []string {
	var live []string
	for _, h := range e.Holders {
		if h == n.selfID() {
			if n.holdsFile(e) {
				live = append(live, h)
			}
			continue
		}
		if pid, err := peer.Decode(h); err == nil &&
			n.host.Network().Connectedness(pid) == network.Connected {
			live = append(live, h)
		}
	}
	return live
}

// reReplicateLoop restores the replication factor when holders go offline.
// To avoid every node acting at once, only the deterministic leader for an
// entry — the lowest peer ID among its online holders — performs the repair.
func (n *Node) reReplicateLoop(ctx context.Context) {
	t := time.NewTicker(12 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n.reReplicateOnce(ctx)
		}
	}
}

// gcLoop runs a block-store sweep once per hour, removing orphaned chunk blocks
// left behind by tombstoned or renamed entries. The 60-second minAge in runGC
// prevents racing with in-progress uploads.
func (n *Node) gcLoop(ctx context.Context) {
	t := time.NewTicker(1 * time.Hour)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n.cfg.activated() {
				_, _, _ = n.runGC()
			}
		}
	}
}

func (n *Node) reReplicateOnce(ctx context.Context) {
	for _, e := range n.index.list() {
		if e.Deleted {
			continue
		}
		live := n.onlineHolders(e)
		if len(live) >= replicationFactor || len(live) == 0 {
			continue // satisfied, or nobody online can repair
		}
		sort.Strings(live)
		if live[0] != n.selfID() || !n.holdsFile(e) {
			continue // not the leader, or leader lacks the full file
		}
		// Load every chunk block once; abort the repair if any is missing.
		blobs := make([][]byte, len(e.Chunks))
		okLoad := true
		for i, cid := range e.Chunks {
			data, err := n.store.get(cid)
			if err != nil {
				okLoad = false
				break
			}
			blobs[i] = data
		}
		if !okLoad {
			continue
		}
		holderSet := map[string]bool{}
		for _, h := range e.Holders {
			holderSet[h] = true
		}
		for _, pid := range n.connectedPeers() {
			if len(n.onlineHolders(e)) >= replicationFactor {
				break
			}
			if holderSet[pid.String()] {
				continue
			}
			// Push the whole chunk set; only count the peer if all chunks land.
			allOK := true
			for i, cid := range e.Chunks {
				if err := n.sendBlock(ctx, pid, cid, blobs[i]); err != nil {
					allOK = false
					break
				}
			}
			if !allOK {
				continue
			}
			if updated, ok := n.index.addHolder(e.Name, pid.String()); ok {
				e = updated
				holderSet[pid.String()] = true
				_ = n.publishEntry(ctx, e)
			}
		}
	}
}
