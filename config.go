package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Config is the on-disk node configuration. A node has a stable identity and
// belongs to at most one cluster at a time (Cluster == nil when unaffiliated).
type Config struct {
	NodeName       string      `json:"node_name"`
	ListenPort     int         `json:"listen_port"`
	CtrlPort       int         `json:"ctrl_port"`
	ShareGB        int         `json:"share_gb"`
	BootstrapPeers []string    `json:"bootstrap_peers,omitempty"` // /ip4/.../tcp/.../p2p/<id> multiaddrs
	Cluster        *Membership `json:"cluster,omitempty"`
}

// Membership is the node's current cluster affiliation.
type Membership struct {
	ClusterID   string `json:"cluster_id"`
	ClusterName string `json:"cluster_name"`
	AdminPeerID string `json:"admin_peer_id"`
	Role        string `json:"role"`   // admin | maintainer | contributor
	Status      string `json:"status"` // pending | approved | rejected
	PoolKeyB64  string `json:"pool_key,omitempty"`
}

const (
	statusPending  = "pending"
	statusApproved = "approved"
	statusRejected = "rejected"
	roleAdmin      = "admin"
	roleMaintainer = "maintainer"
	roleContributor = "contributor"
)

// JoinReq is one node's request to join the cluster, as tracked by the admin.
// The box public key lets the admin seal the pool key so only this requester
// can open it.
type JoinReq struct {
	PeerID        string `json:"peer_id"`
	NodeName      string `json:"node_name"`
	BoxPubHex     string `json:"box_pub"`
	RequestedRole string `json:"requested_role"`
	GrantedRole   string `json:"granted_role,omitempty"`
	Approved      bool   `json:"approved"`
}

// AdminState is the admin node's record of join requests and approvals,
// persisted to admin_state.json. Only the cluster admin keeps one.
type AdminState struct {
	ClusterID string             `json:"cluster_id"`
	Requests  map[string]JoinReq `json:"requests"`
}

func loadAdminState() *AdminState {
	a := &AdminState{Requests: map[string]JoinReq{}}
	if b, err := os.ReadFile(adminStatePath()); err == nil {
		_ = json.Unmarshal(b, a)
		if a.Requests == nil {
			a.Requests = map[string]JoinReq{}
		}
	}
	return a
}

func (a *AdminState) save() error {
	if err := os.MkdirAll(home(), 0o700); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(a, "", "  ")
	return os.WriteFile(adminStatePath(), b, 0o600)
}

// home returns the node home dir, honoring BLOCKSTACK_HOME for multi-node tests.
func home() string {
	if h := os.Getenv("BLOCKSTACK_HOME"); h != "" {
		return h
	}
	d, _ := os.UserHomeDir()
	return filepath.Join(d, ".blockstack")
}

func configPath() string    { return filepath.Join(home(), "config.json") }
func identityPath() string  { return filepath.Join(home(), "identity.key") }
func boxKeyPath() string    { return filepath.Join(home(), "box.key") }
func adminStatePath() string { return filepath.Join(home(), "admin_state.json") }
func blocksDir() string     { return filepath.Join(home(), "blocks") }
func indexPath() string     { return filepath.Join(home(), "index.json") }

func loadConfig() (*Config, error) {
	b, err := os.ReadFile(configPath())
	if err != nil {
		return nil, fmt.Errorf("read config: %w (run `blockstack start` first)", err)
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) save() error {
	if err := os.MkdirAll(home(), 0o700); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(c, "", "  ")
	return os.WriteFile(configPath(), b, 0o600)
}

// poolKey decodes the 32-byte AES key, available only once approved into a cluster.
func (c *Config) poolKey() ([]byte, error) {
	if c.Cluster == nil || c.Cluster.PoolKeyB64 == "" {
		return nil, fmt.Errorf("no cluster pool key (join a cluster and await approval)")
	}
	k, err := base64.StdEncoding.DecodeString(c.Cluster.PoolKeyB64)
	if err != nil {
		return nil, err
	}
	if len(k) != 32 {
		return nil, fmt.Errorf("pool key must be 32 bytes, got %d", len(k))
	}
	return k, nil
}

// role returns the node's role in its cluster, or "" if unaffiliated.
func (c *Config) role() string {
	if c.Cluster == nil {
		return ""
	}
	return c.Cluster.Role
}

// activated reports whether the node is an approved member with a usable pool key.
func (c *Config) activated() bool {
	return c.Cluster != nil && c.Cluster.Status == statusApproved && c.Cluster.PoolKeyB64 != ""
}

func newPoolKeyB64() string {
	k := make([]byte, 32)
	_, _ = rand.Read(k)
	return base64.StdEncoding.EncodeToString(k)
}

// newClusterID generates a short, human-typable cluster identifier.
func newClusterID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return "clr-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b))
}

// nodeNameFor derives a stable, unique node name from the peer ID. Unique by
// construction (peer IDs are unique), so no central name registry is needed.
func nodeNameFor(pid peer.ID) string {
	h := sha256.Sum256([]byte(pid))
	return "node-" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(h[:])[:8])
}

// ensureConfig loads config, creating identity + a fresh config on first run.
func ensureConfig() (*Config, error) {
	priv, err := loadOrCreateIdentity()
	if err != nil {
		return nil, err
	}
	if _, err := loadOrCreateBoxKey(); err != nil {
		return nil, err
	}
	pid, err := peer.IDFromPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	if b, err := os.ReadFile(configPath()); err == nil {
		var c Config
		if err := json.Unmarshal(b, &c); err != nil {
			return nil, err
		}
		if c.NodeName == "" {
			c.NodeName = nodeNameFor(pid)
		}
		return &c, nil
	}
	c := &Config{NodeName: nodeNameFor(pid), CtrlPort: 7654, ShareGB: 20}
	if err := c.save(); err != nil {
		return nil, err
	}
	return c, nil
}

// loadOrCreateIdentity loads the persisted libp2p private key, or generates one.
func loadOrCreateIdentity() (crypto.PrivKey, error) {
	if b, err := os.ReadFile(identityPath()); err == nil {
		return crypto.UnmarshalPrivateKey(b)
	}
	priv, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, err
	}
	b, err := crypto.MarshalPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(home(), 0o700); err != nil {
		return nil, err
	}
	if err := os.WriteFile(identityPath(), b, 0o600); err != nil {
		return nil, err
	}
	return priv, nil
}
