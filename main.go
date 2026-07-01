package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}
	var err error
	switch os.Args[1] {
	case "init":
		err = cmdInit(os.Args[2:])
	case "join":
		err = cmdJoin(os.Args[2:])
	case "start":
		err = cmdStart(os.Args[2:])
	case "approve":
		err = cmdApprove(os.Args[2:])
	case "requests":
		err = cmdRequests(os.Args[2:])
	case "put":
		err = cmdPut(os.Args[2:])
	case "get":
		err = cmdGet(os.Args[2:])
	case "rm":
		err = cmdRm(os.Args[2:])
	case "mv":
		err = cmdMv(os.Args[2:])
	case "ls":
		err = cmdLs(os.Args[2:])
	case "status":
		err = cmdStatus(os.Args[2:])
	case "gc":
		err = cmdGC(os.Args[2:])
	default:
		usage()
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `BlockStack — decentralized encrypted storage pool

Usage:
  blockstack init     [--name NAME] [--port N] [--ctrl N] [--share 20]   create a cluster (you are admin)
  blockstack join     [--cluster ID] [--role contributor] [--port N] [--ctrl N] [--share 20]
  blockstack start    [--mount DIR] [--bootstrap MULTIADDR] [--no-mdns]  run the node daemon
  blockstack requests                                                    (admin) list pending join requests
  blockstack approve  <node-name|peer-id> [--role R]                     (admin) admit a member, grant the pool key
  blockstack put      <file> [--name NAME]
  blockstack get      <name> [--out FILE]
  blockstack rm       <name>                                             tombstone a file pool-wide
  blockstack mv       <old> <new>                                        rename a file (data stays put)
  blockstack ls
  blockstack status
  blockstack gc                                                              sweep orphaned chunk blocks from local store

Members never receive the pool key until an admin approves them. Set
BLOCKSTACK_HOME to run multiple nodes on one machine.
`)
}

func cmdInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	port := fs.Int("port", 0, "libp2p listen port")
	ctrl := fs.Int("ctrl", 7654, "local control API port")
	name := fs.String("name", "pool", "cluster name")
	share := fs.Int("share", 20, "GB pledged to pool")
	_ = fs.Parse(args)

	cfg, err := ensureConfig()
	if err != nil {
		return err
	}
	if cfg.Cluster != nil {
		return fmt.Errorf("node already in cluster %q (role %s)", cfg.Cluster.ClusterName, cfg.Cluster.Role)
	}
	priv, err := loadOrCreateIdentity()
	if err != nil {
		return err
	}
	pid, err := peer.IDFromPrivateKey(priv)
	if err != nil {
		return err
	}
	cfg.ListenPort = *port
	cfg.CtrlPort = *ctrl
	cfg.ShareGB = *share
	cfg.Cluster = &Membership{
		ClusterID:   newClusterID(),
		ClusterName: *name,
		AdminPeerID: pid.String(),
		Role:        roleAdmin,
		Status:      statusApproved,
		PoolKeyB64:  newPoolKeyB64(),
	}
	if err := cfg.save(); err != nil {
		return err
	}
	if err := (&AdminState{ClusterID: cfg.Cluster.ClusterID, Requests: map[string]JoinReq{}}).save(); err != nil {
		return err
	}
	fmt.Printf("Cluster %q created (id %s).\n", cfg.Cluster.ClusterName, cfg.Cluster.ClusterID)
	fmt.Printf("You are admin: %s\n\n", pid)
	fmt.Println("Members join with:  blockstack join --cluster", cfg.Cluster.ClusterID)
	fmt.Println("List requests:      blockstack requests")
	fmt.Println("Approve a member:   blockstack approve <node-name|peer-id>")
	fmt.Println("Start the node:     blockstack start")
	if *port != 0 {
		fmt.Printf("\nFor WAN members, your bootstrap addr will be:\n  /ip4/<your-public-ip>/tcp/%d/p2p/%s\n", *port, pid)
		fmt.Printf("Members start with: blockstack start --bootstrap /ip4/<ip>/tcp/%d/p2p/%s\n", *port, pid)
	}
	return nil
}

func cmdJoin(args []string) error {
	fs := flag.NewFlagSet("join", flag.ExitOnError)
	cluster := fs.String("cluster", "", "cluster id to join (optional on a single-cluster LAN)")
	port := fs.Int("port", 0, "libp2p listen port")
	ctrl := fs.Int("ctrl", 7654, "local control API port")
	role := fs.String("role", "contributor", "requested role: maintainer|contributor")
	share := fs.Int("share", 20, "GB pledged to pool")
	_ = fs.Parse(args)

	cfg, err := ensureConfig()
	if err != nil {
		return err
	}
	if cfg.activated() {
		return fmt.Errorf("node already activated in cluster %q", cfg.Cluster.ClusterName)
	}
	cfg.ListenPort = *port
	cfg.CtrlPort = *ctrl
	cfg.ShareGB = *share
	cfg.Cluster = &Membership{
		ClusterID: *cluster,
		Role:      *role,
		Status:    statusPending,
	}
	if err := cfg.save(); err != nil {
		return err
	}
	if _, err := loadOrCreateBoxKey(); err != nil {
		return err
	}
	fmt.Printf("Join request prepared (requested role: %s).\n", *role)
	fmt.Println("Start the node to send it:  blockstack start")
	fmt.Println("You receive the pool key only after an admin approves you.")
	return nil
}

func cmdStart(args []string) error {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	mountDir := fs.String("mount", "", "mount the pool as a read-write filesystem at this dir")
	bootstrapRaw := fs.String("bootstrap", "", "comma-separated bootstrap multiaddrs for WAN (e.g. /ip4/1.2.3.4/tcp/4001/p2p/<id>)")
	noMDNS := fs.Bool("no-mdns", false, "disable mDNS LAN discovery (use bootstrap only)")
	_ = fs.Parse(args)

	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if cfg.Cluster == nil {
		return fmt.Errorf("node is not in a cluster — run `blockstack init` or `blockstack join` first")
	}

	// Merge --bootstrap flag with persisted bootstrap peers, dedup.
	if *bootstrapRaw != "" {
		for _, s := range strings.Split(*bootstrapRaw, ",") {
			s = strings.TrimSpace(s)
			if s != "" {
				cfg.BootstrapPeers = appendUniq(cfg.BootstrapPeers, s)
			}
		}
		_ = cfg.save()
	}
	bootstrapPeers, err := parseBootstrapPeers(cfg.BootstrapPeers)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	n, err := newNode(ctx, cfg, bootstrapPeers, *noMDNS)
	if err != nil {
		return err
	}
	fmt.Printf("BlockStack node up. peer=%s role=%s membership=%s share=%dGB\n",
		n.selfID(), cfg.role(), cfg.Cluster.Status, cfg.ShareGB)
	if cfg.Cluster.Role == roleAdmin {
		fmt.Printf("cluster %q (id %s) — you are admin; `blockstack requests` to review joins\n",
			cfg.Cluster.ClusterName, cfg.Cluster.ClusterID)
	} else if !cfg.activated() {
		fmt.Println("awaiting admin approval; polling discovered peers for the pool key…")
	}
	// Print routable addrs with /p2p suffix — these are the bootstrap addrs for other nodes.
	for _, a := range n.host.Addrs() {
		addr := a.String()
		if strings.Contains(addr, "127.0.0.1") || strings.Contains(addr, "::1") {
			continue // skip loopback in the hint; loopback still works for local tests
		}
		fmt.Printf("  bootstrap addr: %s/p2p/%s\n", addr, n.selfID())
	}
	// Always print at least loopback so single-host tests can use it.
	fmt.Printf("  local addr:     /ip4/127.0.0.1/tcp/%d/p2p/%s\n", cfg.ListenPort, n.selfID())
	fmt.Printf("control API on 127.0.0.1:%d\n", cfg.CtrlPort)

	if *mountDir != "" {
		if _, err := mountPool(ctx, n, *mountDir); err != nil {
			return fmt.Errorf("mount: %w", err)
		}
		fmt.Printf("pool mounted (read-write) at %s\n", *mountDir)
	}

	errc := make(chan error, 1)
	go func() { errc <- n.serveControl(fmt.Sprintf("127.0.0.1:%d", cfg.CtrlPort)) }()
	select {
	case <-ctx.Done():
		fmt.Println("\nshutting down")
		return n.host.Close()
	case err := <-errc:
		return err
	}
}

// appendUniq appends s to slice only if not already present.
func appendUniq(slice []string, s string) []string {
	for _, existing := range slice {
		if existing == s {
			return slice
		}
	}
	return append(slice, s)
}

// parseBootstrapPeers converts multiaddr strings to peer.AddrInfo.
func parseBootstrapPeers(addrs []string) ([]peer.AddrInfo, error) {
	var out []peer.AddrInfo
	for _, s := range addrs {
		ma, err := multiaddr.NewMultiaddr(s)
		if err != nil {
			return nil, fmt.Errorf("invalid bootstrap addr %q: %w", s, err)
		}
		ai, err := peer.AddrInfoFromP2pAddr(ma)
		if err != nil {
			return nil, fmt.Errorf("bootstrap addr %q has no /p2p component: %w", s, err)
		}
		out = append(out, *ai)
	}
	return out, nil
}

func cmdApprove(args []string) error {
	fs := flag.NewFlagSet("approve", flag.ExitOnError)
	if len(args) < 1 {
		return fmt.Errorf("usage: blockstack approve <node-name|peer-id> [--role R]")
	}
	who := args[0]
	role := fs.String("role", "", "role to grant (default: the requested role)")
	_ = fs.Parse(args[1:])
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	u := base + "/approve?peer=" + url.QueryEscape(who)
	if *role != "" {
		u += "&role=" + url.QueryEscape(*role)
	}
	resp, err := http.Post(u, "application/json", nil)
	if err != nil {
		return fmt.Errorf("daemon unreachable (is `blockstack start` running?): %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s", body)
	}
	fmt.Printf("approved:\n%s", body)
	return nil
}

func cmdRequests(args []string) error {
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	resp, err := http.Get(base + "/requests")
	if err != nil {
		return fmt.Errorf("daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s", body)
	}
	var reqs []JoinReq
	if json.Unmarshal(body, &reqs) != nil {
		fmt.Print(string(body))
		return nil
	}
	if len(reqs) == 0 {
		fmt.Println("(no join requests)")
		return nil
	}
	fmt.Printf("%-28s %-12s %-10s %s\n", "NODE", "REQUESTED", "GRANTED", "STATE")
	for _, r := range reqs {
		state := "pending"
		if r.Approved {
			state = "approved"
		}
		fmt.Printf("%-28s %-12s %-10s %s\n", r.NodeName, r.RequestedRole, r.GrantedRole, state)
	}
	return nil
}

// ---- CLI client (talks to local daemon) ----

func ctrlBase() (string, error) {
	cfg, err := loadConfig()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("http://127.0.0.1:%d", cfg.CtrlPort), nil
}

func cmdPut(args []string) error {
	fs := flag.NewFlagSet("put", flag.ExitOnError)
	name := fs.String("name", "", "pool name (default: file base name)")
	if len(args) < 1 {
		return fmt.Errorf("usage: blockstack put <file> [--name NAME]")
	}
	path := args[0]
	_ = fs.Parse(args[1:]) // flags may follow the positional
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	nm := *name
	if nm == "" {
		nm = filepath.Base(path)
	}
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	// Stream the file as the request body (no whole-file buffering); set
	// ContentLength so the daemon/server can frame it.
	req, err := http.NewRequest(http.MethodPost, base+"/put?name="+url.QueryEscape(nm), f)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if fi, err := f.Stat(); err == nil {
		req.ContentLength = fi.Size()
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("daemon unreachable (is `blockstack start` running?): %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s", body)
	}
	fmt.Printf("uploaded %q\n%s", nm, body)
	return nil
}

func cmdGet(args []string) error {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	out := fs.String("out", "", "output file (default: stdout)")
	if len(args) < 1 {
		return fmt.Errorf("usage: blockstack get <name> [--out FILE]")
	}
	name := args[0]
	_ = fs.Parse(args[1:]) // flags may follow the positional
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	resp, err := http.Get(base + "/get?name=" + url.QueryEscape(name))
	if err != nil {
		return fmt.Errorf("daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s", body)
	}
	// Stream the response straight to the destination (no whole-file buffering).
	if *out == "" {
		_, err := io.Copy(os.Stdout, resp.Body)
		return err
	}
	f, err := os.Create(*out)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}

func cmdRm(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: blockstack rm <name>")
	}
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	resp, err := http.Post(base+"/rm?name="+url.QueryEscape(args[0]), "", nil)
	if err != nil {
		return fmt.Errorf("daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s", body)
	}
	fmt.Printf("removed %s\n", args[0])
	return nil
}

func cmdMv(args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: blockstack mv <old> <new>")
	}
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	resp, err := http.Post(base+"/mv?from="+url.QueryEscape(args[0])+"&to="+url.QueryEscape(args[1]), "", nil)
	if err != nil {
		return fmt.Errorf("daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s", body)
	}
	fmt.Printf("renamed %s -> %s\n", args[0], args[1])
	return nil
}

func cmdLs(args []string) error {
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	resp, err := http.Get(base + "/ls")
	if err != nil {
		return fmt.Errorf("daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	var rows []lsRow
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return err
	}
	if len(rows) == 0 {
		fmt.Println("(pool empty)")
		return nil
	}
	fmt.Printf("%-24s %10s %8s %s\n", "NAME", "SIZE", "COPIES", "STATUS")
	for _, r := range rows {
		status := "ONLINE"
		if r.Deleted {
			status = "DELETED"
		} else if !r.Online {
			status = "OFFLINE"
		}
		fmt.Printf("%-24s %10d %8d %s\n", r.Name, r.Size, r.Holders, status)
	}
	return nil
}

func cmdStatus(args []string) error {
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	resp, err := http.Get(base + "/status")
	if err != nil {
		return fmt.Errorf("daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	fmt.Print(string(body))
	return nil
}

func cmdGC(args []string) error {
	base, err := ctrlBase()
	if err != nil {
		return err
	}
	resp, err := http.Post(base+"/gc", "", nil)
	if err != nil {
		return fmt.Errorf("daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s", body)
	}
	var result struct {
		BlocksDeleted int   `json:"blocks_deleted"`
		BytesFreed    int64 `json:"bytes_freed"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		fmt.Print(string(body))
		return nil
	}
	fmt.Printf("gc: %d blocks deleted, %d bytes freed\n", result.BlocksDeleted, result.BytesFreed)
	return nil
}
