//go:build !linux

package main

import (
	"context"
	"fmt"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// mountPool is unimplemented off Linux. macOS needs macFUSE and Windows needs
// WinFSP/Dokan bindings — tracked in the roadmap.
func mountPool(ctx context.Context, n *Node, dir string) (*fuse.Server, error) {
	return nil, fmt.Errorf("mount not supported on this OS yet (Linux only; macFUSE/WinFSP planned)")
}
