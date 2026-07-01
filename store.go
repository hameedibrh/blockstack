package main

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// BlockStore is a flat content-addressed store of opaque encrypted blocks.
// A node only ever sees ciphertext on disk; it cannot read what it holds.
type BlockStore struct {
	dir string
}

func newBlockStore(dir string) (*BlockStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &BlockStore{dir: dir}, nil
}

func (s *BlockStore) path(cid string) string { return filepath.Join(s.dir, cid) }

func (s *BlockStore) has(cid string) bool {
	_, err := os.Stat(s.path(cid))
	return err == nil
}

// put stores a block, verifying the CID matches its contents.
func (s *BlockStore) put(cid string, data []byte) error {
	if cidOf(data) != cid {
		return fmt.Errorf("cid mismatch: block does not hash to %s", cid)
	}
	tmp := s.path(cid) + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path(cid))
}

func (s *BlockStore) get(cid string) ([]byte, error) {
	return os.ReadFile(s.path(cid))
}

// gc removes unreferenced blocks older than minAge. Returns (blocksDeleted, bytesFreed, error).
// minAge prevents deleting blocks that were written by an in-flight putStream but not yet
// indexed (putStream stores each chunk before calling index.put at the end of the upload).
func (s *BlockStore) gc(liveCIDs map[string]bool, minAge time.Duration) (int, int64, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0, 0, err
	}
	cutoff := time.Now().Add(-minAge)
	var deleted int
	var freed int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if liveCIDs[name] {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if info.ModTime().After(cutoff) {
			continue // too recent; might be an in-progress upload
		}
		freed += info.Size()
		if err := os.Remove(s.path(name)); err == nil {
			deleted++
		}
	}
	return deleted, freed, nil
}

// usedBytes returns total bytes held locally.
func (s *BlockStore) usedBytes() int64 {
	var total int64
	entries, _ := os.ReadDir(s.dir)
	for _, e := range entries {
		if info, err := e.Info(); err == nil {
			total += info.Size()
		}
	}
	return total
}
