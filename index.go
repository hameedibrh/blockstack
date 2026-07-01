package main

import (
	"encoding/json"
	"os"
	"sort"
	"sync"
)

// Entry is one file in the pool. The pool-wide index is the union of all entries.
// This is what makes the pool "viewable as one" — every node holds the full index,
// but only ciphertext blocks for the subset it stores.
type Entry struct {
	Name    string   `json:"name"`    // logical pool path/name
	Size    int64    `json:"size"`    // plaintext size
	CID     string   `json:"cid"`     // manifest root: sha256 over the ordered chunk CIDs
	Chunks  []string `json:"chunks"`  // ordered content addresses of the encrypted chunk blocks
	Holders []string `json:"holders"` // peer IDs holding the full chunk set (redundancy set)
	ModTime int64    `json:"mod_time"`
	Deleted bool     `json:"deleted"`

	Uploader     string `json:"uploader"`      // peer ID of the uploading node
	UploaderRole string `json:"uploader_role"` // role asserted at upload time
	Sig          []byte `json:"sig"`           // uploader signature over the signed fields
}

// Index is the merged, persisted pool manifest.
type Index struct {
	mu      sync.RWMutex
	entries map[string]Entry // keyed by Name
	path    string
}

func newIndex(path string) *Index {
	idx := &Index{entries: map[string]Entry{}, path: path}
	if b, err := os.ReadFile(path); err == nil {
		var list []Entry
		if json.Unmarshal(b, &list) == nil {
			for _, e := range list {
				idx.entries[e.Name] = e
			}
		}
	}
	return idx
}

// merge applies a gossiped entry, last-writer-wins by ModTime. Holder sets union.
func (i *Index) merge(e Entry) {
	i.mu.Lock()
	defer i.mu.Unlock()
	cur, ok := i.entries[e.Name]
	if !ok || e.ModTime > cur.ModTime {
		// newer revision wins, but union holders so we don't lose redundancy info
		e.Holders = unionHolders(cur.Holders, e.Holders)
		i.entries[e.Name] = e
	} else if e.ModTime == cur.ModTime && e.CID == cur.CID {
		cur.Holders = unionHolders(cur.Holders, e.Holders)
		i.entries[e.Name] = cur
	}
	i.persistLocked()
}

func (i *Index) put(e Entry) {
	i.mu.Lock()
	i.entries[e.Name] = e
	i.persistLocked()
	i.mu.Unlock()
}

func (i *Index) get(name string) (Entry, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	e, ok := i.entries[name]
	return e, ok
}

// addHolder unions a holder into an entry and returns the updated copy.
// Holder set grows on equal-revision merges, so this propagates via gossip.
func (i *Index) addHolder(name, holder string) (Entry, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	e, ok := i.entries[name]
	if !ok {
		return Entry{}, false
	}
	e.Holders = unionHolders(e.Holders, []string{holder})
	i.entries[name] = e
	i.persistLocked()
	return e, true
}

// liveCIDs returns the set of chunk CIDs referenced by non-deleted entries.
// Used by the GC sweep to identify blocks that must be kept.
func (i *Index) liveCIDs() map[string]bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	live := map[string]bool{}
	for _, e := range i.entries {
		if !e.Deleted {
			for _, cid := range e.Chunks {
				live[cid] = true
			}
		}
	}
	return live
}

func (i *Index) list() []Entry {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out := make([]Entry, 0, len(i.entries))
	for _, e := range i.entries {
		out = append(out, e)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Name < out[b].Name })
	return out
}

func (i *Index) persistLocked() {
	list := make([]Entry, 0, len(i.entries))
	for _, e := range i.entries {
		list = append(list, e)
	}
	b, _ := json.MarshalIndent(list, "", "  ")
	_ = os.WriteFile(i.path, b, 0o600)
}

func unionHolders(a, b []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range append(append([]string{}, a...), b...) {
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
