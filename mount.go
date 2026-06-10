//go:build linux

package main

import (
	"context"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// mountPool mounts the pool as a read-write filesystem at dir. The user sees every
// pool file as a normal file; reading one transparently fetches the encrypted
// block from whichever holder is online and decrypts it. Files whose holders are
// all offline still appear in the listing but fail to open (EIO) — matching the
// "listed but not viewable" requirement. Writing a file into the mount (if the
// node's role may upload) encrypts + stores + replicates + gossips it on close,
// making it a pool object visible to every node (write-through).
func mountPool(ctx context.Context, n *Node, dir string) (*fuse.Server, error) {
	root := &poolRoot{node: n}
	server, err := fs.Mount(dir, root, &fs.Options{
		MountOptions: fuse.MountOptions{
			FsName: "blockstack",
			Name:   "blockstack",
		},
	})
	if err != nil {
		return nil, err
	}
	go func() {
		<-ctx.Done()
		_ = server.Unmount()
	}()
	return server, nil
}

// poolRoot is the mount root directory.
type poolRoot struct {
	fs.Inode
	node *Node
}

var (
	_ fs.NodeReaddirer = (*poolRoot)(nil)
	_ fs.NodeLookuper  = (*poolRoot)(nil)
	_ fs.NodeCreater   = (*poolRoot)(nil)
	_ fs.NodeUnlinker  = (*poolRoot)(nil)
	_ fs.NodeRenamer   = (*poolRoot)(nil)
)

func (r *poolRoot) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	var entries []fuse.DirEntry
	for _, e := range r.node.index.list() {
		if e.Deleted {
			continue
		}
		entries = append(entries, fuse.DirEntry{Name: e.Name, Mode: fuse.S_IFREG})
	}
	return fs.NewListDirStream(entries), 0
}

func (r *poolRoot) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	e, ok := r.node.index.get(name)
	if !ok || e.Deleted {
		return nil, syscall.ENOENT
	}
	child := &poolFile{node: r.node, name: name}
	out.Attr.Mode = child.mode()
	out.Attr.Size = uint64(e.Size)
	inode := r.NewInode(ctx, child, fs.StableAttr{Mode: fuse.S_IFREG})
	return inode, 0
}

// Create handles a freshly created file (e.g. `cp src mnt/dst`, `echo x > mnt/f`).
// The role gate applies: a contributor (storage-only) gets EACCES, mirroring the
// 403 the HTTP control API returns on put. The new file is buffered in memory and
// committed to the pool on close (see poolWriteHandle).
func (r *poolRoot) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	if !r.node.canWrite() {
		return nil, nil, 0, syscall.EACCES
	}
	child := &poolFile{node: r.node, name: name}
	inode := r.NewInode(ctx, child, fs.StableAttr{Mode: fuse.S_IFREG})
	out.Attr.Mode = 0o644
	out.Attr.Size = 0
	// dirty=true so an empty create (touch) still materialises a pool object.
	h := &poolWriteHandle{node: r.node, name: name, dirty: true}
	return inode, h, fuse.FOPEN_DIRECT_IO, 0
}

// Unlink tombstones a pool file (`rm mnt/f`). Role-gated like Create: a
// contributor gets EACCES, mirroring the HTTP 403. The tombstone gossips, so the
// file vanishes from every node's listing. Data blocks are reclaimed later.
func (r *poolRoot) Unlink(ctx context.Context, name string) syscall.Errno {
	if !r.node.canWrite() {
		return syscall.EACCES
	}
	e, ok := r.node.index.get(name)
	if !ok || e.Deleted {
		return syscall.ENOENT
	}
	cctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := r.node.deleteEntry(cctx, name); err != nil {
		return syscall.EIO
	}
	return 0
}

// Rename moves a pool file to a new name (`mv mnt/a mnt/b`). Flat namespace only:
// the pool has no directories, so newParent must be this same root. Role-gated.
func (r *poolRoot) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if !r.node.canWrite() {
		return syscall.EACCES
	}
	if _, ok := newParent.(*poolRoot); !ok {
		return syscall.EXDEV // can't move outside the flat pool namespace
	}
	cctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := r.node.renameEntry(cctx, name, newName); err != nil {
		return syscall.EIO
	}
	return 0
}

// poolFile is one file in the pool.
type poolFile struct {
	fs.Inode
	node *Node
	name string
}

var (
	_ fs.NodeOpener    = (*poolFile)(nil)
	_ fs.NodeGetattrer = (*poolFile)(nil)
	_ fs.NodeSetattrer = (*poolFile)(nil)
)

// mode reports the file mode shown to the kernel: writable (0644) when this node's
// role may upload, read-only (0444) otherwise.
func (f *poolFile) mode() uint32 {
	if f.node.canWrite() {
		return 0o644
	}
	return 0o444
}

func (f *poolFile) Getattr(ctx context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	// A write in progress (e.g. cp's fstat right after create) isn't in the index
	// yet — report the live buffer size from its handle instead of ENOENT.
	if wh, ok := fh.(*poolWriteHandle); ok {
		out.Mode = f.mode()
		out.Size = wh.size()
		return 0
	}
	e, ok := f.node.index.get(f.name)
	if !ok {
		return syscall.ENOENT
	}
	out.Mode = f.mode()
	out.Size = uint64(e.Size)
	return 0
}

// Setattr accepts chmod/truncate/utimes nominally so tools like `cp` (which
// ftruncate + chmod a freshly created file) don't fail. The pool object's real
// size is whatever the write handle commits on close, so truncation here is a
// no-op beyond echoing the requested size back.
func (f *poolFile) Setattr(ctx context.Context, fh fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	out.Mode = f.mode()
	if sz, ok := in.GetSize(); ok {
		out.Size = sz
	} else if e, ok := f.node.index.get(f.name); ok {
		out.Size = uint64(e.Size)
	}
	return 0
}

// loadPlain reassembles + decrypts the whole file from its chunks. Returns EIO if
// any chunk is unreachable (offline), so a listed-but-offline file cannot be opened.
func (f *poolFile) loadPlain(ctx context.Context) ([]byte, syscall.Errno) {
	e, ok := f.node.index.get(f.name)
	if !ok {
		return nil, syscall.ENOENT
	}
	plain, err := f.node.readFile(ctx, e)
	if err != nil {
		return nil, syscall.EIO // a chunk's holders are all offline
	}
	return plain, 0
}

// Open serves reads from a decrypted in-memory copy. A write-intent open returns
// a buffering write handle (role-gated): O_TRUNC starts empty, otherwise the
// existing content is preloaded for in-place modification. The buffer is
// committed to the pool on close.
func (f *poolFile) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if flags&(syscall.O_WRONLY|syscall.O_RDWR) != 0 {
		if !f.node.canWrite() {
			return nil, 0, syscall.EACCES
		}
		h := &poolWriteHandle{node: f.node, name: f.name}
		if flags&syscall.O_TRUNC != 0 {
			h.dirty = true // truncated to empty; commit even if nothing is written
		} else {
			plain, errno := f.loadPlain(ctx)
			if errno != 0 {
				return nil, 0, errno
			}
			h.data = plain
		}
		return h, fuse.FOPEN_DIRECT_IO, 0
	}
	plain, errno := f.loadPlain(ctx)
	if errno != 0 {
		return nil, 0, errno
	}
	return &poolHandle{data: plain}, fuse.FOPEN_KEEP_CACHE, 0
}

// poolHandle serves reads from the decrypted bytes held in memory.
type poolHandle struct {
	data []byte
}

var _ fs.FileReader = (*poolHandle)(nil)

func (h *poolHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off >= int64(len(h.data)) {
		return fuse.ReadResultData(nil), 0
	}
	end := off + int64(len(dest))
	if end > int64(len(h.data)) {
		end = int64(len(h.data))
	}
	return fuse.ReadResultData(h.data[off:end]), 0
}

// poolWriteHandle buffers writes in memory and commits the whole file to the pool
// (encrypt + store + replicate + gossip) on flush/close — write-through. The
// buffer is the full plaintext; commit reuses the same path as the HTTP put.
type poolWriteHandle struct {
	node  *Node
	name  string
	mu    sync.Mutex
	data  []byte
	dirty bool
}

var (
	_ fs.FileWriter    = (*poolWriteHandle)(nil)
	_ fs.FileFlusher   = (*poolWriteHandle)(nil)
	_ fs.FileReleaser  = (*poolWriteHandle)(nil)
	_ fs.FileGetattrer = (*poolWriteHandle)(nil)
)

func (h *poolWriteHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	h.mu.Lock()
	defer h.mu.Unlock()
	end := off + int64(len(data))
	if end > int64(len(h.data)) {
		buf := make([]byte, end)
		copy(buf, h.data)
		h.data = buf
	}
	copy(h.data[off:end], data)
	h.dirty = true
	return uint32(len(data)), 0
}

func (h *poolWriteHandle) Getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	out.Mode = 0o644
	out.Size = h.size()
	return 0
}

// size reports the current buffered length under lock.
func (h *poolWriteHandle) size() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return uint64(len(h.data))
}

// Flush commits on close(2); Release on the final handle drop. Both route through
// commit, which clears the dirty flag so the put happens at most once.
func (h *poolWriteHandle) Flush(ctx context.Context) syscall.Errno   { return h.commit() }
func (h *poolWriteHandle) Release(ctx context.Context) syscall.Errno { return h.commit() }

func (h *poolWriteHandle) commit() syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.dirty {
		return 0
	}
	cctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, _, err := h.node.putFile(cctx, h.name, h.data); err != nil {
		return syscall.EIO
	}
	h.dirty = false
	return 0
}
