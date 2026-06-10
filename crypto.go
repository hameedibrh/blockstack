package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/nacl/box"
)

// encrypt seals plaintext with AES-256-GCM under the pool key.
// Output = nonce(12) || ciphertext||tag. Nobody without the pool key can read it.
func encrypt(key, plain []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(nonce, nonce, plain, nil), nil
}

// decrypt reverses encrypt.
func decrypt(key, blob []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	if len(blob) < ns {
		return nil, fmt.Errorf("ciphertext too short")
	}
	return gcm.Open(nil, blob[:ns], blob[ns:], nil)
}

// cidOf returns the content address of an (encrypted) block: sha256 hex.
func cidOf(ciphertext []byte) string {
	h := sha256.Sum256(ciphertext)
	return hex.EncodeToString(h[:])
}

// chunkSize is the plaintext slice size per block (1 MiB). Files larger than this
// are split so neither put nor read holds the whole file in memory at once.
const chunkSize = 1 << 20

// manifestCID is a file's content address: sha256 over its ordered chunk CIDs.
// Because the signed Entry commits to CID, this root transitively authenticates
// the exact chunk list (an attacker cannot swap chunks without breaking the sig
// once acceptEntry checks CID == manifestCID(Chunks)). A zero-chunk (empty) file
// hashes the empty string, giving every empty file the same stable CID.
func manifestCID(chunkCIDs []string) string {
	h := sha256.New()
	for _, c := range chunkCIDs {
		h.Write([]byte(c))
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// splitChunks slices plaintext into chunkSize pieces (the last may be short).
// Returns a single empty slice's worth of zero chunks for empty input.
func splitChunks(plain []byte) [][]byte {
	if len(plain) == 0 {
		return nil
	}
	var out [][]byte
	for off := 0; off < len(plain); off += chunkSize {
		end := off + chunkSize
		if end > len(plain) {
			end = len(plain)
		}
		out = append(out, plain[off:end])
	}
	return out
}

// entryCanon is the canonical byte form of an entry's immutable fields.
// Holders are deliberately excluded — they change as redundancy is repaired,
// so any node may extend the holder set without invalidating the signature.
func entryCanon(e Entry) []byte {
	return []byte(fmt.Sprintf("%s|%d|%s|%d|%t|%s|%s",
		e.Name, e.Size, e.CID, e.ModTime, e.Deleted, e.Uploader, e.UploaderRole))
}

// signEntry signs an entry's canonical form with the uploader's identity key.
func signEntry(priv crypto.PrivKey, e Entry) ([]byte, error) {
	return priv.Sign(entryCanon(e))
}

// verifyEntry checks the signature against the uploader's peer ID public key.
// ed25519 peer IDs embed the public key, so no key distribution is needed.
func verifyEntry(e Entry) bool {
	if e.Uploader == "" || len(e.Sig) == 0 {
		return false
	}
	pid, err := peer.Decode(e.Uploader)
	if err != nil {
		return false
	}
	pub, err := pid.ExtractPublicKey()
	if err != nil {
		return false
	}
	ok, err := pub.Verify(entryCanon(e), e.Sig)
	return err == nil && ok
}

// canUpload reports whether a role is permitted to add files to the pool.
// Contributors only pledge storage; admins and maintainers may upload.
func canUpload(role string) bool {
	return role == roleAdmin || role == roleMaintainer
}

// ---- node "box" keypair: X25519, used to receive the sealed pool key ----

// loadOrCreateBoxKey loads (or generates) the node's 32-byte X25519 private key.
func loadOrCreateBoxKey() ([32]byte, error) {
	var priv [32]byte
	if b, err := os.ReadFile(boxKeyPath()); err == nil && len(b) == 32 {
		copy(priv[:], b)
		return priv, nil
	}
	if _, err := io.ReadFull(rand.Reader, priv[:]); err != nil {
		return priv, err
	}
	if err := os.MkdirAll(home(), 0o700); err != nil {
		return priv, err
	}
	if err := os.WriteFile(boxKeyPath(), priv[:], 0o600); err != nil {
		return priv, err
	}
	return priv, nil
}

// boxPublic derives the X25519 public key from a private key.
func boxPublic(priv [32]byte) [32]byte {
	var pub [32]byte
	curve25519.ScalarBaseMult(&pub, &priv)
	return pub
}

// boxPubB64 returns this node's X25519 public key (base64), shared in join requests.
func boxPubB64() (string, error) {
	priv, err := loadOrCreateBoxKey()
	if err != nil {
		return "", err
	}
	pub := boxPublic(priv)
	return hex.EncodeToString(pub[:]), nil
}

// sealToBox anonymously seals a message to a recipient's X25519 public key (hex).
func sealToBox(recipientPubHex string, msg []byte) ([]byte, error) {
	pb, err := hex.DecodeString(recipientPubHex)
	if err != nil || len(pb) != 32 {
		return nil, fmt.Errorf("bad recipient box pubkey")
	}
	var pub [32]byte
	copy(pub[:], pb)
	return box.SealAnonymous(nil, msg, &pub, rand.Reader)
}

// openBox opens an anonymous sealed box addressed to this node.
func openBox(sealed []byte) ([]byte, error) {
	priv, err := loadOrCreateBoxKey()
	if err != nil {
		return nil, err
	}
	pub := boxPublic(priv)
	out, ok := box.OpenAnonymous(nil, sealed, &pub, &priv)
	if !ok {
		return nil, fmt.Errorf("sealed pool key failed to open")
	}
	return out, nil
}
