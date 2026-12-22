package identity

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
)

// GenerateNodeJoinToken returns an opaque bearer credential and its verifier.
// The verifier is computed from the exact credential text without a line ending.
func GenerateNodeJoinToken() (string, [sha256.Size]byte) {
	var entropy [32]byte
	rand.Read(entropy[:])
	token := "njt_" + hex.EncodeToString(entropy[:])
	return token, sha256.Sum256([]byte(token))
}
