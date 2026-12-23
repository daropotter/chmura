package identity

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

const nodeJoinTokenPrefix = "njt_"

// NodeJoinTokenLength is the encoded length without a file line ending.
const NodeJoinTokenLength = len(nodeJoinTokenPrefix) + 2*sha256.Size

// GenerateNodeJoinToken returns an opaque bearer credential and its verifier.
// The verifier is computed from the exact credential text without a line ending.
func GenerateNodeJoinToken() (string, [sha256.Size]byte) {
	var entropy [32]byte
	rand.Read(entropy[:])
	token := nodeJoinTokenPrefix + hex.EncodeToString(entropy[:])
	return token, sha256.Sum256([]byte(token))
}

// NodeJoinTokenDigest validates the presented credential and derives its stored verifier.
func NodeJoinTokenDigest(token string) ([sha256.Size]byte, bool) {
	random, ok := strings.CutPrefix(token, nodeJoinTokenPrefix)
	if !ok || len(random) != hex.EncodedLen(sha256.Size) {
		return [sha256.Size]byte{}, false
	}
	for _, ch := range random {
		if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
			return [sha256.Size]byte{}, false
		}
	}
	return sha256.Sum256([]byte(token)), true
}
