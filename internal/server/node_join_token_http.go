package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

type adminNodeJoinTokenStore interface {
	adminAuthenticator
	IssueNodeJoinToken(context.Context, state.IssueNodeJoinTokenRequest) (state.NodeJoinToken, bool, error)
}

// RegisterNodeJoinTokenRoute lets the administrator register enrollment verifiers.
func RegisterNodeJoinTokenRoute(mux *http.ServeMux, store adminNodeJoinTokenStore) {
	mux.HandleFunc("POST /v1/clusters/{cluster}/node-join-tokens", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !authorizeAdmin(w, r, store, "node join token issuance") {
			return
		}
		var request api.IssueNodeJoinTokenRequest
		key, ok := readRegistrationRequest(w, r, "node join token", &request)
		if !ok {
			return
		}
		clusterID := r.PathValue("cluster")
		if !api.ValidAddressName(clusterID) || strings.TrimSpace(request.Location) == "" || request.ExpiresAt.IsZero() {
			writeAPIError(w, http.StatusBadRequest, "node join token issuance requires a valid cluster ID, location and expiry")
			return
		}
		digest, ok := parseNodeJoinTokenDigest(request.TokenDigest)
		if !ok {
			writeAPIError(w, http.StatusBadRequest, "token-digest must contain a nonzero SHA-256 digest encoded as 64 hexadecimal characters")
			return
		}
		token, _, err := store.IssueNodeJoinToken(r.Context(), state.IssueNodeJoinTokenRequest{
			ClusterID: clusterID, Location: request.Location, IdempotencyKey: key, TokenDigest: digest, ExpiresAt: request.ExpiresAt,
		})
		switch {
		case errors.Is(err, state.ErrNodeJoinTokenExpired):
			writeAPIError(w, http.StatusBadRequest, "node join token expiry must be in the future")
		case errors.Is(err, state.ErrNotFound):
			writeAPIError(w, http.StatusNotFound, "cluster or declared location not found")
		case errors.Is(err, state.ErrConflict):
			writeAPIError(w, http.StatusConflict, "token digest or request key conflicts with an existing issuance")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not record node join token issuance")
		default:
			writeAPIJSON(w, http.StatusCreated, api.NodeJoinTokenIssued{ID: token.ID, ClusterID: token.ClusterID,
				Location: token.Location, DeclarationID: token.DeclarationID, ExpiresAt: token.ExpiresAt})
		}
	})
}

func parseNodeJoinTokenDigest(value string) ([sha256.Size]byte, bool) {
	var digest [sha256.Size]byte
	if len(value) != hex.EncodedLen(len(digest)) {
		return digest, false
	}
	_, err := hex.Decode(digest[:], []byte(value))
	return digest, err == nil && digest != ([sha256.Size]byte{})
}
