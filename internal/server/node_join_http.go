package server

import (
	"context"
	"crypto"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/state"
)

type nodeEnrollmentStore interface {
	RedeemNodeJoinToken(context.Context, state.RedeemNodeJoinTokenRequest) (state.Node, bool, error)
	RedeemNodeJoinTokenWithCertificate(context.Context, state.RedeemNodeJoinTokenRequest, func(state.Node) ([]byte, error)) (state.NodeEnrollment, bool, error)
}

// RegisterNodeJoinRoute lets a node redeem its token with proof of key possession.
func RegisterNodeJoinRoute(mux *http.ServeMux, store nodeEnrollmentStore, issuer *identity.NodeCertificateIssuer) {
	mux.HandleFunc("POST /v1/nodes/join", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.TLS == nil {
			writeAPIError(w, http.StatusBadRequest, "node join requires HTTPS")
			return
		}
		tokenDigest, ok := nodeJoinBearerDigest(r)
		if !ok {
			rejectNodeJoinToken(w)
			return
		}
		var request api.JoinNodeRequest
		key, ok := readRegistrationRequest(w, r, "node join", &request)
		if !ok {
			return
		}
		publicKey, publicKeyDigest, ok := verifyNodeJoinCSR(request.CSR)
		if !ok {
			writeAPIError(w, http.StatusBadRequest, "node join requires a valid signed certificate request")
			return
		}
		if request.RequireCertificate && issuer == nil {
			writeAPIError(w, http.StatusServiceUnavailable, "node client certificate issuance is not configured")
			return
		}
		redemption := state.RedeemNodeJoinTokenRequest{
			TokenDigest: tokenDigest, PublicKeyDigest: publicKeyDigest, IdempotencyKey: key,
		}
		var enrollment state.NodeEnrollment
		var err error
		if issuer == nil {
			enrollment.Node, _, err = store.RedeemNodeJoinToken(r.Context(), redemption)
		} else {
			enrollment, _, err = store.RedeemNodeJoinTokenWithCertificate(r.Context(), redemption, func(node state.Node) ([]byte, error) {
				return issuer.Issue(node.ID, publicKey)
			})
		}
		switch {
		case errors.Is(err, state.ErrNotFound), errors.Is(err, state.ErrNodeJoinTokenExpired):
			rejectNodeJoinToken(w)
		case errors.Is(err, state.ErrConflict):
			writeAPIError(w, http.StatusConflict, "node join conflicts with an existing enrollment")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not record node join")
		default:
			node := enrollment.Node
			writeAPIJSON(w, http.StatusCreated, api.NodeJoined{
				ID: node.ID, ClusterID: node.ClusterID, Location: node.Location, DeclarationID: node.DeclarationID,
				CertificateDER: enrollment.CertificateDER,
			})
		}
	})
}

func nodeJoinBearerDigest(r *http.Request) ([sha256.Size]byte, bool) {
	headers := r.Header.Values("Authorization")
	if len(headers) == 1 {
		scheme, token, _ := strings.Cut(headers[0], " ")
		if strings.EqualFold(scheme, "Bearer") {
			return identity.NodeJoinTokenDigest(token)
		}
	}
	return [sha256.Size]byte{}, false
}

func rejectNodeJoinToken(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeAPIError(w, http.StatusUnauthorized, "valid node join bearer token required")
}

func verifyNodeJoinCSR(der []byte) (crypto.PublicKey, [sha256.Size]byte, bool) {
	csr, err := x509.ParseCertificateRequest(der)
	if err != nil {
		return nil, [sha256.Size]byte{}, false
	}
	// CheckSignature also accepts legacy SHA-1 signatures.
	switch csr.SignatureAlgorithm {
	case x509.SHA1WithRSA, x509.DSAWithSHA1, x509.ECDSAWithSHA1:
		return nil, [sha256.Size]byte{}, false
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, [sha256.Size]byte{}, false
	}
	// Re-encode the verified key to give equivalent encodings the same identity.
	publicKey, err := x509.MarshalPKIXPublicKey(csr.PublicKey)
	if err != nil {
		return nil, [sha256.Size]byte{}, false
	}
	return csr.PublicKey, sha256.Sum256(publicKey), true
}
