package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/state"
)

type adminAuthenticator interface {
	AuthenticateAdmin(context.Context, [32]byte) (state.Admin, error)
}

func authorizeAdmin(w http.ResponseWriter, r *http.Request, store adminAuthenticator, action string) bool {
	if r.TLS == nil {
		writeAPIError(w, http.StatusBadRequest, action+" requires HTTPS")
		return false
	}
	if headers := r.Header.Values("Authorization"); len(headers) == 1 {
		scheme, token, _ := strings.Cut(headers[0], " ")
		if strings.EqualFold(scheme, "Bearer") {
			if digest, err := identity.AdminTokenDigest([]byte(token)); err == nil {
				_, err := store.AuthenticateAdmin(r.Context(), digest)
				if err == nil {
					return true
				}
				if !errors.Is(err, state.ErrNotFound) {
					writeAPIError(w, http.StatusInternalServerError, "could not authenticate "+action)
					return false
				}
			}
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeAPIError(w, http.StatusUnauthorized, "valid administrator bearer token required")
	return false
}

func writeAPIError(w http.ResponseWriter, status int, message string) {
	writeAPIJSON(w, status, struct {
		Error string `json:"error"`
	}{Error: message})
}

func writeAPIJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
