package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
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

// jsonMutationKey validates the headers shared by authenticated JSON writes.
func jsonMutationKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || strings.TrimSpace(keys[0]) == "" {
		writeAPIError(w, http.StatusBadRequest, "one Idempotency-Key header is required")
		return "", false
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeAPIError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return "", false
	}
	return keys[0], true
}

func decodeJSONRequest(w http.ResponseWriter, r *http.Request, maxBytes int64, request any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(request); err != nil {
		return err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("additional JSON value")
		}
		return err
	}
	return nil
}

func readRegistrationRequest(w http.ResponseWriter, r *http.Request, resource string, request any) (string, bool) {
	key, ok := jsonMutationKey(w, r)
	if !ok {
		return "", false
	}
	if err := decodeJSONRequest(w, r, api.MaxRegistrationRequestBytes, request); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, resource+" request is too large")
		} else {
			writeAPIError(w, http.StatusBadRequest, "expected one JSON "+resource+" request")
		}
		return "", false
	}
	return key, true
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
