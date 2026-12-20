package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
)

// ErrRegistrationRequestTooLarge means the encoded body exceeds the API's size limit.
var ErrRegistrationRequestTooLarge = errors.New("registration request exceeds size limit after JSON encoding")

func (c *Client) register(ctx context.Context, operation, token, key string, input, receipt any, path ...string) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("an idempotency key is required")
	}
	body, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("encode %s request: %w", operation, err)
	}
	if len(body) > api.MaxRegistrationRequestBytes {
		return ErrRegistrationRequestTooLarge
	}
	request, err := c.newAuthenticatedRequest(ctx, http.MethodPost, token, bytes.NewReader(body), path...)
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	return c.doJSON(request, operation, http.StatusCreated, receipt)
}
