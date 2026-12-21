package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
)

// ErrClusterApplyRequestTooLarge means the encoded declaration exceeds the API limit.
var ErrClusterApplyRequestTooLarge = errors.New("cluster apply request exceeds size limit after JSON encoding")

// ClusterApplyBase reads the current declaration base for an existing cluster.
func (c *Client) ClusterApplyBase(ctx context.Context, clusterID, token string) (api.ClusterApplyBase, error) {
	request, err := c.newClusterApplyRequest(ctx, http.MethodGet, clusterID, "apply-base", token, nil)
	if err != nil {
		return api.ClusterApplyBase{}, err
	}
	var response struct {
		Version    *int64  `json:"base-version"`
		RevisionID *string `json:"base-revision-id"`
	}
	if err := c.doJSON(request, "cluster apply base lookup", http.StatusOK, &response); err != nil {
		return api.ClusterApplyBase{}, err
	}
	if response.Version == nil || response.RevisionID == nil || *response.Version < 0 ||
		(*response.Version == 0 && *response.RevisionID != "") ||
		(*response.Version > 0 && !api.ValidAddressName(*response.RevisionID)) {
		return api.ClusterApplyBase{}, errors.New("invalid cluster apply base version or revision ID")
	}
	return api.ClusterApplyBase{Version: *response.Version, RevisionID: *response.RevisionID}, nil
}

// SubmitClusterApply writes the desired declaration. Reuse the same base,
// manifest and key to recover the original receipt after a lost response.
func (c *Client) SubmitClusterApply(ctx context.Context, clusterID, token, key string, submission api.ClusterApplyRequest) (api.ClusterApplyAccepted, error) {
	if strings.TrimSpace(key) == "" {
		return api.ClusterApplyAccepted{}, errors.New("an idempotency key is required")
	}
	body, err := encodeClusterApplyRequest(submission)
	if err != nil {
		return api.ClusterApplyAccepted{}, err
	}
	request, err := c.newClusterApplyRequest(ctx, http.MethodPost, clusterID, "declarations", token, bytes.NewReader(body))
	if err != nil {
		return api.ClusterApplyAccepted{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	var receipt api.ClusterApplyAccepted
	if err := c.doJSON(request, "cluster apply submission", http.StatusAccepted, &receipt); err != nil {
		return api.ClusterApplyAccepted{}, err
	}
	if !api.ValidOperationID(receipt.OperationID) || !api.ValidAddressName(receipt.RevisionID) ||
		receipt.RevisionVersion <= 0 || receipt.Status != "succeeded" {
		return api.ClusterApplyAccepted{}, errors.New("cluster apply receipt must contain a successful operation and revision")
	}
	return receipt, nil
}

// CheckClusterApplyRequestSize checks the same encoded body limit as submission.
func CheckClusterApplyRequestSize(request api.ClusterApplyRequest) error {
	_, err := encodeClusterApplyRequest(request)
	return err
}

func encodeClusterApplyRequest(request api.ClusterApplyRequest) ([]byte, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encode cluster apply submission: %w", err)
	}
	if len(body) > api.MaxClusterApplyRequestBytes {
		return nil, ErrClusterApplyRequestTooLarge
	}
	return body, nil
}

func (c *Client) newClusterApplyRequest(ctx context.Context, method, clusterID, resource, token string, body io.Reader) (*http.Request, error) {
	if !api.ValidAddressName(clusterID) {
		return nil, errors.New("a valid cluster ID is required")
	}
	return c.newAuthenticatedRequest(ctx, method, token, body, "clusters", clusterID, resource)
}
