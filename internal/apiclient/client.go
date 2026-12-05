// Package apiclient communicates with a Chmura installation over HTTPS.
package apiclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/daropotter/chmura/internal/api"
)

const maxResponseBytes = 1 << 20

// Client is an installation client. The supplied HTTP client may provide
// explicit CA trust; it is copied so redirect policy and timeouts stay local.
type Client struct {
	apiURL               string
	http                 *http.Client
	operationIdleTimeout time.Duration
}

// HTTPStatusError reports an unexpected response status from an API request.
type HTTPStatusError struct {
	StatusCode int
	operation  string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("%s: HTTP %d %s", e.operation, e.StatusCode, http.StatusText(e.StatusCode))
}

// New accepts an HTTPS endpoint, optionally under a reverse-proxy path prefix.
// Credentials, queries and fragments are rejected without echoing their values.
func New(endpoint string, transport *http.Client) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("endpoint must be an HTTPS URL without credentials, query or fragment")
	}
	apiURL, err := url.JoinPath(u.String(), "v1")
	if err != nil {
		return nil, errors.New("invalid HTTPS endpoint path")
	}
	client := &http.Client{Timeout: 10 * time.Second}
	if transport != nil {
		*client = *transport
	}
	if client.Timeout <= 0 {
		client.Timeout = 10 * time.Second
	}
	// Keep each request on the chosen installation and preserve redirect statuses.
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{apiURL: apiURL, http: client, operationIdleTimeout: operationStreamIdleTimeout}, nil
}

// Info discovers the installation and checks compatibility before further use.
func (c *Client) Info(ctx context.Context) (api.Info, error) {
	var info api.Info
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.apiURL+"/info", nil)
	if err != nil {
		return info, err
	}
	request.Header.Set("Accept", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return info, fmt.Errorf("installation handshake: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return info, fmt.Errorf("installation handshake: HTTP %d %s", response.StatusCode, http.StatusText(response.StatusCode))
	}
	if err := readJSONResponse(response, "installation handshake", &info); err != nil {
		return info, err
	}
	if strings.TrimSpace(info.ServerVersion) == "" {
		return info, errors.New("installation handshake is missing its server version")
	}
	if !slices.Contains(info.APIVersions, api.Version) {
		return info, fmt.Errorf("installation does not support API %s", api.Version)
	}
	if info.Profile != "production" && info.Profile != "dev" {
		return info, errors.New("installation handshake has an unknown profile")
	}
	if info.Features == nil {
		return info, errors.New("installation handshake is missing its features list")
	}
	return info, nil
}

func (c *Client) newAuthenticatedRequest(ctx context.Context, method, token string, body io.Reader, path ...string) (*http.Request, error) {
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return nil, errors.New("a bearer token is required")
	}
	segments := make([]string, len(path))
	for i, segment := range path {
		segments[i] = url.PathEscape(segment)
	}
	endpoint, err := url.JoinPath(c.apiURL, segments...)
	if err != nil {
		return nil, errors.New("invalid API endpoint path")
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, errors.New("could not create authenticated request")
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	return request, nil
}

func (c *Client) doJSON(request *http.Request, operation string, expectedStatus int, result any) error {
	response, err := c.http.Do(request)
	if err != nil {
		return requestError(operation, err)
	}
	defer response.Body.Close()
	if response.StatusCode != expectedStatus {
		return &HTTPStatusError{StatusCode: response.StatusCode, operation: operation}
	}
	return readJSONResponse(response, operation, result)
}

func readJSONResponse(response *http.Response, operation string, result any) error {
	contentType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return fmt.Errorf("%s must return JSON", operation)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return requestError("read "+operation, err)
	}
	if len(body) > maxResponseBytes {
		return fmt.Errorf("%s response is too large", operation)
	}
	if err := json.Unmarshal(body, result); err != nil {
		return fmt.Errorf("invalid %s JSON", operation)
	}
	return nil
}

// Some HTTP errors can include URLs or text from a server response. Preserve
// cancellation and timeout without including that text in the error message.
func requestError(operation string, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w", operation, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", operation, context.DeadlineExceeded)
	default:
		return fmt.Errorf("%s: HTTPS request failed", operation)
	}
}
