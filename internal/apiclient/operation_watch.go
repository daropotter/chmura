package apiclient

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/daropotter/chmura/internal/api"
)

const operationStreamIdleTimeout = 45 * time.Second

// WatchOperation calls visit for each snapshot and returns the terminal one. It calls
// problem, unless that is nil, when what holds a running deploy changes.
// The caller's context bounds the watch. An early disconnect returns an error.
func (c *Client) WatchOperation(ctx context.Context, id, token string, visit func(api.OperationSnapshot) error, problem func(string) error) (api.OperationSnapshot, error) {
	if !api.ValidOperationID(id) {
		return api.OperationSnapshot{}, errors.New("invalid operation ID")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	request, err := c.newAuthenticatedRequest(ctx, http.MethodGet, token, nil, "operations", id, "events")
	if err != nil {
		return api.OperationSnapshot{}, err
	}
	request.Header.Set("Accept", "text/event-stream")
	// The ordinary client timeout includes reading the entire response body.
	// Bound response setup and idle time independently for a long-lived stream.
	streamClient := *c.http
	streamClient.Timeout = 0
	timer := time.AfterFunc(c.http.Timeout, func() { cancel(context.DeadlineExceeded) })
	defer timer.Stop()
	response, err := streamClient.Do(request)
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		return api.OperationSnapshot{}, requestError("operation watch", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return api.OperationSnapshot{}, &HTTPStatusError{StatusCode: response.StatusCode, operation: "operation watch"}
	}
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != "text/event-stream" {
		return api.OperationSnapshot{}, errors.New("operation watch must return an event stream")
	}
	timer.Reset(c.operationIdleTimeout)
	return readOperationEvents(ctx, response.Body, id, timer, c.operationIdleTimeout, visit, problem)
}

func readOperationEvents(ctx context.Context, body io.Reader, id string, timer *time.Timer, idleTimeout time.Duration, visit func(api.OperationSnapshot) error, problem func(string) error) (api.OperationSnapshot, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(nil, maxResponseBytes+len("data: \r\n"))
	var event string
	var data strings.Builder
	var lastVersion int64
	for scanner.Scan() && ctx.Err() == nil {
		line := scanner.Text()
		if line != "" {
			field, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				event = value
			case "data":
				if data.Len()+len(value)+1 > maxResponseBytes {
					return api.OperationSnapshot{}, errors.New("operation event is too large")
				}
				data.WriteString(value)
				data.WriteByte('\n')
			}
			continue
		}
		timer.Reset(idleTimeout)
		if event == "start-problem" && problem != nil {
			var change api.StartProblemEvent
			if err := json.Unmarshal([]byte(data.String()), &change); err != nil {
				return api.OperationSnapshot{}, errors.New("invalid start problem in event stream")
			}
			if err := problem(change.StartProblem); err != nil {
				return api.OperationSnapshot{}, err
			}
		}
		if event == "operation" {
			var snapshot api.OperationSnapshot
			if err := json.Unmarshal([]byte(data.String()), &snapshot); err != nil || !validOperationSnapshot(snapshot, id) || snapshot.Version <= lastVersion {
				return api.OperationSnapshot{}, errors.New("invalid operation snapshot in event stream")
			}
			if err := visit(snapshot); err != nil {
				return api.OperationSnapshot{}, err
			}
			if snapshot.Terminal() {
				return snapshot, nil
			}
			lastVersion = snapshot.Version
		}
		event = ""
		data.Reset()
	}
	if cause := context.Cause(ctx); cause != nil {
		return api.OperationSnapshot{}, requestError("operation watch", cause)
	}
	if err := scanner.Err(); err != nil {
		return api.OperationSnapshot{}, requestError("read operation stream", err)
	}
	return api.OperationSnapshot{}, errors.New("operation stream ended before a terminal state")
}
