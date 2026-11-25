package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPreChecksHandlerStopsWorkAtWriteTimeout(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WriteTimeout = 100 * time.Millisecond

	var ctxErr error
	h := PreChecksHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			ctxErr = r.Context().Err()
		case <-time.After(5 * time.Second):
		}
	}), cfg)

	start := time.Now()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/tx_search?query=%22tx.height%3E0%22", nil))
	require.ErrorIs(t, ctxErr, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 2*time.Second)
}

func TestPreChecksHandlerLeavesWebsocketWithoutDeadline(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WriteTimeout = 100 * time.Millisecond

	var hasDeadline bool
	h := PreChecksHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hasDeadline = r.Context().Deadline()
	}), cfg)

	req := httptest.NewRequest("GET", "/websocket", nil)
	req.Header.Set("Upgrade", "websocket")
	h.ServeHTTP(httptest.NewRecorder(), req)
	require.False(t, hasDeadline, "websocket connection would be cut at WriteTimeout")

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/status", nil))
	require.True(t, hasDeadline)
}
