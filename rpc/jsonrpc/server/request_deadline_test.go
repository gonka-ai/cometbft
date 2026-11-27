package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/libs/log"
	types "github.com/cometbft/cometbft/rpc/jsonrpc/types"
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

// Review finding: requests with "Upgrade: websocket" skipped the deadline, so
// any plain call could opt out of it with a header.
func TestPreChecksHandlerDeadlineIgnoresUpgradeHeader(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WriteTimeout = 100 * time.Millisecond

	var hasDeadline bool
	h := PreChecksHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hasDeadline = r.Context().Deadline()
	}), cfg)

	for _, method := range []string{"POST", "GET"} {
		hasDeadline = false
		req := httptest.NewRequest(method, "/", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"status"}`))
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		h.ServeHTTP(httptest.NewRecorder(), req)
		require.True(t, hasDeadline, method)
	}
}

// A websocket connection behind PreChecksHandler outlives WriteTimeout, and a
// call on it that runs longer than WriteTimeout is not cancelled: the
// connection's context does not derive from the request's.
func TestWebsocketOutlivesWriteTimeout(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WriteTimeout = 100 * time.Millisecond

	funcMap := map[string]*RPCFunc{
		"slow": NewWSRPCFunc(func(ctx *types.Context) (string, error) {
			select {
			case <-ctx.Context().Done():
				return "", ctx.Context().Err()
			case <-time.After(3 * cfg.WriteTimeout):
				return "done", nil
			}
		}, ""),
	}
	wm := NewWebsocketManager(funcMap)
	wm.SetLogger(log.TestingLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("/websocket", wm.WebsocketHandler)
	s := httptest.NewServer(PreChecksHandler(mux, cfg))
	defer s.Close()

	c, dialResp, err := (&websocket.Dialer{}).Dial("ws://"+s.Listener.Addr().String()+"/websocket", nil)
	require.NoError(t, err)
	dialResp.Body.Close()
	defer c.Close()

	time.Sleep(2 * cfg.WriteTimeout) // past the request deadline
	for i := 0; i < 2; i++ {
		req, err := types.MapToRequest(types.JSONRPCIntID(i), "slow", map[string]interface{}{})
		require.NoError(t, err)
		require.NoError(t, c.WriteJSON(req))
		var resp types.RPCResponse
		require.NoError(t, c.ReadJSON(&resp))
		require.Nil(t, resp.Error)
		require.JSONEq(t, `"done"`, string(resp.Result))
	}
}
