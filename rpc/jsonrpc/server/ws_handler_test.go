package server

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/libs/log"
	types "github.com/cometbft/cometbft/rpc/jsonrpc/types"
)

func TestWebsocketManagerHandler(t *testing.T) {
	s := newWSServer()
	defer s.Close()

	// check upgrader works
	d := websocket.Dialer{}
	c, dialResp, err := d.Dial("ws://"+s.Listener.Addr().String()+"/websocket", nil)
	require.NoError(t, err)

	if got, want := dialResp.StatusCode, http.StatusSwitchingProtocols; got != want {
		t.Errorf("dialResp.StatusCode = %q, want %q", got, want)
	}

	// check basic functionality works
	req, err := types.MapToRequest(
		types.JSONRPCStringID("TestWebsocketManager"),
		"c",
		map[string]interface{}{"s": "a", "i": 10},
	)
	require.NoError(t, err)
	err = c.WriteJSON(req)
	require.NoError(t, err)

	var resp types.RPCResponse
	err = c.ReadJSON(&resp)
	require.NoError(t, err)
	require.Nil(t, resp.Error)
	dialResp.Body.Close()
}

func newWSServer() *httptest.Server {
	funcMap := map[string]*RPCFunc{
		"c": NewWSRPCFunc(func(ctx *types.Context, s string, i int) (string, error) { return "foo", nil }, "s,i"),
	}
	wm := NewWebsocketManager(funcMap)
	wm.SetLogger(log.TestingLogger())

	mux := http.NewServeMux()
	mux.HandleFunc("/websocket", wm.WebsocketHandler)

	return httptest.NewServer(mux)
}

// Review finding: the connection context was created lazily by the first
// handler that asked for it, unsynchronised with OnStop. A handler that first
// asked after the client had gone got a context that was never cancelled.
func TestWebsocketContextCancelledWhenClientLeavesMidCall(t *testing.T) {
	disconnected := make(chan struct{})
	result := make(chan error, 1)
	funcMap := map[string]*RPCFunc{
		"slow": NewWSRPCFunc(func(ctx *types.Context) (string, error) {
			<-disconnected
			select {
			case <-ctx.Context().Done():
				result <- nil
			case <-time.After(5 * time.Second):
				result <- errors.New("connection context not cancelled after the client left")
			}
			return "", nil
		}, ""),
	}
	wm := NewWebsocketManager(funcMap,
		OnDisconnect(func(string) { close(disconnected) }),
		PingPeriod(20*time.Millisecond))
	wm.SetLogger(log.TestingLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("/websocket", wm.WebsocketHandler)
	s := httptest.NewServer(mux)
	defer s.Close()

	c, dialResp, err := (&websocket.Dialer{}).Dial("ws://"+s.Listener.Addr().String()+"/websocket", nil)
	require.NoError(t, err)
	dialResp.Body.Close()
	req, err := types.MapToRequest(types.JSONRPCStringID("slow"), "slow", map[string]interface{}{})
	require.NoError(t, err)
	require.NoError(t, c.WriteJSON(req))
	require.NoError(t, c.UnderlyingConn().Close())

	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("handler did not finish")
	}
}
