package types

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

type ctxKey struct{}

func TestContextPrefersCallerContext(t *testing.T) {
	caller := context.WithValue(context.Background(), ctxKey{}, "caller")
	req := httptest.NewRequest("GET", "/status", nil)

	require.Equal(t, "caller", (&Context{Ctx: caller, HTTPReq: req}).Context().Value(ctxKey{}))
	require.Equal(t, req.Context(), (&Context{HTTPReq: req}).Context())
	require.Equal(t, context.Background(), (&Context{}).Context())
}
