package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/config"
)

// readConfigToml loads config.toml the way the node does: defaults first,
// then the file on top.
func readConfigToml(t *testing.T, toml string) *config.Config {
	t.Helper()
	file := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(file, []byte(toml), 0o600))
	v := viper.New()
	v.SetConfigFile(file)
	require.NoError(t, v.ReadInConfig())
	conf := config.DefaultConfig()
	require.NoError(t, v.Unmarshal(conf))
	return conf
}

func defaultConfigToml(t *testing.T, edit func(*config.Config)) string {
	t.Helper()
	conf := config.DefaultConfig()
	if edit != nil {
		edit(conf)
	}
	file := filepath.Join(t.TempDir(), "config.toml")
	config.WriteConfigFile(file, conf)
	bz, err := os.ReadFile(file)
	require.NoError(t, err)
	return string(bz)
}

func withoutKeys(toml string, keys ...string) string {
	var kept []string
	for _, line := range strings.Split(toml, "\n") {
		drop := false
		for _, k := range keys {
			if strings.HasPrefix(line, k+" =") {
				drop = true
			}
		}
		if !drop {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "\n")
}

func TestRPCMaxSearchPageBytes(t *testing.T) {
	require.Equal(t, int64(32<<20), config.DefaultRPCConfig().MaxSearchPageBytes)

	toml := defaultConfigToml(t, nil)
	require.Contains(t, toml, "max_search_page_bytes = 33554432")
	require.Equal(t, int64(32<<20), readConfigToml(t, toml).RPC.MaxSearchPageBytes)

	// A config.toml written by an older binary keeps the default.
	old := withoutKeys(toml, "max_search_page_bytes")
	require.NotContains(t, old, "max_search_page_bytes")
	require.Equal(t, int64(32<<20), readConfigToml(t, old).RPC.MaxSearchPageBytes)

	custom := defaultConfigToml(t, func(c *config.Config) { c.RPC.MaxSearchPageBytes = 0 })
	require.Equal(t, int64(0), readConfigToml(t, custom).RPC.MaxSearchPageBytes)

	cfg := config.DefaultRPCConfig()
	cfg.MaxSearchPageBytes = -1
	require.ErrorContains(t, cfg.ValidateBasic(), "max_search_page_bytes")
}

func TestRPCMaxConcurrentHeavyRequests(t *testing.T) {
	require.Equal(t, 8, config.DefaultRPCConfig().MaxConcurrentHeavyRequests)

	toml := defaultConfigToml(t, nil)
	require.Contains(t, toml, "max_concurrent_heavy_requests = 8")
	require.Equal(t, 8, readConfigToml(t, toml).RPC.MaxConcurrentHeavyRequests)

	old := withoutKeys(toml, "max_concurrent_heavy_requests", "max_search_page_bytes")
	require.Equal(t, 8, readConfigToml(t, old).RPC.MaxConcurrentHeavyRequests)

	custom := defaultConfigToml(t, func(c *config.Config) { c.RPC.MaxConcurrentHeavyRequests = 0 })
	require.Equal(t, 0, readConfigToml(t, custom).RPC.MaxConcurrentHeavyRequests)

	cfg := config.DefaultRPCConfig()
	cfg.MaxConcurrentHeavyRequests = -1
	require.ErrorContains(t, cfg.ValidateBasic(), "max_concurrent_heavy_requests")
}

func TestRPCMaxTxSearchMatches(t *testing.T) {
	require.Equal(t, 100000, config.DefaultRPCConfig().MaxTxSearchMatches)

	toml := defaultConfigToml(t, nil)
	require.Contains(t, toml, "max_tx_search_matches = 100000")
	require.Equal(t, 100000, readConfigToml(t, withoutKeys(toml, "max_tx_search_matches")).RPC.MaxTxSearchMatches)
	require.Equal(t, 0, readConfigToml(t, defaultConfigToml(t, func(c *config.Config) { c.RPC.MaxTxSearchMatches = 0 })).RPC.MaxTxSearchMatches)

	cfg := config.DefaultRPCConfig()
	cfg.MaxTxSearchMatches = -1
	require.ErrorContains(t, cfg.ValidateBasic(), "max_tx_search_matches")
}

func TestRPCHeavyRequestTimeout(t *testing.T) {
	require.Equal(t, 10*time.Second, config.DefaultRPCConfig().HeavyRequestTimeout)

	toml := defaultConfigToml(t, nil)
	require.Contains(t, toml, `heavy_request_timeout = "10s"`)
	require.Equal(t, 10*time.Second, readConfigToml(t, toml).RPC.HeavyRequestTimeout)
	require.Equal(t, 10*time.Second, readConfigToml(t, withoutKeys(toml, "heavy_request_timeout")).RPC.HeavyRequestTimeout)
	require.Equal(t, time.Duration(0), readConfigToml(t, defaultConfigToml(t, func(c *config.Config) { c.RPC.HeavyRequestTimeout = 0 })).RPC.HeavyRequestTimeout)

	cfg := config.DefaultRPCConfig()
	cfg.HeavyRequestTimeout = -time.Second
	require.ErrorContains(t, cfg.ValidateBasic(), "heavy_request_timeout")
}
