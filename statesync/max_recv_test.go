package statesync

import (
	"bytes"
	"net"
	"testing"
	"time"

	"github.com/cosmos/gogoproto/proto"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/libs/protoio"
	cmtconn "github.com/cometbft/cometbft/p2p/conn"
	tmp2p "github.com/cometbft/cometbft/proto/tendermint/p2p"
	ssproto "github.com/cometbft/cometbft/proto/tendermint/statesync"
)

func TestMaxRecvMsgBytesIdleAndSyncing(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	r := NewReactor(*cfg, nil, nil, NopMetrics())

	require.Equal(t, idleRecvMax, r.MaxRecvMsgBytes(ChunkChannel, nil))
	require.Equal(t, idleRecvMax, r.MaxRecvMsgBytes(SnapshotChannel, nil))
	require.Equal(t, 0, r.MaxRecvMsgBytes(0x40, nil))

	r.syncer = &syncer{}
	require.Equal(t, 0, r.MaxRecvMsgBytes(ChunkChannel, nil))
	require.Equal(t, 0, r.MaxRecvMsgBytes(SnapshotChannel, nil))
}

// endSync leaves the reactor as Sync leaves it when it returns.
func endSync(r *Reactor, endedAt time.Time) {
	r.mtx.Lock()
	r.syncer = nil
	r.syncEndedAt.Store(endedAt.UnixNano())
	r.mtx.Unlock()
}

func TestMaxRecvMsgBytesGraceAfterSync(t *testing.T) {
	r := NewReactor(*config.DefaultStateSyncConfig(), nil, nil, NopMetrics())
	r.syncer = &syncer{}

	endSync(r, time.Now())
	require.Equal(t, 0, r.MaxRecvMsgBytes(ChunkChannel, nil))
	require.Equal(t, 0, r.MaxRecvMsgBytes(SnapshotChannel, nil))

	endSync(r, time.Now().Add(-lateResponseGrace-time.Second))
	require.Equal(t, idleRecvMax, r.MaxRecvMsgBytes(ChunkChannel, nil))
	require.Equal(t, idleRecvMax, r.MaxRecvMsgBytes(SnapshotChannel, nil))
}

// A chunk we asked for can be in flight when the sync ends. The connection asks
// for the limit at the second packet, by which time the syncer is gone. Inside
// the grace the message must still complete and its sender stay connected.
func TestLateChunkResponseAfterSyncEnds(t *testing.T) {
	testCases := []struct {
		name      string
		ended     bool
		endedAgo  time.Duration
		delivered bool
	}{
		{name: "sync running", delivered: true},
		{name: "sync ended, inside the grace", ended: true, delivered: true},
		{name: "sync ended, grace over", ended: true, endedAgo: lateResponseGrace + time.Second},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReactor(*config.DefaultStateSyncConfig(), nil, nil, NopMetrics())
			r.syncer = &syncer{}

			local, remote := net.Pipe()
			t.Cleanup(func() {
				_ = local.Close()
				_ = remote.Close()
			})

			budget := cmtconn.NewRecvBudget(1 << 20)
			cfg := cmtconn.DefaultMConnConfig()
			cfg.PingInterval = time.Hour
			cfg.PongTimeout = time.Minute
			cfg.RecvBudget = budget
			cfg.RecvMsgLimit = func(chID byte) int { return r.MaxRecvMsgBytes(chID, nil) }

			received := make(chan []byte, 1)
			errs := make(chan any, 1)
			mc := cmtconn.NewMConnectionWithConfig(
				local,
				r.GetChannels(),
				func(_ byte, b []byte) { received <- append([]byte(nil), b...) },
				func(e any) { errs <- e },
				cfg,
			)
			mc.SetLogger(log.TestingLogger())
			require.NoError(t, mc.Start())
			t.Cleanup(func() { _ = mc.Stop() })

			msg := &ssproto.Message{Sum: &ssproto.Message_ChunkResponse{
				ChunkResponse: &ssproto.ChunkResponse{Height: 1, Chunk: bytes.Repeat([]byte("x"), 2048)},
			}}
			payload, err := proto.Marshal(msg)
			require.NoError(t, err)
			require.Greater(t, len(payload), 2048)

			writer := protoio.NewDelimitedWriter(remote)
			send := func(data []byte, eof bool) {
				t.Helper()
				packet := &tmp2p.Packet{Sum: &tmp2p.Packet_PacketMsg{PacketMsg: &tmp2p.PacketMsg{
					ChannelID: int32(ChunkChannel),
					EOF:       eof,
					Data:      data,
				}}}
				_, err := writer.WriteMsg(packet)
				require.NoError(t, err)
			}

			// The first packet arrives while the sync is running.
			send(payload[:1024], false)
			require.Eventually(t, func() bool { return budget.Used() > 0 }, time.Second, time.Millisecond)

			if tc.ended {
				endSync(r, time.Now().Add(-tc.endedAgo))
			}
			send(payload[1024:2048], false)

			if !tc.delivered {
				select {
				case <-errs:
				case got := <-received:
					t.Fatalf("message of %d bytes delivered after the grace", len(got))
				case <-time.After(time.Second):
					t.Fatal("sender was not disconnected after the grace")
				}
				return
			}

			send(payload[2048:], true)
			select {
			case got := <-received:
				require.Equal(t, payload, got)
			case e := <-errs:
				t.Fatalf("sender disconnected: %v", e)
			case <-time.After(time.Second):
				t.Fatal("message was not delivered")
			}
		})
	}
}
