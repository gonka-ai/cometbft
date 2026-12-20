package statesync

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/p2p"
	cmtstate "github.com/cometbft/cometbft/proto/tendermint/state"
	ssproto "github.com/cometbft/cometbft/proto/tendermint/statesync"
	cmtversion "github.com/cometbft/cometbft/proto/tendermint/version"
	"github.com/cometbft/cometbft/proxy"
	proxymocks "github.com/cometbft/cometbft/proxy/mocks"
	sm "github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/statesync/mocks"
	"github.com/cometbft/cometbft/types"
	"github.com/cometbft/cometbft/version"
)

// The tests in this file run reactors on real switches and connections, so a
// message goes through the byte filter, the decoder and Receive as on a node.

type appliedChunk struct {
	index  uint32
	chunk  []byte
	sender string
}

// fakeSnapshotApp is the snapshot connection of an app. It serves one snapshot
// if it has one, and accepts whatever it is offered.
type fakeSnapshotApp struct {
	snapshot *abci.Snapshot
	chunk    func(index uint32) []byte

	mtx     sync.Mutex
	loads   []uint32
	applied []appliedChunk
}

var _ proxy.AppConnSnapshot = (*fakeSnapshotApp)(nil)

func (*fakeSnapshotApp) Error() error { return nil }

func (a *fakeSnapshotApp) ListSnapshots(context.Context, *abci.RequestListSnapshots) (*abci.ResponseListSnapshots, error) {
	if a.snapshot == nil {
		return &abci.ResponseListSnapshots{}, nil
	}
	return &abci.ResponseListSnapshots{Snapshots: []*abci.Snapshot{a.snapshot}}, nil
}

func (*fakeSnapshotApp) OfferSnapshot(context.Context, *abci.RequestOfferSnapshot) (*abci.ResponseOfferSnapshot, error) {
	return &abci.ResponseOfferSnapshot{Result: abci.ResponseOfferSnapshot_ACCEPT}, nil
}

func (a *fakeSnapshotApp) LoadSnapshotChunk(_ context.Context, req *abci.RequestLoadSnapshotChunk) (*abci.ResponseLoadSnapshotChunk, error) {
	a.mtx.Lock()
	a.loads = append(a.loads, req.Chunk)
	a.mtx.Unlock()
	if a.chunk == nil {
		return &abci.ResponseLoadSnapshotChunk{}, nil
	}
	return &abci.ResponseLoadSnapshotChunk{Chunk: a.chunk(req.Chunk)}, nil
}

func (a *fakeSnapshotApp) ApplySnapshotChunk(_ context.Context, req *abci.RequestApplySnapshotChunk) (*abci.ResponseApplySnapshotChunk, error) {
	a.mtx.Lock()
	a.applied = append(a.applied, appliedChunk{index: req.Index, chunk: req.Chunk, sender: req.Sender})
	a.mtx.Unlock()
	return &abci.ResponseApplySnapshotChunk{Result: abci.ResponseApplySnapshotChunk_ACCEPT}, nil
}

func (a *fakeSnapshotApp) numLoads() int {
	a.mtx.Lock()
	defer a.mtx.Unlock()
	return len(a.loads)
}

// connectedReactors starts one switch per reactor and connects node 0 to every
// other node. The other nodes are not connected to each other.
func connectedReactors(t *testing.T, reactors []*Reactor) []*p2p.Switch {
	t.Helper()
	switches := p2p.MakeConnectedSwitches(config.TestP2PConfig(), len(reactors),
		func(i int, sw *p2p.Switch) *p2p.Switch {
			sw.AddReactor("STATESYNC", reactors[i])
			return sw
		},
		func(switches []*p2p.Switch, i, j int) {
			if i == 0 {
				p2p.Connect2Switches(switches, i, j)
			}
		})
	t.Cleanup(func() {
		for _, sw := range switches {
			_ = sw.Stop()
		}
	})
	return switches
}

// heightOneSync returns what a sync of a snapshot at height 1 needs besides the
// snapshot connection: the state and commit it ends with, a state provider that
// serves them, and a query connection whose Info agrees.
func heightOneSync() (sm.State, *types.Commit, *mocks.StateProvider, *proxymocks.AppConnQuery) {
	state := sm.State{
		ChainID: "chain",
		Version: cmtstate.Version{
			Consensus: cmtversion.Consensus{Block: version.BlockProtocol, App: testAppVersion},
			Software:  version.TMCoreSemVer,
		},
		LastBlockHeight:                  1,
		LastBlockID:                      types.BlockID{Hash: []byte("blockhash")},
		LastBlockTime:                    time.Now(),
		LastResultsHash:                  []byte("last_results_hash"),
		AppHash:                          []byte("app_hash"),
		LastValidators:                   &types.ValidatorSet{Proposer: &types.Validator{Address: []byte("val1")}},
		Validators:                       &types.ValidatorSet{Proposer: &types.Validator{Address: []byte("val2")}},
		NextValidators:                   &types.ValidatorSet{Proposer: &types.Validator{Address: []byte("val3")}},
		ConsensusParams:                  *types.DefaultConsensusParams(),
		LastHeightConsensusParamsChanged: 1,
	}
	commit := &types.Commit{BlockID: types.BlockID{Hash: []byte("blockhash")}}
	stateProvider := &mocks.StateProvider{}
	stateProvider.On("AppHash", mock.Anything, uint64(1)).Return(state.AppHash, nil)
	stateProvider.On("Commit", mock.Anything, uint64(1)).Return(commit, nil)
	stateProvider.On("State", mock.Anything, uint64(1)).Return(state, nil)
	connQuery := &proxymocks.AppConnQuery{}
	connQuery.On("Info", mock.Anything, proxy.RequestInfo).Return(&abci.ResponseInfo{
		AppVersion:       testAppVersion,
		LastBlockHeight:  1,
		LastBlockAppHash: []byte("app_hash"),
	}, nil)
	return state, commit, stateProvider, connQuery
}

func markSynced(r *Reactor) {
	r.mtx.Lock()
	r.synced = true
	r.mtx.Unlock()
}

// A node that has not synced in this process has asked for nothing, so a chunk
// sent to it is not an answer. Its sender is disconnected before the 1 MB is
// decoded.
func TestSwitchDisconnectsTheSenderOfAResponseToANodeThatNeverSynced(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	idle := NewReactor(*cfg, &fakeSnapshotApp{}, nil, NopMetrics())
	sender := NewReactor(*cfg, &fakeSnapshotApp{}, nil, NopMetrics())
	switches := connectedReactors(t, []*Reactor{idle, sender})

	peers := switches[1].Peers().Copy()
	require.Len(t, peers, 1)
	require.True(t, peers[0].Send(p2p.Envelope{
		ChannelID: ChunkChannel,
		Message:   &ssproto.ChunkResponse{Height: 1, Format: 1, Index: 0, Chunk: make([]byte, 1<<20)},
	}))

	require.Eventually(t, func() bool { return switches[0].Peers().Size() == 0 },
		5*time.Second, 10*time.Millisecond, "the sender is still connected")
}

// After a sync has ended, an answer to one of its requests may still be on its
// way. It is dropped and the peer that sent it stays connected.
func TestSwitchKeepsThePeerThatSendsALateResponse(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	app := &fakeSnapshotApp{chunk: func(uint32) []byte { return []byte{1} }}
	synced := NewReactor(*cfg, app, nil, NopMetrics())
	server := NewReactor(*cfg, &fakeSnapshotApp{}, nil, NopMetrics())
	switches := connectedReactors(t, []*Reactor{synced, server})
	markSynced(synced)
	// The request below is answered; the other node drops that answer the same way.
	markSynced(server)

	// The chunk fits one packet. The filter does not look at the size, and a
	// limit on larger messages in the connection would not come before it.
	peers := switches[1].Peers().Copy()
	require.Len(t, peers, 1)
	require.True(t, peers[0].Send(p2p.Envelope{
		ChannelID: ChunkChannel,
		Message:   &ssproto.ChunkResponse{Height: 1, Format: 1, Index: 0, Chunk: make([]byte, 512)},
	}))
	// A request on the same channel is handled after the response. Once it has
	// reached the app, the late response has been dealt with.
	require.True(t, peers[0].Send(p2p.Envelope{
		ChannelID: ChunkChannel,
		Message:   &ssproto.ChunkRequest{Height: 1, Format: 1, Index: 0},
	}))
	require.Eventually(t, func() bool { return app.numLoads() == 1 },
		5*time.Second, 10*time.Millisecond, "the request after the late response was not served")

	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, switches[0].Peers().Size(), "the peer was disconnected for a late response")
	require.Equal(t, 1, switches[1].Peers().Size())
}

// A whole state sync with the default four fetchers and the default send and
// receive rates. With one serving peer all four requests go to the same send
// queue. Each case takes the five seconds of the shortest discovery time.
func TestSwitchStateSync(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping a state sync over real connections in short mode")
	}
	for name, numServers := range map[string]int{"one serving peer": 1, "two serving peers": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testSwitchStateSync(t, numServers)
		})
	}
}

func testSwitchStateSync(t *testing.T, numServers int) {
	const numChunks = 40
	chunkAt := func(index uint32) []byte { return bytes.Repeat([]byte{byte(index + 1)}, 256<<10) }
	snapshot := &abci.Snapshot{Height: 1, Format: 1, Chunks: numChunks, Hash: []byte{1, 2, 3}}

	state, commit, stateProvider, connQuery := heightOneSync()

	cfg := config.DefaultStateSyncConfig()
	require.EqualValues(t, 4, cfg.ChunkFetchers)
	clientApp := &fakeSnapshotApp{}
	client := NewReactor(*cfg, clientApp, connQuery, NopMetrics())
	client.tempDir = t.TempDir()
	reactors := []*Reactor{client}
	serverApps := make([]*fakeSnapshotApp, numServers)
	for i := range serverApps {
		serverApps[i] = &fakeSnapshotApp{snapshot: snapshot, chunk: chunkAt}
		reactors = append(reactors, NewReactor(*cfg, serverApps[i], nil, NopMetrics()))
	}
	switches := connectedReactors(t, reactors)
	servers := make(map[string]bool)
	for _, sw := range switches[1:] {
		servers[string(sw.NodeInfo().ID())] = true
	}

	newState, lastCommit, err := client.Sync(stateProvider, minimumDiscoveryTime)
	require.NoError(t, err)
	require.Equal(t, state, newState)
	require.Equal(t, commit, lastCommit)

	// Every chunk was applied once, in order, with the bytes of the server and
	// under the ID of a peer that was asked for it.
	require.Len(t, clientApp.applied, numChunks)
	for i, applied := range clientApp.applied {
		require.EqualValues(t, i, applied.index)
		require.True(t, bytes.Equal(chunkAt(uint32(i)), applied.chunk), "chunk %d", i)
		require.True(t, servers[applied.sender], "chunk %d came from %q", i, applied.sender)
	}
	// No request was lost to a full queue or a pause: one read per chunk.
	loads := 0
	for _, app := range serverApps {
		loads += app.numLoads()
	}
	require.Equal(t, numChunks, loads)

	// Nobody was disconnected, during the sync or by what arrived after it.
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, numServers, switches[0].Peers().Size())
	for _, sw := range switches[1:] {
		require.Equal(t, 1, sw.Peers().Size())
	}
}
