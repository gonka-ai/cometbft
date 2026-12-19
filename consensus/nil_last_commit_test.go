package consensus

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/abci/example/kvstore"
	cstypes "github.com/cometbft/cometbft/consensus/types"
	"github.com/cometbft/cometbft/internal/test"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/p2p"
	p2pmock "github.com/cometbft/cometbft/p2p/mock"
	cmtcons "github.com/cometbft/cometbft/proto/tendermint/consensus"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	sm "github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/types"
)

func TestAddVoteIgnoresPrecommitWhenLastCommitIsNil(t *testing.T) {
	cs := &State{metrics: NopMetrics()}
	cs.BaseService.Logger = log.NewNopLogger()
	cs.Height = 10
	cs.Step = cstypes.RoundStepNewHeight
	cs.LastCommit = nil
	cs.state.InitialHeight = 10

	vote := &types.Vote{Type: cmtproto.PrecommitType, Height: 9, Round: 0}
	require.NotPanics(t, func() {
		added, err := cs.addVote(vote, "")
		require.False(t, added)
		require.NoError(t, err)
	})
}

// A chain that starts above height 1, such as one restarted from an exported
// genesis, has no LastCommit at its first height. A precommit for the height
// before it must be ignored. The vote does not need to come from a validator.
func TestStatePrecommitBeforeInitialHeightIgnored(t *testing.T) {
	genDoc, privVals := randGenesisDoc(1, false, 10, test.ConsensusParams())
	genDoc.InitialHeight = 10
	state, err := sm.MakeGenesisState(genDoc)
	require.NoError(t, err)

	cs := newState(state, privVals[0], kvstore.NewInMemoryApplication())
	require.Equal(t, int64(10), cs.Height)
	require.Equal(t, cstypes.RoundStepNewHeight, cs.Step)
	require.Nil(t, cs.LastCommit)

	vs := newValidatorStub(types.NewMockPV(), 0)
	vs.Height = genDoc.InitialHeight - 1
	vote := signVote(vs, cmtproto.PrecommitType, nil, types.PartSetHeader{}, false)

	require.NotPanics(t, func() {
		added, err := cs.tryAddVote(vote, "peer")
		require.NoError(t, err)
		require.False(t, added)
	})
	require.Nil(t, cs.LastCommit)
}

// The reactor drops a vote for a height below the initial height before it is
// queued, so it never reaches the WAL. A vote for the initial height is queued.
func TestReactorDropsVoteBelowInitialHeight(t *testing.T) {
	genDoc, privVals := randGenesisDoc(1, false, 10, test.ConsensusParams())
	genDoc.InitialHeight = 10
	state, err := sm.MakeGenesisState(genDoc)
	require.NoError(t, err)
	cs := newState(state, privVals[0], kvstore.NewInMemoryApplication())

	// The reactor starts in sync mode, so the consensus state is not started
	// and nothing takes messages off the peer queue.
	conR := NewReactor(cs, true)
	conR.SetLogger(log.TestingLogger())
	require.NoError(t, conR.Start())
	conR.waitSync.Store(false)
	defer func() {
		conR.waitSync.Store(true)
		_ = conR.Stop()
	}()

	peer := p2pmock.NewPeer(nil)
	conR.InitPeer(peer)

	receiveVote := func(height int64) {
		vs := newValidatorStub(types.NewMockPV(), 0)
		vs.Height = height
		vote := signVote(vs, cmtproto.PrecommitType, nil, types.PartSetHeader{}, false)
		conR.Receive(p2p.Envelope{
			ChannelID: VoteChannel,
			Src:       peer,
			Message:   &cmtcons.Vote{Vote: vote.ToProto()},
		})
	}

	receiveVote(genDoc.InitialHeight - 1)
	require.Empty(t, cs.peerMsgQueue)

	receiveVote(genDoc.InitialHeight)
	require.Len(t, cs.peerMsgQueue, 1)
}
