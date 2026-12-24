package consensus

import (
	"context"
	"testing"
	"time"

	"github.com/cosmos/gogoproto/proto"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/libs/log"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cometbft/cometbft/types"
)

// partsWithUnknownField encodes the block with an extra empty field 99.
func partsWithUnknownField(block *types.Block) (*types.PartSet, error) {
	pb, err := block.ToProto()
	if err != nil {
		return nil, err
	}
	bz, err := proto.Marshal(pb)
	if err != nil {
		return nil, err
	}
	return types.NewPartSetFromData(append(bz, 0x9a, 0x06, 0x00), types.BlockPartSizeBytes), nil
}

// A proposer appends a field that Block does not define to the block it gossips.
// The block hash does not change, but block sync could not rebuild the part set.
func TestReactorRejectsBlockWithUnknownField(t *testing.T) {
	const n, lastHeight = 4, 6
	css, cleanup := randConsensusNet(t, n, "consensus_canonical_block_test", newMockTickerFunc(false), newKVStore)
	defer cleanup()
	for _, cs := range css {
		ticker := NewTimeoutTicker()
		ticker.SetLogger(cs.Logger)
		cs.SetTimeoutTicker(ticker)
	}

	proposed := make(chan int64, 100)
	byz := css[0]
	byz.decideProposal = func(height int64, round int32) {
		block, err := byz.createProposalBlock(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		parts, err := partsWithUnknownField(block)
		if err != nil {
			t.Error(err)
			return
		}

		blockID := types.BlockID{Hash: block.Hash(), PartSetHeader: parts.Header()}
		proposal := types.NewProposal(height, round, byz.ValidRound, blockID)
		p := proposal.ToProto()
		if err := byz.privValidator.SignProposal(byz.state.ChainID, p); err != nil {
			t.Error(err)
			return
		}
		proposal.Signature = p.Signature
		byz.sendInternalMessage(msgInfo{&ProposalMessage{proposal}, ""})
		for i := 0; i < int(parts.Total()); i++ {
			byz.sendInternalMessage(msgInfo{&BlockPartMessage{height, round, parts.GetPart(i)}, ""})
		}
		proposed <- height
	}

	reactors, blocksSubs, eventBuses := startConsensusNet(t, css, n)
	defer stopConsensusNet(log.TestingLogger(), reactors, eventBuses)

	// The event bus blocks on a subscriber that does not read.
	for _, sub := range blocksSubs {
		go func() {
			for {
				select {
				case <-sub.Out():
				case <-sub.Canceled():
					return
				}
			}
		}()
	}
	for _, cs := range css {
		require.Eventually(t, func() bool {
			return cs.blockStore.Height() >= lastHeight
		}, 60*time.Second, 20*time.Millisecond)
	}

	require.NotEmpty(t, proposed)
	for h := int64(1); h <= lastHeight; h++ {
		meta := css[1].blockStore.LoadBlockMeta(h)
		parts, err := css[1].blockStore.LoadBlock(h).MakePartSet(types.BlockPartSizeBytes)
		require.NoError(t, err)
		require.Equal(t, meta.BlockID.PartSetHeader, parts.Header(), "height %d", h)
	}
}

// Validators without the check can lock on such a block. Once it has +2/3 prevotes,
// a validator that prevoted nil for it must prevote it when it is proposed again.
func TestStatePrevoteBlockWithUnknownFieldAfterPOL(t *testing.T) {
	cs1, vss := randState(4)
	vs2, vs3, vs4 := vss[1], vss[2], vss[3]
	height, round := cs1.Height, int32(1)
	incrementRound(vs2, vs3, vs4)

	timeoutWaitCh := subscribe(cs1.eventBus, types.EventQueryTimeoutWait)
	newRoundCh := subscribe(cs1.eventBus, types.EventQueryNewRound)
	pubKey, err := cs1.privValidator.GetPubKey()
	require.NoError(t, err)
	voteCh := subscribeToVoter(cs1, pubKey.Address())

	block, err := cs1.createProposalBlock(t.Context())
	require.NoError(t, err)
	parts, err := partsWithUnknownField(block)
	require.NoError(t, err)
	propose := func(vs *validatorStub, round, polRound int32) {
		prop := types.NewProposal(height, round, polRound, types.BlockID{Hash: block.Hash(), PartSetHeader: parts.Header()})
		p := prop.ToProto()
		require.NoError(t, vs.SignProposal(cs1.state.ChainID, p))
		prop.Signature = p.Signature
		require.NoError(t, cs1.SetProposalAndBlock(prop, block, parts, "some peer"))
	}

	startTestRound(cs1, height, round)
	ensureNewRound(newRoundCh, height, round)
	propose(vs2, round, -1)
	ensurePrevoteMatch(t, voteCh, height, round, nil)

	// The third prevote for the block comes after our precommit, so we don't lock on it.
	signAddVotes(cs1, cmtproto.PrevoteType, block.Hash(), parts.Header(), false, vs2, vs3)
	ensureNewTimeout(timeoutWaitCh, height, round, cs1.config.Prevote(round).Nanoseconds())
	ensurePrecommitMatch(t, voteCh, height, round, nil)
	signAddVotes(cs1, cmtproto.PrevoteType, block.Hash(), parts.Header(), false, vs4)
	signAddVotes(cs1, cmtproto.PrecommitType, nil, types.PartSetHeader{}, true, vs2, vs3, vs4)

	incrementRound(vs2, vs3, vs4)
	round++
	ensureNewRound(newRoundCh, height, round)
	propose(vs3, round, round-1)
	ensurePrevoteMatch(t, voteCh, height, round, block.Hash())
}
