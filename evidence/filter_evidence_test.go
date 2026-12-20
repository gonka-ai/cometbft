package evidence_test

import (
	"testing"
	"time"

	"github.com/cosmos/gogoproto/proto"
	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/evidence"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/cometbft/cometbft/types"
)

// wireEvidence encodes evidence the way the reactor sends it: one per message.
func wireEvidence(t *testing.T, ev types.Evidence) []byte {
	t.Helper()
	pb, err := types.EvidenceToProto(ev)
	require.NoError(t, err)
	bz, err := proto.Marshal(&cmtproto.EvidenceList{Evidence: []cmtproto.Evidence{*pb}})
	require.NoError(t, err)
	return bz
}

// decodeEvidence is what the switch and the reactor do with a message.
func decodeEvidence(t *testing.T, bz []byte) types.Evidence {
	t.Helper()
	var list cmtproto.EvidenceList
	require.NoError(t, proto.Unmarshal(bz, &list))
	require.Len(t, list.Evidence, 1)
	ev, err := types.EvidenceFromProto(&list.Evidence[0])
	require.NoError(t, err)
	return ev
}

func TestFilterPassesDuplicateVoteEvidence(t *testing.T) {
	ev, err := types.NewMockDuplicateVoteEvidence(1, defaultEvidenceTime, evidenceChainID)
	require.NoError(t, err)
	bz := wireEvidence(t, ev)
	require.NoError(t, (&evidence.Reactor{}).FilterMsgBytes(evidence.EvidenceChannel, nil, bz))
	require.Equal(t, ev.Hash(), decodeEvidence(t, bz).Hash())
}

// Signed light client attack evidence, of the size mainnet would produce and
// of a size above 1,024 validators. An earlier version of the filter capped a
// validator set at twice the current one with a floor of 1,024, which refused
// the larger one although the pool and block validation accept it.
func TestFilterPassesLightClientAttackEvidence(t *testing.T) {
	testcases := map[string]struct {
		total, byzantine, phantom int
	}{
		"18 validators":    {total: 18, byzantine: 7, phantom: 11},
		"1,100 validators": {total: 1100, byzantine: 400, phantom: 700},
	}
	for name, tc := range testcases {
		t.Run(name, func(t *testing.T) {
			ev, _, _ := makeLunaticEvidence(t, 10, 4, tc.total, tc.byzantine, tc.phantom,
				defaultEvidenceTime, defaultEvidenceTime.Add(time.Hour))
			require.Len(t, ev.ConflictingBlock.ValidatorSet.Validators, tc.total)
			require.Len(t, ev.ConflictingBlock.Commit.Signatures, tc.total)
			require.NoError(t, ev.ValidateBasic())

			bz := wireEvidence(t, ev)
			require.Less(t, len(bz), 1048576, "larger than an evidence message may be")
			require.NoError(t, (&evidence.Reactor{}).FilterMsgBytes(evidence.EvidenceChannel, nil, bz))
			require.Equal(t, ev.Hash(), decodeEvidence(t, bz).Hash())

			// The same evidence when a third of the validators did not sign. An
			// absent signature is the smallest entry an honest commit holds.
			for i := range ev.ConflictingBlock.Commit.Signatures {
				if i%3 == 0 {
					ev.ConflictingBlock.Commit.Signatures[i] = types.NewCommitSigAbsent()
				}
			}
			require.NoError(t, ev.ValidateBasic())
			bz = wireEvidence(t, ev)
			require.NoError(t, (&evidence.Reactor{}).FilterMsgBytes(evidence.EvidenceChannel, nil, bz))
			require.Equal(t, ev.Hash(), decodeEvidence(t, bz).Hash())
		})
	}
}
