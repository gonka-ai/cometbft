package evidence

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cometbft/cometbft/types"
)

// The tests here build messages byte by byte: the shapes they need cannot be
// made with the encoder. Real evidence is run through the filter in
// filter_evidence_test.go.

func TestFilterEvidenceCapsItemsPerMessage(t *testing.T) {
	item := ld(fieldEvidenceListItem, ld(fieldEvidenceDup, []byte{0x18, 0x01}))
	require.NoError(t, filterEvidenceList(repeat(item, maxEvidencePerMsg), maxEvidenceEntries))
	require.ErrorIs(t, filterEvidenceList(repeat(item, maxEvidencePerMsg+1), maxEvidenceEntries), errEvidenceTooLarge)

	// An empty item is two bytes on the wire.
	require.ErrorIs(t, filterEvidenceList(ld(fieldEvidenceListItem, nil), maxEvidenceEntries), errEmptyEvidence)
}

func TestFilterEvidenceCapsCommitSignatures(t *testing.T) {
	sig := ld(fieldCommitSigs, []byte{0x08, 0x01}) // an absent signature without its timestamp

	require.NoError(t, filterEvidenceList(lightCommit(repeat(sig, 100)), 100))
	require.ErrorIs(t, filterEvidenceList(lightCommit(repeat(sig, 101)), 100), errEvidenceTooLarge)
	require.ErrorIs(t, filterEvidenceList(lightCommit(ld(fieldCommitSigs, nil)), 100), errEmptyEvidence)

	// The decoder merges a commit sent in two pieces, so the pieces add up.
	twoCommits := ld(fieldEvidenceListItem, ld(fieldEvidenceLight, ld(fieldLightBlock, ld(fieldSignedHeader,
		append(ld(fieldCommit, repeat(sig, 60)), ld(fieldCommit, repeat(sig, 60))...)))))
	require.ErrorIs(t, filterEvidenceList(twoCommits, 100), errEvidenceTooLarge)

	// So do two evidence items in one message.
	half := lightCommit(repeat(sig, 60))
	require.NoError(t, filterEvidenceList(half, 100))
	require.ErrorIs(t, filterEvidenceList(append(append([]byte{}, half...), half...), 100), errEvidenceTooLarge)
}

func TestFilterEvidenceCapsValidators(t *testing.T) {
	val := ld(fieldValidators, []byte{0x18, 0x01}) // voting power 1
	valSet := func(body []byte) []byte {
		return ld(fieldEvidenceListItem, ld(fieldEvidenceLight, ld(fieldLightBlock, ld(fieldValidatorSet, body))))
	}
	require.NoError(t, filterEvidenceList(valSet(repeat(val, 100)), 100))
	require.ErrorIs(t, filterEvidenceList(valSet(repeat(val, 101)), 100), errEvidenceTooLarge)
	require.ErrorIs(t, filterEvidenceList(valSet(ld(fieldValidators, nil)), 100), errEmptyEvidence)

	byz := ld(fieldByzantineVals, []byte{0x18, 0x01})
	byzList := func(body []byte) []byte {
		return ld(fieldEvidenceListItem, ld(fieldEvidenceLight, body))
	}
	require.NoError(t, filterEvidenceList(byzList(repeat(byz, 100)), 100))
	require.ErrorIs(t, filterEvidenceList(byzList(repeat(byz, 101)), 100), errEvidenceTooLarge)
	require.ErrorIs(t, filterEvidenceList(byzList(ld(fieldByzantineVals, nil)), 100), errEmptyEvidence)
}

// Both fields of an Evidence are members of one oneof. The decoder allocates
// an evidence for each occurrence and keeps the last.
func TestFilterEvidenceRefusesARepeatedMember(t *testing.T) {
	light := ld(fieldEvidenceLight, nil)
	dup := ld(fieldEvidenceDup, nil)

	require.NoError(t, filterEvidenceList(ld(fieldEvidenceListItem, light), maxEvidenceEntries))
	require.NoError(t, filterEvidenceList(ld(fieldEvidenceListItem, dup), maxEvidenceEntries))
	require.ErrorIs(t, filterEvidenceList(ld(fieldEvidenceListItem, repeat(light, 2)), maxEvidenceEntries), errRepeatedEvidence)
	require.ErrorIs(t, filterEvidenceList(ld(fieldEvidenceListItem, repeat(dup, 2)), maxEvidenceEntries), errRepeatedEvidence)
	require.ErrorIs(t, filterEvidenceList(ld(fieldEvidenceListItem, append(dup, light...)), maxEvidenceEntries), errRepeatedEvidence)
}

func TestFilterEvidenceRefusesMalformedBytes(t *testing.T) {
	require.ErrorIs(t, filterEvidenceList([]byte{0x0a, 0x05, 0x01}, maxEvidenceEntries), errBadEvidenceMsg) // length past the end
	require.ErrorIs(t, filterEvidenceList([]byte{0x0a}, maxEvidenceEntries), errBadEvidenceMsg)             // tag without a length
	inner := ld(fieldEvidenceListItem, ld(fieldEvidenceLight, []byte{0x0a, 0x7f}))
	require.ErrorIs(t, filterEvidenceList(inner, maxEvidenceEntries), errBadEvidenceMsg)
}

// One message for each limit, each filling the 1 MB a message may have. All
// are refused by the reactor before the message is decoded.
func TestReactorFilterRefusesTheAmplifyingShapes(t *testing.T) {
	evR := &Reactor{}
	const size = maxMsgSize - 64 // room for the enclosing length prefixes

	fill := func(entry []byte) []byte { return repeat(entry, size/len(entry)) }
	valSet := func(body []byte) []byte {
		return ld(fieldEvidenceListItem, ld(fieldEvidenceLight, ld(fieldLightBlock, ld(fieldValidatorSet, body))))
	}
	shapes := map[string][]byte{
		"empty commit signatures":      lightCommit(fill(ld(fieldCommitSigs, nil))),
		"absent commit signatures":     lightCommit(fill(ld(fieldCommitSigs, []byte{0x08, 0x01}))),
		"empty validators":             valSet(fill(ld(fieldValidators, nil))),
		"empty byzantine validators":   ld(fieldEvidenceListItem, ld(fieldEvidenceLight, fill(ld(fieldByzantineVals, nil)))),
		"empty evidence items":         fill(ld(fieldEvidenceListItem, nil)),
		"light member repeated":        ld(fieldEvidenceListItem, fill(ld(fieldEvidenceLight, nil))),
		"duplicate vote member repeat": ld(fieldEvidenceListItem, fill(ld(fieldEvidenceDup, nil))),
	}
	for name, msg := range shapes {
		require.LessOrEqual(t, len(msg), maxMsgSize, name)
		require.Greater(t, len(msg), maxMsgSize-128, name)
		require.Error(t, evR.FilterMsgBytes(EvidenceChannel, nil, msg), name)
	}

	// Exactly as many signatures as a validator set may have are let through.
	sig := ld(fieldCommitSigs, []byte{0x08, 0x01})
	require.NoError(t, evR.FilterMsgBytes(EvidenceChannel, nil, lightCommit(repeat(sig, types.MaxVotesCount))))
	require.ErrorIs(t, evR.FilterMsgBytes(EvidenceChannel, nil, lightCommit(repeat(sig, types.MaxVotesCount+1))), errEvidenceTooLarge)

	// Nothing to bound in an empty message, and other channels are not ours.
	require.NoError(t, evR.FilterMsgBytes(EvidenceChannel, nil, nil))
	require.NoError(t, evR.FilterMsgBytes(0x01, nil, []byte{0x0a}))
}

// lightCommit nests a Commit body in
// EvidenceList.evidence -> Evidence.light -> LightBlock.signed_header -> SignedHeader.commit.
func lightCommit(commitBody []byte) []byte {
	return ld(fieldEvidenceListItem, ld(fieldEvidenceLight, ld(fieldLightBlock, ld(fieldSignedHeader, ld(fieldCommit, commitBody)))))
}

func repeat(b []byte, n int) []byte {
	out := make([]byte, 0, len(b)*n)
	for i := 0; i < n; i++ {
		out = append(out, b...)
	}
	return out
}

// ld encodes a length-delimited field.
func ld(field int, body []byte) []byte {
	out := appendVarint(nil, field<<3|2)
	out = appendVarint(out, len(body))
	return append(out, body...)
}

func appendVarint(dst []byte, v int) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}
