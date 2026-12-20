package evidence

import (
	"errors"

	"github.com/cometbft/cometbft/internal/protowire"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/types"
)

const (
	// maxEvidencePerMsg is the most evidence one message may carry. The reactor
	// sends one per message.
	maxEvidencePerMsg = 32

	// maxEvidenceEntries caps, over one message, each of the three lists a
	// light client attack evidence carries: commit signatures, validators and
	// byzantine validators. It is the limit consensus puts on a validator set.
	maxEvidenceEntries = types.MaxVotesCount

	fieldEvidenceListItem = 1 // EvidenceList.evidence
	fieldEvidenceDup      = 1 // Evidence.duplicate_vote_evidence
	fieldEvidenceLight    = 2 // Evidence.light_client_attack_evidence
	fieldLightBlock       = 1 // LightClientAttackEvidence.conflicting_block
	fieldByzantineVals    = 3 // LightClientAttackEvidence.byzantine_validators
	fieldSignedHeader     = 1 // LightBlock.signed_header
	fieldValidatorSet     = 2 // LightBlock.validator_set
	fieldCommit           = 2 // SignedHeader.commit
	fieldValidators       = 1 // ValidatorSet.validators
	fieldCommitSigs       = 4 // Commit.signatures
)

var (
	errBadEvidenceMsg   = errors.New("malformed evidence message")
	errEvidenceTooLarge = errors.New("evidence message exceeds a repeated-field cap")
	errEmptyEvidence    = errors.New("evidence message contains an empty entry")
	errRepeatedEvidence = errors.New("evidence entry holds more than one evidence")
)

var _ p2p.MsgBytesFilter = (*Reactor)(nil)

// FilterMsgBytes implements p2p.MsgBytesFilter. It refuses an evidence list
// before it is decoded when a repeated field in it would make the decoder
// allocate far more than the message size: too many evidence items, an empty
// item, an item with more than one evidence in it, or more commit signatures,
// validators or byzantine validators than a validator set may have.
//
// The limits only bound memory. Whether evidence is valid is still decided by
// ValidateBasic and the pool.
func (evR *Reactor) FilterMsgBytes(chID byte, _ p2p.Peer, msgBytes []byte) error {
	if chID != EvidenceChannel || len(msgBytes) == 0 {
		return nil
	}
	return filterEvidenceList(msgBytes, maxEvidenceEntries)
}

// evidenceBudget counts repeated entries over the whole message. A field sent
// in pieces is merged by the decoder, so the pieces are counted together.
type evidenceBudget struct {
	limit int
	sigs  int
	vals  int
	byz   int
}

func filterEvidenceList(msg []byte, entryLimit int) error {
	items := 0
	budget := &evidenceBudget{limit: entryLimit}
	cur := protowire.NewWireCursor(msg)
	for !cur.AtEnd() {
		field, wt, err := cur.ReadTag()
		if err != nil {
			return errBadEvidenceMsg
		}
		if field != fieldEvidenceListItem || wt != protowire.WireBytes {
			if err := cur.SkipField(wt); err != nil {
				return errBadEvidenceMsg
			}
			continue
		}
		body, err := cur.ReadLengthDelimited()
		if err != nil {
			return errBadEvidenceMsg
		}
		if len(body) == 0 {
			return errEmptyEvidence
		}
		items++
		if items > maxEvidencePerMsg {
			return errEvidenceTooLarge
		}
		if err := filterEvidenceItem(body, budget); err != nil {
			return err
		}
	}
	return nil
}

// filterEvidenceItem walks one Evidence. Its two fields are the members of a
// oneof: the decoder allocates a new evidence for each occurrence and keeps
// the last, so more than one occurrence is refused.
func filterEvidenceItem(body []byte, budget *evidenceBudget) error {
	members := 0
	cur := protowire.NewWireCursor(body)
	for !cur.AtEnd() {
		field, wt, err := cur.ReadTag()
		if err != nil {
			return errBadEvidenceMsg
		}
		if wt != protowire.WireBytes || (field != fieldEvidenceDup && field != fieldEvidenceLight) {
			if err := cur.SkipField(wt); err != nil {
				return errBadEvidenceMsg
			}
			continue
		}
		inner, err := cur.ReadLengthDelimited()
		if err != nil {
			return errBadEvidenceMsg
		}
		members++
		if members > 1 {
			return errRepeatedEvidence
		}
		// A duplicate vote evidence has no repeated field.
		if field == fieldEvidenceLight {
			if err := filterLightAttack(inner, budget); err != nil {
				return err
			}
		}
	}
	return nil
}

func filterLightAttack(body []byte, budget *evidenceBudget) error {
	cur := protowire.NewWireCursor(body)
	for !cur.AtEnd() {
		field, wt, err := cur.ReadTag()
		if err != nil {
			return errBadEvidenceMsg
		}
		if wt != protowire.WireBytes {
			if err := cur.SkipField(wt); err != nil {
				return errBadEvidenceMsg
			}
			continue
		}
		inner, err := cur.ReadLengthDelimited()
		if err != nil {
			return errBadEvidenceMsg
		}
		switch field {
		case fieldLightBlock:
			if err := filterLightBlock(inner, budget); err != nil {
				return err
			}
		case fieldByzantineVals:
			if err := countEntry(inner, &budget.byz, budget.limit); err != nil {
				return err
			}
		}
	}
	return nil
}

func filterLightBlock(body []byte, budget *evidenceBudget) error {
	cur := protowire.NewWireCursor(body)
	for !cur.AtEnd() {
		field, wt, err := cur.ReadTag()
		if err != nil {
			return errBadEvidenceMsg
		}
		if wt != protowire.WireBytes {
			if err := cur.SkipField(wt); err != nil {
				return errBadEvidenceMsg
			}
			continue
		}
		inner, err := cur.ReadLengthDelimited()
		if err != nil {
			return errBadEvidenceMsg
		}
		switch field {
		case fieldSignedHeader:
			if err := filterSignedHeader(inner, budget); err != nil {
				return err
			}
		case fieldValidatorSet:
			if err := countEntries(inner, fieldValidators, &budget.vals, budget.limit); err != nil {
				return err
			}
		}
	}
	return nil
}

func filterSignedHeader(body []byte, budget *evidenceBudget) error {
	cur := protowire.NewWireCursor(body)
	for !cur.AtEnd() {
		field, wt, err := cur.ReadTag()
		if err != nil {
			return errBadEvidenceMsg
		}
		if field != fieldCommit || wt != protowire.WireBytes {
			if err := cur.SkipField(wt); err != nil {
				return errBadEvidenceMsg
			}
			continue
		}
		inner, err := cur.ReadLengthDelimited()
		if err != nil {
			return errBadEvidenceMsg
		}
		if err := countEntries(inner, fieldCommitSigs, &budget.sigs, budget.limit); err != nil {
			return err
		}
	}
	return nil
}

// countEntries counts the entries of one repeated message field in body.
func countEntries(body []byte, field int, used *int, limit int) error {
	cur := protowire.NewWireCursor(body)
	for !cur.AtEnd() {
		num, wt, err := cur.ReadTag()
		if err != nil {
			return errBadEvidenceMsg
		}
		if num != field || wt != protowire.WireBytes {
			if err := cur.SkipField(wt); err != nil {
				return errBadEvidenceMsg
			}
			continue
		}
		entry, err := cur.ReadLengthDelimited()
		if err != nil {
			return errBadEvidenceMsg
		}
		if err := countEntry(entry, used, limit); err != nil {
			return err
		}
	}
	return nil
}

// countEntry adds one entry of a repeated message field. An empty entry is
// refused: it costs two bytes on the wire and a full struct once decoded, and
// no valid commit signature or validator encodes to nothing.
func countEntry(entry []byte, used *int, limit int) error {
	if len(entry) == 0 {
		return errEmptyEvidence
	}
	*used++
	if *used > limit {
		return errEvidenceTooLarge
	}
	return nil
}
