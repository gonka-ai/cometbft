package mempool

import (
	"errors"
	"fmt"

	"github.com/cometbft/cometbft/internal/protowire"
)

// Field numbers we care about. Both happen to be 1: the Message oneof's only
// member is Txs (field 1), and within Txs the repeated tx entries are field 1.
const (
	fieldMessageTxs = 1 // Message.sum: `Txs txs = 1`
	fieldTxsEntry   = 1 // Txs: `repeated bytes txs = 1`

	// maxTxsPerMsg is the most transactions the Reactor takes in one message.
	// Its send side puts one transaction in a message. The AppReactor sends
	// batches and is not held to this.
	maxTxsPerMsg = 64
)

var (
	errNoTransactions   = errors.New("mempool message contains no transactions")
	errEmptyTransaction = errors.New("mempool batch contains an empty transaction")
	errTooManyTxs       = errors.New("mempool message contains too many transactions")
	errDuplicateTxs     = errors.New("mempool message repeats the txs field")
)

// batchTally accumulates what has been seen so far while scanning a batch.
type batchTally struct {
	count      int // number of transaction entries
	totalBytes int // sum of their sizes
	maxCount   int // most entries allowed; 0 is no limit
}

// filterMempoolMsgBytes enforces the filtering rules above against
// the raw wire bytes of a tendermint.mempool.Message.
//
// A single tx can be as large as maxTxBytes even when maxBatchBytes is smaller,
// so the whole-message ceiling is the larger of the two. A non-positive value
// for either limit disables that check.
//
// Filtering rules:
//
//  1. Well-formed: every varint, tag and length prefix must stay within the
//     buffer. Truncated, overflowing or out-of-bounds encodings are rejected.
//  2. No empty entries: every transaction must have at least one byte. An empty
//     entry carries no payload yet still costs an allocation, so it is never
//     legitimate — this is the core of the amplification attack.
//  3. Per-tx bound: no single transaction may exceed maxTxBytes.
//  4. Per-batch bound: the sum of all transaction sizes may not exceed
//     max(maxTxBytes, maxBatchBytes).
//  5. Non-empty message: the message must carry at least one transaction.
//  6. One Txs field: the decoder keeps only the last one, so a message with two
//     would be counted here as their sum and decoded as the second alone.
func filterMempoolMsgBytes(msgBytes []byte, maxTxBytes, maxBatchBytes int) error {
	return filterMempoolBatch(msgBytes, maxTxBytes, maxBatchBytes, 0)
}

// filterMempoolBatch is filterMempoolMsgBytes with one more rule:
//
//  7. Count bound: the message may not carry more than maxTxs transactions.
//     A non-positive value disables the check.
func filterMempoolBatch(msgBytes []byte, maxTxBytes, maxBatchBytes, maxTxs int) error {
	batchBudget := max(maxTxBytes, maxBatchBytes)
	tally := batchTally{maxCount: maxTxs}
	seenTxs := false

	msg := protowire.NewWireCursor(msgBytes)
	for !msg.AtEnd() {
		fieldNum, wireType, err := msg.ReadTag()
		if err != nil {
			return err
		}

		// Anything that is not the Txs submessage is skipped, so unknown or
		// future fields do not break the scan.
		if fieldNum != fieldMessageTxs || wireType != protowire.WireBytes {
			if err := msg.SkipField(wireType); err != nil {
				return err
			}
			continue
		}
		if seenTxs {
			return errDuplicateTxs
		}
		seenTxs = true

		txsBytes, err := msg.ReadLengthDelimited()
		if err != nil {
			return err
		}
		if err := scanTxsSubmessage(txsBytes, maxTxBytes, batchBudget, &tally); err != nil {
			return err
		}
	}

	if tally.count == 0 {
		return errNoTransactions
	}
	return nil
}

// scanTxsSubmessage walks a Txs submessage (`repeated bytes txs = 1`),
// validating each transaction entry against the limits and folding it into the
// tally.
func scanTxsSubmessage(txsBytes []byte, maxTxBytes, batchBudget int, tally *batchTally) error {
	txs := protowire.NewWireCursor(txsBytes)
	for !txs.AtEnd() {
		fieldNum, wireType, err := txs.ReadTag()
		if err != nil {
			return err
		}

		if fieldNum != fieldTxsEntry || wireType != protowire.WireBytes {
			if err := txs.SkipField(wireType); err != nil {
				return err
			}
			continue
		}

		tx, err := txs.ReadLengthDelimited()
		if err != nil {
			return err
		}
		if err := applyRules(tx, maxTxBytes, batchBudget, tally); err != nil {
			return err
		}
	}
	return nil
}

// applyRules applies the per-entry rules (2-4) to a single transaction.
func applyRules(tx []byte, maxTxBytes, batchBudget int, tally *batchTally) error {
	// No empty transaction
	if len(tx) == 0 {
		return errEmptyTransaction
	}
	// Transaction cannot exceed maxTxBytes
	if maxTxBytes > 0 && len(tx) > maxTxBytes {
		return fmt.Errorf("transaction size %d exceeds max_tx_bytes %d", len(tx), maxTxBytes)
	}

	tally.count++
	if tally.maxCount > 0 && tally.count > tally.maxCount {
		return errTooManyTxs
	}
	tally.totalBytes += len(tx)

	// The sum of all transaction sizes may not exceed the batch budget.
	if batchBudget > 0 && tally.totalBytes > batchBudget {
		return fmt.Errorf("mempool batch exceeds %d byte budget", batchBudget)
	}
	return nil
}
