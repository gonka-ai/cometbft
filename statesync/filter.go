package statesync

import (
	"errors"

	"github.com/cometbft/cometbft/internal/protowire"
	"github.com/cometbft/cometbft/p2p"
)

const (
	// Members of the tendermint.statesync.Message oneof.
	fieldSnapshotsRequest  = 1
	fieldSnapshotsResponse = 2
	fieldChunkRequest      = 3
	fieldChunkResponse     = 4

	// ChunkResponse.index
	fieldChunkIndex = 3
)

var (
	errBadStateSyncMsg      = errors.New("malformed statesync message")
	errStateSyncChannel     = errors.New("statesync message is not allowed on this channel")
	errUnsolicitedStateSync = errors.New("statesync response sent to a node that has not asked for one")
)

var _ p2p.MsgBytesFilter = (*Reactor)(nil)

// FilterMsgBytes implements p2p.MsgBytesFilter. It looks at a snapshot or chunk
// response before it is decoded, which for a chunk copies up to 16 MB:
//
//   - While a sync runs, a chunk is decoded only if its sender was asked for it.
//     Any other chunk is dropped and the peer stays.
//   - After a sync has ended, a response is dropped and the peer stays. It can be
//     an answer to a request of that sync: a serving node may still have chunks
//     queued, and at the default send rate ten of them take about 20 seconds.
//   - A node that has not started a sync in this process has sent no request, so
//     a response to it is unsolicited and its sender is disconnected.
//
// Requests always pass. A message must hold exactly one member of the oneof and
// that member must belong to the channel: the decoder keeps the last member, so
// a request followed by a response would otherwise pass as a request.
func (r *Reactor) FilterMsgBytes(chID byte, peer p2p.Peer, msgBytes []byte) error {
	if len(msgBytes) == 0 {
		return errBadStateSyncMsg
	}
	cur := protowire.NewWireCursor(msgBytes)
	fieldNum, wireType, err := cur.ReadTag()
	if err != nil || wireType != protowire.WireBytes {
		return errBadStateSyncMsg
	}
	if !stateSyncFieldAllowed(chID, fieldNum) {
		return errStateSyncChannel
	}
	body, err := cur.ReadLengthDelimited()
	if err != nil || !cur.AtEnd() {
		return errBadStateSyncMsg
	}
	if fieldNum != fieldSnapshotsResponse && fieldNum != fieldChunkResponse {
		return nil
	}

	r.mtx.RLock()
	s, synced := r.syncer, r.synced
	r.mtx.RUnlock()
	if s == nil {
		if !synced {
			return errUnsolicitedStateSync
		}
		return p2p.ErrDropMsg
	}
	if fieldNum == fieldChunkResponse && peer != nil {
		index, err := chunkResponseIndex(body)
		if err != nil {
			return errBadStateSyncMsg
		}
		if !s.chunkRequested(index, peer.ID()) {
			return p2p.ErrDropMsg
		}
	}
	return nil
}

// chunkResponseIndex returns ChunkResponse.index. As in the decoder, the last
// value wins and a missing field is 0.
func chunkResponseIndex(body []byte) (uint32, error) {
	var index uint32
	cur := protowire.NewWireCursor(body)
	for !cur.AtEnd() {
		fieldNum, wireType, err := cur.ReadTag()
		if err != nil {
			return 0, err
		}
		if fieldNum == fieldChunkIndex && wireType == protowire.WireVarint {
			v, err := cur.ReadVarint()
			if err != nil {
				return 0, err
			}
			index = uint32(v)
			continue
		}
		if err := cur.SkipField(wireType); err != nil {
			return 0, err
		}
	}
	return index, nil
}

func stateSyncFieldAllowed(chID byte, fieldNum int) bool {
	switch chID {
	case SnapshotChannel:
		return fieldNum == fieldSnapshotsRequest || fieldNum == fieldSnapshotsResponse
	case ChunkChannel:
		return fieldNum == fieldChunkRequest || fieldNum == fieldChunkResponse
	default:
		return false
	}
}
