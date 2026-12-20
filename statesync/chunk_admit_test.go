package statesync

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/p2p"
	proxymocks "github.com/cometbft/cometbft/proxy/mocks"
)

func TestAddChunkTakesOnlyARequestedChunk(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	syncer := newSyncer(*cfg, log.NewNopLogger(), nil, nil, nil, t.TempDir())
	snap := &snapshot{Height: 1, Format: 1, Chunks: 10, Hash: []byte{1}}
	q, err := newChunkQueue(snap, syncer.tempDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, q.Close()) })
	syncer.chunks = q
	key := snap.Key()
	syncer.trackRequests(key)

	notOnDisk := func(index uint32) {
		t.Helper()
		require.False(t, q.Has(index))
		_, err := os.Stat(filepath.Join(q.dir, fmt.Sprint(index)))
		require.True(t, os.IsNotExist(err), "chunk %d was written", index)
	}

	// Nobody was asked for chunk 9.
	added, err := syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 9, Chunk: []byte{9}, Sender: "stranger"})
	require.NoError(t, err)
	require.False(t, added)
	notOnDisk(9)

	// Chunk 1 was asked from "ok". Another peer sends it first.
	syncer.noteAsked(key, 1, "ok")
	added, err = syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 1, Chunk: []byte{0xff}, Sender: "stranger"})
	require.NoError(t, err)
	require.False(t, added)
	notOnDisk(1)

	// A chunk with no sender is never taken.
	added, err = syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 1, Chunk: []byte{0xff}})
	require.NoError(t, err)
	require.False(t, added)
	notOnDisk(1)

	// The peer that was asked.
	added, err = syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 1, Chunk: []byte{1}, Sender: "ok"})
	require.NoError(t, err)
	require.True(t, added)
	require.True(t, q.Has(1))

	// A peer that was asked and then rejected by the app.
	syncer.noteAsked(key, 2, "bad")
	syncer.snapshots.RejectPeer("bad")
	added, err = syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 2, Chunk: []byte{2}, Sender: "bad"})
	require.NoError(t, err)
	require.False(t, added)
	notOnDisk(2)

	// The queue's own checks still report an error for a requested chunk.
	syncer.noteAsked(key, 3, "ok")
	_, err = syncer.AddChunk(&chunk{Height: 2, Format: 1, Index: 3, Chunk: []byte{3}, Sender: "ok"})
	require.Error(t, err)
	_, err = syncer.AddChunk(nil)
	require.Error(t, err)
}

// A chunk is asked again from another peer after a timeout. The answer of an
// earlier peer may still come and is taken, up to the last eight peers.
func TestNoteAskedKeepsTheLastPeers(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	syncer := newSyncer(*cfg, log.NewNopLogger(), nil, nil, nil, "")
	key := (&snapshot{Height: 1, Format: 1, Chunks: 10, Hash: []byte{1}}).Key()
	syncer.trackRequests(key)

	for i := 0; i < maxAskedPeersPerChunk; i++ {
		syncer.noteAsked(key, 5, p2p.ID(fmt.Sprintf("peer%d", i)))
		syncer.noteAsked(key, 5, p2p.ID(fmt.Sprintf("peer%d", i))) // asking twice adds nothing
	}
	for i := 0; i < maxAskedPeersPerChunk; i++ {
		require.True(t, syncer.chunkRequested(5, p2p.ID(fmt.Sprintf("peer%d", i))))
	}
	require.False(t, syncer.chunkRequested(6, "peer0"), "another index")

	syncer.noteAsked(key, 5, "one-more")
	require.False(t, syncer.chunkRequested(5, "peer0"), "the oldest entry falls out")
	require.True(t, syncer.chunkRequested(5, "peer1"))
	require.True(t, syncer.chunkRequested(5, "one-more"))
	require.Len(t, syncer.asked[5], maxAskedPeersPerChunk)
}

// A chunk message names a height and a format, and two snapshots can share
// both. A peer asked for a chunk of one must not supply a chunk of the other.
func TestRequestRecordBelongsToOneSnapshot(t *testing.T) {
	cfg := config.DefaultStateSyncConfig()
	syncer := newSyncer(*cfg, log.NewNopLogger(), nil, nil, nil, t.TempDir())
	first := &snapshot{Height: 1, Format: 1, Chunks: 4, Hash: []byte{1}}
	second := &snapshot{Height: 1, Format: 1, Chunks: 4, Hash: []byte{2}}
	require.NotEqual(t, first.Key(), second.Key())

	syncer.trackRequests(first.Key())
	syncer.noteAsked(first.Key(), 1, "a")
	require.True(t, syncer.chunkRequested(1, "a"))

	// A retry of the same snapshot keeps the record.
	syncer.trackRequests(first.Key())
	require.True(t, syncer.chunkRequested(1, "a"))

	// The sync moves to the second snapshot.
	q, err := newChunkQueue(second, syncer.tempDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, q.Close()) })
	syncer.chunks = q
	syncer.trackRequests(second.Key())
	require.False(t, syncer.chunkRequested(1, "a"))
	added, err := syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 1, Chunk: []byte{0xff}, Sender: "a"})
	require.NoError(t, err)
	require.False(t, added)
	require.False(t, q.Has(1))
	_, statErr := os.Stat(filepath.Join(q.dir, "1"))
	require.True(t, os.IsNotExist(statErr), "a chunk of the first snapshot was written to the second's queue")

	// A fetcher of the first snapshot that is still running does not add to
	// the record of the second.
	syncer.noteAsked(first.Key(), 2, "a")
	require.False(t, syncer.chunkRequested(2, "a"))

	// The peer is taken once it is asked for a chunk of the second.
	syncer.noteAsked(second.Key(), 1, "a")
	added, err = syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 1, Chunk: []byte{1}, Sender: "a"})
	require.NoError(t, err)
	require.True(t, added)
}

// The same through SyncAny. Two peers offer one snapshot and a third offers
// another with the same height and format. The app gives up the first after its
// chunk was requested. While the second is restored, the peers of the first
// send that chunk again; it must not reach the queue, or the app.
func TestSyncAnyDoesNotTakeAChunkOfAnEarlierSnapshot(t *testing.T) {
	_, _, stateProvider, connQuery := heightOneSync()
	connSnapshot := &proxymocks.AppConnSnapshot{}
	cfg := config.DefaultStateSyncConfig()
	syncer := newSyncer(*cfg, log.NewNopLogger(), connSnapshot, connQuery, stateProvider, t.TempDir())

	first := &snapshot{Height: 1, Format: 1, Chunks: 1, Hash: []byte{1}}
	second := &snapshot{Height: 1, Format: 1, Chunks: 1, Hash: []byte{2}}
	firstChunk, secondChunk := []byte{1, 0}, []byte{2, 0}

	isChunkRequest := mock.MatchedBy(func(i any) bool {
		e, ok := i.(p2p.Envelope)
		return ok && e.ChannelID == ChunkChannel
	})

	// The snapshot with more peers is tried first.
	firstPeers := []p2p.ID{"a", "a2"}
	for _, id := range firstPeers {
		peer := simplePeer(string(id))
		peer.On("Send", isChunkRequest).Maybe().Run(func(mock.Arguments) {
			_, err := syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 0, Chunk: firstChunk, Sender: id})
			require.NoError(t, err)
		}).Return(true)
		_, err := syncer.AddSnapshot(peer, first)
		require.NoError(t, err)
	}

	var staleTaken atomic.Int32
	peerB := simplePeer("b")
	peerB.On("Send", isChunkRequest).Maybe().Run(func(mock.Arguments) {
		for _, id := range firstPeers {
			added, err := syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 0, Chunk: firstChunk, Sender: id})
			require.NoError(t, err)
			if added {
				staleTaken.Add(1)
			}
		}
		added, err := syncer.AddChunk(&chunk{Height: 1, Format: 1, Index: 0, Chunk: secondChunk, Sender: "b"})
		require.NoError(t, err)
		assert.True(t, added, "the chunk of the peer that was asked was not taken")
	}).Return(true)
	_, err := syncer.AddSnapshot(peerB, second)
	require.NoError(t, err)

	connSnapshot.On("OfferSnapshot", mock.Anything, mock.Anything).
		Return(&abci.ResponseOfferSnapshot{Result: abci.ResponseOfferSnapshot_ACCEPT}, nil)
	// The app rejects the first snapshot at its chunk, whoever sends it.
	connSnapshot.On("ApplySnapshotChunk", mock.Anything, mock.MatchedBy(func(req *abci.RequestApplySnapshotChunk) bool {
		return bytes.Equal(req.Chunk, firstChunk)
	})).Return(&abci.ResponseApplySnapshotChunk{Result: abci.ResponseApplySnapshotChunk_REJECT_SNAPSHOT}, nil)
	connSnapshot.On("ApplySnapshotChunk", mock.Anything, &abci.RequestApplySnapshotChunk{
		Index: 0, Chunk: secondChunk, Sender: "b",
	}).Return(&abci.ResponseApplySnapshotChunk{Result: abci.ResponseApplySnapshotChunk_ACCEPT}, nil)

	_, _, err = syncer.SyncAny(0, func() {})
	require.NoError(t, err)
	require.Zero(t, staleTaken.Load(), "a chunk of the first snapshot was taken into the second's queue")
	// The first snapshot was tried and given up, then the second was restored.
	connSnapshot.AssertNumberOfCalls(t, "OfferSnapshot", 2)
	connSnapshot.AssertNumberOfCalls(t, "ApplySnapshotChunk", 2)
}
