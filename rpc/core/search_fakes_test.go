package core

import (
	"context"
	"sync"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/libs/pubsub/query"
	sm "github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/state/indexer"
	"github.com/cometbft/cometbft/state/txindex"
	"github.com/cometbft/cometbft/types"
)

// fakeBlockStore serves synthetic blocks; each block's meta reports blockSize bytes.
type fakeBlockStore struct {
	sm.BlockStore
	blockSize int
	onLoad    func(height int64)

	mu    sync.Mutex
	loads []int64
}

func (s *fakeBlockStore) LoadBlock(height int64) *types.Block {
	s.mu.Lock()
	s.loads = append(s.loads, height)
	s.mu.Unlock()
	if s.onLoad != nil {
		s.onLoad(height)
	}
	return &types.Block{Header: types.Header{Height: height}, Data: types.Data{Txs: types.Txs{[]byte("tx0"), []byte("tx1")}}}
}

func (s *fakeBlockStore) LoadBlockByHash([]byte) *types.Block { return s.LoadBlock(1) }

func (s *fakeBlockStore) Height() int64 { return 100 }

func (s *fakeBlockStore) Base() int64 { return 1 }

func (s *fakeBlockStore) LoadBlockMeta(height int64) *types.BlockMeta {
	return &types.BlockMeta{Header: types.Header{Height: height}, BlockSize: s.blockSize}
}

func (s *fakeBlockStore) loaded() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.loads...)
}

// fakeBlockIndexer returns the given heights and records the search context.
type fakeBlockIndexer struct {
	indexer.BlockIndexer
	heights     []int64
	onSearch    func()
	onSearchCtx func(context.Context)

	mu  sync.Mutex
	ctx context.Context
}

func (f *fakeBlockIndexer) Search(ctx context.Context, _ *query.Query) ([]int64, error) {
	f.mu.Lock()
	f.ctx = ctx
	f.mu.Unlock()
	if f.onSearch != nil {
		f.onSearch()
	}
	if f.onSearchCtx != nil {
		f.onSearchCtx(ctx)
	}
	return append([]int64(nil), f.heights...), nil
}

// fakeTxIndexer returns one tx per given height and records the search context.
type fakeTxIndexer struct {
	txindex.TxIndexer
	heights  []int64
	onSearch func()

	mu  sync.Mutex
	ctx context.Context
}

func (f *fakeTxIndexer) Search(ctx context.Context, _ *query.Query) ([]*abci.TxResult, error) {
	f.mu.Lock()
	f.ctx = ctx
	f.mu.Unlock()
	if f.onSearch != nil {
		f.onSearch()
	}
	out := make([]*abci.TxResult, 0, len(f.heights))
	for _, h := range f.heights {
		out = append(out, &abci.TxResult{Height: h, Index: 1, Tx: []byte("tx1")})
	}
	return out, nil
}

func (f *fakeTxIndexer) Get(hash []byte) (*abci.TxResult, error) {
	if len(f.heights) == 0 {
		return nil, nil
	}
	return &abci.TxResult{Height: f.heights[0], Index: 1, Tx: []byte("tx1")}, nil
}

func heightsRange(from, to int64) []int64 {
	out := make([]int64, 0, to-from+1)
	for h := from; h <= to; h++ {
		out = append(out, h)
	}
	return out
}
