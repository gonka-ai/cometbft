package core

import "fmt"

// checkSearchPageBytes refuses a search page whose distinct blocks add up to
// more than rpc.max_search_page_bytes, using the sizes recorded in the block
// metas, before any block is loaded. A page that touches a single block is
// always allowed, so per_page=1 can still reach every block.
func (env *Environment) checkSearchPageBytes(heights []int64) error {
	limit := env.Config.MaxSearchPageBytes
	if limit <= 0 {
		return nil
	}
	seen := make(map[int64]struct{}, len(heights))
	for _, h := range heights {
		seen[h] = struct{}{}
	}
	if len(seen) <= 1 {
		return nil
	}
	var total int64
	for h := range seen {
		if meta := env.BlockStore.LoadBlockMeta(h); meta != nil {
			total += int64(meta.BlockSize)
		}
		if total > limit {
			return fmt.Errorf("search page needs more than %d bytes of blocks (rpc.max_search_page_bytes); use a smaller per_page", limit)
		}
	}
	return nil
}
