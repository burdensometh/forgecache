package retention

import (
	"fmt"

	"forgecache/cache"
	"forgecache/internal/contract"
)

type closure struct {
	tx    *cache.Tx
	deep  bool
	links map[cache.Ref][]cache.Link
	blobs map[cache.Ref]int64
}

func newClosure(tx *cache.Tx, deep bool) *closure {
	return &closure{
		tx: tx, deep: deep, links: make(map[cache.Ref][]cache.Link),
		blobs: make(map[cache.Ref]int64),
	}
}

func (c *closure) reach(roots []cache.Ref) (map[cache.Ref]bool, error) {
	seen := make(map[cache.Ref]bool, len(roots))
	for _, root := range roots {
		if seen[root] {
			continue
		}
		links, ok := c.links[root]
		if !ok {
			var err error
			links, err = c.tx.Links(root)
			if err != nil {
				return nil, fmt.Errorf("root %s: %w", root, err)
			}
			c.links[root] = links
		}
		seen[root] = true
		for _, link := range links {
			size, known := c.blobs[link.Ref]
			if known && size != link.Bytes {
				return nil, contract.Corrupt("inconsistent size for %s", link.Ref)
			}
			if !known {
				if err := c.tx.CheckBlob(link.Ref.Digest, link.Bytes, c.deep); err != nil {
					return nil, fmt.Errorf("root %s blob %s: %w", root, link.Ref, err)
				}
				c.blobs[link.Ref] = link.Bytes
			}
			seen[link.Ref] = true
		}
	}
	return seen, nil
}

func mergeReachable(target map[cache.Ref]int, refs map[cache.Ref]bool) {
	for ref := range refs {
		target[ref]++
	}
}

// checkpointRoots returns the inputs and completed results a named plan
// checkpoint depends on. They are reclaim roots so an interrupted run can
// resume against intact artifacts rather than starting the plan over.
func checkpointRoots(tx *cache.Tx) ([]cache.Ref, error) {
	checkpoints, err := tx.Checkpoints()
	if err != nil {
		return nil, err
	}
	var roots []cache.Ref
	for _, checkpoint := range checkpoints {
		roots = append(roots, checkpointRefsOf(checkpoint)...)
	}
	return rootsOf(roots), nil
}
