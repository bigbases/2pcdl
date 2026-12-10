package store

import (
	"context"
	"strings"
	"sync"
	"time"
)

// ShardedCHStore stripes documents and transaction metadata records across
// multiple independent ClickHouse shards (each typically a 3-replica quorum
// shard) while presenting a single Store + Batcher + MetaCompactor interface.
//
// Routing uses a salted FNV-1a hash over the document's entity prefix (e.g.,
// "a123" in "a123-m4") so all documents of an entity co-locate on the same
// shard AND the shard assignment is orthogonal to manager partition hashing
// hashPart("a123", P) for P in {1, 2, 4, 8}.
type ShardedCHStore struct {
	Shards []*CHStore
}

// NewShardedCHStore wraps two or more CHStore shards as one shared store.
func NewShardedCHStore(shards []*CHStore) *ShardedCHStore {
	return &ShardedCHStore{Shards: shards}
}

func saltedFNV(prefix, s string, n int) int {
	if n <= 1 {
		return 0
	}
	h := uint32(2166136261)
	for i := 0; i < len(prefix); i++ {
		h = (h ^ uint32(prefix[i])) * 16777619
	}
	for i := 0; i < len(s); i++ {
		h = (h ^ uint32(s[i])) * 16777619
	}
	// Extra avalanche mix so parity is independent of raw FNV-1a mod 2^k.
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	return int(h % uint32(n))
}

func (s *ShardedCHStore) docShardIdx(ref DocRef) int {
	key := ref.Key()
	if dash := strings.IndexByte(ref.ID, '-'); dash > 0 {
		key = ref.ID[:dash]
	}
	return saltedFNV("chshard:", key, len(s.Shards))
}

func (s *ShardedCHStore) txnShardIdx(txnID string) int {
	return saltedFNV("chmeta:", txnID, len(s.Shards))
}

func (s *ShardedCHStore) opShardIdx(op WriteOp) int {
	if op.Meta != nil {
		return s.txnShardIdx(op.Meta.TxnID)
	}
	return s.docShardIdx(op.Ref)
}

func (s *ShardedCHStore) GetDoc(ctx context.Context, ref DocRef) (Doc, Version, error) {
	return s.Shards[s.docShardIdx(ref)].GetDoc(ctx, ref)
}

func (s *ShardedCHStore) PutDoc(ctx context.Context, ref DocRef, doc Doc) (Version, error) {
	return s.Shards[s.docShardIdx(ref)].PutDoc(ctx, ref, doc)
}

func (s *ShardedCHStore) PutDocIf(ctx context.Context, ref DocRef, doc Doc, v Version) (Version, error) {
	return s.Shards[s.docShardIdx(ref)].PutDocIf(ctx, ref, doc, v)
}

func (s *ShardedCHStore) DeleteDoc(ctx context.Context, ref DocRef) error {
	return s.Shards[s.docShardIdx(ref)].DeleteDoc(ctx, ref)
}

func (s *ShardedCHStore) DeleteDocIf(ctx context.Context, ref DocRef, v Version) error {
	return s.Shards[s.docShardIdx(ref)].DeleteDocIf(ctx, ref, v)
}

func (s *ShardedCHStore) PutMeta(ctx context.Context, meta TxnMeta) error {
	return s.Shards[s.txnShardIdx(meta.TxnID)].PutMeta(ctx, meta)
}

func (s *ShardedCHStore) PutMetaIf(ctx context.Context, meta TxnMeta, v Version) (Version, error) {
	return s.Shards[s.txnShardIdx(meta.TxnID)].PutMetaIf(ctx, meta, v)
}

func (s *ShardedCHStore) GetMeta(ctx context.Context, txnID string) (TxnMeta, error) {
	return s.Shards[s.txnShardIdx(txnID)].GetMeta(ctx, txnID)
}

func (s *ShardedCHStore) DeleteMeta(ctx context.Context, txnID string) error {
	return s.Shards[s.txnShardIdx(txnID)].DeleteMeta(ctx, txnID)
}

func (s *ShardedCHStore) ListMeta(ctx context.Context) ([]TxnMeta, error) {
	type res struct {
		recs []TxnMeta
		err  error
	}
	out := make([]res, len(s.Shards))
	var wg sync.WaitGroup
	for idx, sh := range s.Shards {
		wg.Add(1)
		go func(idx int, sh *CHStore) {
			defer wg.Done()
			recs, err := sh.ListMeta(ctx)
			out[idx] = res{recs: recs, err: err}
		}(idx, sh)
	}
	wg.Wait()
	var all []TxnMeta
	for _, r := range out {
		if r.err != nil {
			return nil, r.err
		}
		all = append(all, r.recs...)
	}
	return all, nil
}

func (s *ShardedCHStore) CompactMeta(ctx context.Context, olderThan time.Duration, syncMode int) (int64, error) {
	var total int64
	for _, sh := range s.Shards {
		n, err := sh.CompactMeta(ctx, olderThan, syncMode)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (s *ShardedCHStore) GetDocs(ctx context.Context, refs []DocRef) ([]Doc, []Version, error) {
	if len(refs) == 0 {
		return nil, nil, nil
	}
	nSh := len(s.Shards)
	subRefs := make([][]DocRef, nSh)
	subPos := make([][]int, nSh)
	for i, r := range refs {
		idx := s.docShardIdx(r)
		subRefs[idx] = append(subRefs[idx], r)
		subPos[idx] = append(subPos[idx], i)
	}
	docs := make([]Doc, len(refs))
	vers := make([]Version, len(refs))
	errs := make([]error, nSh)
	var wg sync.WaitGroup
	for idx := 0; idx < nSh; idx++ {
		if len(subRefs[idx]) == 0 {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			d, v, err := s.Shards[idx].GetDocs(ctx, subRefs[idx])
			if err != nil {
				errs[idx] = err
				return
			}
			for j, orig := range subPos[idx] {
				docs[orig] = d[j]
				vers[orig] = v[j]
			}
		}(idx)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, nil, err
		}
	}
	return docs, vers, nil
}

func (s *ShardedCHStore) Apply(ctx context.Context, ops []WriteOp) ([]WriteResult, error) {
	if len(ops) == 0 {
		return nil, nil
	}
	nSh := len(s.Shards)
	subOps := make([][]WriteOp, nSh)
	subPos := make([][]int, nSh)
	for i, op := range ops {
		idx := s.opShardIdx(op)
		subOps[idx] = append(subOps[idx], op)
		subPos[idx] = append(subPos[idx], i)
	}
	out := make([]WriteResult, len(ops))
	errs := make([]error, nSh)
	var wg sync.WaitGroup
	for idx := 0; idx < nSh; idx++ {
		if len(subOps[idx]) == 0 {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := s.Shards[idx].Apply(ctx, subOps[idx])
			if err != nil {
				errs[idx] = err
				return
			}
			for j, orig := range subPos[idx] {
				out[orig] = res[j]
			}
		}(idx)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
