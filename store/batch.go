package store

import (
	"context"
	"errors"
	"sync"
)

// OpKind names one write of a batch.
type OpKind int

const (
	// OpCreateMeta creates a transaction record; it fails with
	// ErrVersionConflict if the record exists.
	OpCreateMeta OpKind = iota
	// OpPutMetaIf replaces a record conditionally on Ver.
	OpPutMetaIf
	// OpDeleteMeta deletes a record; deleting a missing record succeeds.
	OpDeleteMeta
	// OpPutDocIf writes a document conditionally on Ver (zero Ver:
	// create-only).
	OpPutDocIf
	// OpDeleteDocIf deletes a document conditionally on Ver.
	OpDeleteDocIf
	// OpPutDoc writes a document unconditionally (baselines only).
	OpPutDoc
	// OpPutMeta writes a record unconditionally.
	OpPutMeta
	// OpFence advances the version of a document that is absent, without
	// making it visible, so that a delayed write issued earlier can never
	// become its visible version: a deletion row on ClickHouse, a
	// create-only tombstone on Elasticsearch (a conflict means a delayed
	// create landed first). Stores without a batch path do nothing.
	OpFence
)

// WriteOp is one write of a batch. Meta is set for the record ops, Ref and
// Doc for the document ops.
type WriteOp struct {
	Kind OpKind
	Ref  DocRef
	Doc  Doc
	Meta *TxnMeta
	Ver  Version
}

// WriteResult is the outcome of one op: the new version, or an error
// (ErrVersionConflict for a failed condition).
type WriteResult struct {
	Ver Version
	Err error
}

// Batcher is the batched write and read path of an engine adapter. Apply
// sends all ops in as few engine requests as the engine allows and returns
// one result per op. A non-nil error means the request failed as a whole
// and the outcome of every op is unknown. Ops on the same document or
// record take effect in the order of the slice.
type Batcher interface {
	Apply(ctx context.Context, ops []WriteOp) ([]WriteResult, error)
	// GetDocs reads the current documents and versions of refs in one
	// request. A missing document yields a nil Doc and a zero Version.
	GetDocs(ctx context.Context, refs []DocRef) ([]Doc, []Version, error)
}

// AsBatcher returns s itself if it implements Batcher, and otherwise a
// Batcher that runs the ops through the Store methods: in parallel, or one
// after another in order when two ops touch the same document.
func AsBatcher(s Store) Batcher {
	if b, ok := s.(Batcher); ok {
		return b
	}
	return seqBatcher{s}
}

type seqBatcher struct{ s Store }

func (b seqBatcher) Apply(ctx context.Context, ops []WriteOp) ([]WriteResult, error) {
	res := make([]WriteResult, len(ops))
	seen := map[string]bool{}
	dup := false
	for _, op := range ops {
		k := op.Ref.Key()
		if op.Meta != nil {
			k = "meta/" + op.Meta.TxnID
		}
		dup = dup || seen[k]
		seen[k] = true
	}
	if dup {
		for i := range ops {
			res[i] = ApplyOne(ctx, b.s, ops[i])
		}
		return res, nil
	}
	var wg sync.WaitGroup
	for i := range ops {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res[i] = ApplyOne(ctx, b.s, ops[i])
		}(i)
	}
	wg.Wait()
	return res, nil
}

func (b seqBatcher) GetDocs(ctx context.Context, refs []DocRef) ([]Doc, []Version, error) {
	docs := make([]Doc, len(refs))
	vers := make([]Version, len(refs))
	errs := make([]error, len(refs))
	var wg sync.WaitGroup
	for i := range refs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			docs[i], vers[i], errs[i] = b.s.GetDoc(ctx, refs[i])
		}(i)
	}
	wg.Wait()
	return docs, vers, errors.Join(errs...)
}

// ApplyOne runs one op through the Store methods.
func ApplyOne(ctx context.Context, s Store, op WriteOp) WriteResult {
	switch op.Kind {
	case OpCreateMeta:
		v, err := s.PutMetaIf(ctx, *op.Meta, Version{})
		return WriteResult{Ver: v, Err: err}
	case OpPutMetaIf:
		v, err := s.PutMetaIf(ctx, *op.Meta, op.Ver)
		return WriteResult{Ver: v, Err: err}
	case OpDeleteMeta:
		return WriteResult{Err: s.DeleteMeta(ctx, op.Meta.TxnID)}
	case OpPutDocIf:
		v, err := s.PutDocIf(ctx, op.Ref, op.Doc, op.Ver)
		return WriteResult{Ver: v, Err: err}
	case OpDeleteDocIf:
		return WriteResult{Err: s.DeleteDocIf(ctx, op.Ref, op.Ver)}
	case OpPutDoc:
		v, err := s.PutDoc(ctx, op.Ref, op.Doc)
		return WriteResult{Ver: v, Err: err}
	case OpPutMeta:
		if err := s.PutMeta(ctx, *op.Meta); err != nil {
			return WriteResult{Err: err}
		}
		m, err := s.GetMeta(ctx, op.Meta.TxnID)
		return WriteResult{Ver: m.Ver, Err: err}
	case OpFence:
		return WriteResult{}
	}
	return WriteResult{Err: errors.New("store: unknown op kind")}
}
