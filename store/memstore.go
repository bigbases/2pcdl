package store

import (
	"context"
	"encoding/json"
	"sync"
)

// MemStore is an in-memory Store used by tests and the demo. It honors the
// Store contract (synchronous acks, conditional writes) and additionally
// records the global order of durable operations so tests can assert the
// write-ordering invariant of the protocol. An optional FailPut hook injects
// engine failures for rollback and recovery tests.
type MemStore struct {
	mu      sync.Mutex
	docs    map[string]memDoc
	meta    map[string]TxnMeta
	metaVer map[string]Version
	seq     int64

	// Journal records one entry per acknowledged mutation, e.g.
	// "meta:txn1:PREPARED" or "doc:put:orders/1".
	Journal []string

	// FailPut, when non-nil, is consulted before every document write; a
	// true return makes the write fail with the given error, simulating an
	// engine-side failure mid-transaction.
	FailPut func(ref DocRef) error
}

type memDoc struct {
	doc Doc
	ver Version
}

// NewMemStore returns an empty in-memory store.
func NewMemStore() *MemStore {
	return &MemStore{
		docs:    map[string]memDoc{},
		meta:    map[string]TxnMeta{},
		metaVer: map[string]Version{},
	}
}

func deepCopy(d Doc) Doc {
	if d == nil {
		return nil
	}
	b, _ := json.Marshal(d)
	var out Doc
	_ = json.Unmarshal(b, &out)
	return out
}

func (m *MemStore) log(entry string) { m.Journal = append(m.Journal, entry) }

func (m *MemStore) GetDoc(_ context.Context, ref DocRef) (Doc, Version, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.docs[ref.Key()]
	if !ok {
		return nil, Version{}, nil
	}
	return deepCopy(d.doc), d.ver, nil
}

func (m *MemStore) put(ref DocRef, doc Doc) Version {
	m.seq++
	v := Version{SeqNo: m.seq, PrimaryTerm: 1}
	m.docs[ref.Key()] = memDoc{doc: deepCopy(doc), ver: v}
	m.log("doc:put:" + ref.Key())
	return v
}

func (m *MemStore) PutDoc(_ context.Context, ref DocRef, doc Doc) (Version, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FailPut != nil {
		if err := m.FailPut(ref); err != nil {
			return Version{}, err
		}
	}
	return m.put(ref, doc), nil
}

func (m *MemStore) PutDocIf(_ context.Context, ref DocRef, doc Doc, v Version) (Version, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FailPut != nil {
		if err := m.FailPut(ref); err != nil {
			return Version{}, err
		}
	}
	cur, exists := m.docs[ref.Key()]
	if v.Exists() != exists || (exists && cur.ver != v) {
		return Version{}, ErrVersionConflict
	}
	return m.put(ref, doc), nil
}

func (m *MemStore) DeleteDoc(_ context.Context, ref DocRef) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.docs, ref.Key())
	m.log("doc:delete:" + ref.Key())
	return nil
}

func (m *MemStore) DeleteDocIf(_ context.Context, ref DocRef, v Version) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, exists := m.docs[ref.Key()]
	if !exists || cur.ver != v {
		return ErrVersionConflict
	}
	delete(m.docs, ref.Key())
	m.log("doc:delete:" + ref.Key())
	return nil
}

func (m *MemStore) putMeta(meta TxnMeta) Version {
	m.seq++
	v := Version{SeqNo: m.seq, PrimaryTerm: 1}
	meta.Ver = Version{}
	m.meta[meta.TxnID] = meta
	m.metaVer[meta.TxnID] = v
	m.log("meta:" + meta.TxnID + ":" + string(meta.State))
	return v
}

func (m *MemStore) PutMeta(_ context.Context, meta TxnMeta) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putMeta(meta)
	return nil
}

func (m *MemStore) PutMetaIf(_ context.Context, meta TxnMeta, v Version) (Version, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, exists := m.metaVer[meta.TxnID]
	if v.Exists() != exists || (exists && cur != v) {
		return Version{}, ErrVersionConflict
	}
	return m.putMeta(meta), nil
}

func (m *MemStore) GetMeta(_ context.Context, txnID string) (TxnMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	meta, ok := m.meta[txnID]
	if !ok {
		return TxnMeta{}, ErrNotFound
	}
	meta.Ver = m.metaVer[txnID]
	return meta, nil
}

func (m *MemStore) ListMeta(_ context.Context) ([]TxnMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]TxnMeta, 0, len(m.meta))
	for id, meta := range m.meta {
		meta.Ver = m.metaVer[id]
		out = append(out, meta)
	}
	return out, nil
}

func (m *MemStore) DeleteMeta(_ context.Context, txnID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.meta, txnID)
	delete(m.metaVer, txnID)
	m.log("meta:" + txnID + ":deleted")
	return nil
}

var _ Store = (*MemStore)(nil)

// Search scans the index for documents matching pred (MemStore implements
// the Searcher capability by linear scan).
func (m *MemStore) Search(_ context.Context, pred Predicate) ([]SearchHit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []SearchHit
	prefix := pred.Index + "/"
	for key, d := range m.docs {
		if len(key) > len(prefix) && key[:len(prefix)] == prefix {
			if pred.Matches(pred.Index, d.doc) {
				out = append(out, SearchHit{Ref: DocRef{Index: pred.Index, ID: key[len(prefix):]}, Doc: deepCopy(d.doc)})
			}
		}
	}
	return out, nil
}
