// Package store defines the engine-independent storage abstraction of 2PCDL.
// Per-engine adapters implement Store and Batcher (Section 4.1 and Section 5
// of the paper); only the adapter changes for a new target engine.
package store

import (
	"context"
	"errors"
	"time"
)

// Doc is a schemaless document body.
type Doc map[string]any

// Version identifies a concrete revision of a stored document. For
// Elasticsearch it maps to (seq_no, primary_term); other engines map their
// own versioning primitives. The zero value means "document did not exist".
type Version struct {
	SeqNo       int64
	PrimaryTerm int64
}

// Exists reports whether the version denotes an existing revision.
func (v Version) Exists() bool { return v.PrimaryTerm != 0 }

// ErrVersionConflict is returned by conditional writes when the document has
// changed since the observed version (requirement R3 of the paper: the
// primitive that makes recovery replay idempotent and fenced).
var ErrVersionConflict = errors.New("store: version conflict")

// ErrNotFound is returned when a requested document does not exist.
var ErrNotFound = errors.New("store: not found")

// TxnState is the durable state of a transaction record. A transaction
// whose record is missing has finished (or never started).
type TxnState string

const (
	// StatePrepared: locks are held and both images are stored; document
	// writes may have been issued. Recovery redoes the after-images.
	StatePrepared TxnState = "PREPARED"
	// StateRollingBack: the before-images are being restored.
	StateRollingBack TxnState = "ROLLING-BACK"
	// StateAborted: a tombstone left by a transaction whose record
	// creation failed with an unknown outcome. It holds no locks and wrote
	// no document; it exists so that a delayed create of the same record
	// fails instead of reviving it. The watchdog deletes it after a grace
	// period, and recovery deletes it at once.
	StateAborted TxnState = "ABORTED"
)

// DocRef addresses one document in the target engine.
type DocRef struct {
	Index string `json:"index"`
	ID    string `json:"id"`
}

// Key returns a stable map key for the reference (requirement R4).
func (r DocRef) Key() string { return r.Index + "/" + r.ID }

// TxnMeta is the in-engine WAL transaction record (Section 4.3 of the paper).
// original_doc and updated_doc are whole-document images keyed by DocRef.Key();
// a nil image in OriginalDoc means the document did not exist before the
// transaction (CREATE), and a nil image in UpdatedDoc means the transaction
// deletes it.
type TxnMeta struct {
	TxnID       string         `json:"txn_id"`
	CreatedAt   time.Time      `json:"created_at"`
	UpdatedAt   time.Time      `json:"updated_at"`
	State       TxnState       `json:"state"`
	Targets     []DocRef       `json:"targets"`
	OriginalDoc map[string]Doc `json:"original_doc"`
	UpdatedDoc  map[string]Doc `json:"updated_doc"`

	// Ver is the engine version of the metadata record itself, filled by
	// GetMeta/ListMeta and by PutMetaIf. It is not part of the persisted
	// record. Every state transition is conditional on it, so whoever
	// takes a transaction over (watchdog, recovery) invalidates the
	// previous holder's next transition: the fence against late writes of
	// a timed-out executor.
	Ver Version `json:"-"`
}

// Store is the engine-facing interface used by the transaction manager.
//
// Contract required by the correctness argument of the paper (Section 4.6):
//   - Every method returns only after the engine has acknowledged the
//     operation (synchronous, ack-before-return). The transaction manager
//     relies on this to keep the durable metadata state ahead of document
//     mutations (the write-ordering invariant of Section 4.4).
//   - PutDocIf implements a versioned conditional write (R3).
//   - PutMeta/DeleteMeta must be durable per the engine's durability level
//     (R2).
type Store interface {
	// GetDoc returns the current document and its version.
	// A missing document yields (nil, zero Version, nil): absence is a
	// normal protocol outcome (CREATE targets), not an error.
	GetDoc(ctx context.Context, ref DocRef) (Doc, Version, error)

	// PutDoc writes the whole document unconditionally.
	PutDoc(ctx context.Context, ref DocRef, doc Doc) (Version, error)

	// PutDocIf writes the whole document only if the stored version still
	// matches v; otherwise it returns ErrVersionConflict. Passing a zero
	// Version asserts the document must not exist (create-only).
	PutDocIf(ctx context.Context, ref DocRef, doc Doc, v Version) (Version, error)

	// DeleteDoc removes the document. Deleting an absent document is a
	// no-op (idempotent), so recovery replay is safe.
	DeleteDoc(ctx context.Context, ref DocRef) error

	// DeleteDocIf removes the document only if the stored version still
	// matches v; otherwise (including absence) it returns
	// ErrVersionConflict.
	DeleteDocIf(ctx context.Context, ref DocRef, v Version) error

	// PutMeta creates or fully replaces the metadata record of a
	// transaction in the metadata index.
	PutMeta(ctx context.Context, meta TxnMeta) error

	// PutMetaIf replaces the metadata record only if its stored version
	// still matches v (zero v: create-only) and returns the new version;
	// otherwise, including when the record was deleted, it returns
	// ErrVersionConflict.
	PutMetaIf(ctx context.Context, meta TxnMeta, v Version) (Version, error)

	// GetMeta fetches one transaction's metadata; ErrNotFound if absent.
	GetMeta(ctx context.Context, txnID string) (TxnMeta, error)

	// ListMeta returns every persisted transaction record (finished
	// transactions have theirs deleted, so this is exactly the unfinished
	// set). It must return all records, however many.
	ListMeta(ctx context.Context) ([]TxnMeta, error)

	// DeleteMeta removes a transaction's metadata. Idempotent.
	DeleteMeta(ctx context.Context, txnID string) error
}

// MetaCompactor is an optional capability implemented by stores whose deleted
// transaction records leave tombstone rows (ClickHouse). CompactMeta removes
// all rows of finished transactions whose deletion row is older than
// olderThan (bounded request delay T_ttl).
type MetaCompactor interface {
	CompactMeta(ctx context.Context, olderThan time.Duration, syncMode int) (int64, error)
}
