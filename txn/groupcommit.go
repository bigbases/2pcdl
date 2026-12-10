package txn

import (
	"context"
	"sync/atomic"

	"github.com/bigbases/2pcdl/store"
)

// committer merges the engine writes of concurrent transactions. A wave is
// the list of writes one transaction issues at one step (record create,
// document writes, record delete, restores). Each flusher takes the first
// pending wave, adds every other wave already waiting, up to maxOps
// writes, and sends them as one Batcher.Apply. There is no timer: a lone
// wave is sent at once, so a single client waits for nothing, and waves
// accumulate only while a flusher is busy. The waves of one transaction
// are sequential, because the transaction waits for each acknowledgment
// before it issues its next wave.
type committer struct {
	b      store.Batcher
	reqs   chan *wave
	maxOps int

	// Requests and Waves count engine requests and waves (the mean batch
	// size is Waves/Requests).
	Requests atomic.Int64
	Waves    atomic.Int64
}

type wave struct {
	ops  []store.WriteOp
	res  []store.WriteResult
	err  error
	done chan struct{}
}

func newCommitter(b store.Batcher, flushers, maxOps int) *committer {
	c := &committer{b: b, reqs: make(chan *wave, 4096), maxOps: maxOps}
	for i := 0; i < flushers; i++ {
		go c.flush()
	}
	return c
}

// Apply submits one wave and waits for its results. If ctx ends first it
// returns ctx.Err(): the wave may still be applied, so the outcome is
// unknown to the caller.
func (c *committer) Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error) {
	w := &wave{ops: ops, done: make(chan struct{})}
	select {
	case c.reqs <- w:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-w.done:
		return w.res, w.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *committer) flush() {
	for w := range c.reqs {
		batch := []*wave{w}
		n := len(w.ops)
	drain:
		for n < c.maxOps {
			select {
			case x := <-c.reqs:
				batch = append(batch, x)
				n += len(x.ops)
			default:
				break drain
			}
		}
		ops := make([]store.WriteOp, 0, n)
		for _, x := range batch {
			ops = append(ops, x.ops...)
		}
		c.Requests.Add(1)
		c.Waves.Add(int64(len(batch)))
		// The request runs to completion regardless of the submitters:
		// a submitter that gave up treats its outcome as unknown.
		res, err := c.b.Apply(context.Background(), ops)
		off := 0
		for _, x := range batch {
			if err != nil {
				x.err = err
			} else {
				x.res = res[off : off+len(x.ops)]
			}
			off += len(x.ops)
			close(x.done)
		}
	}
}

// GroupCommitter merges the writes of concurrent callers the way the
// manager's group commit does. The harness uses it to give the Unprotected
// baseline the same request merging.
type GroupCommitter interface {
	Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error)
}

// NewGroupCommitter returns a group committer over b.
func NewGroupCommitter(b store.Batcher, flushers, maxOps int) GroupCommitter {
	return newCommitter(b, flushers, maxOps)
}
