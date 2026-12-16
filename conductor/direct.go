package conductor

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/agberohq/dpx/engine"
	"github.com/agberohq/dpx/shared"
	"github.com/olekukonko/hlc"
)

var errDirectClosed = errors.New("dpx/raft: direct proposer closed")

// proposalEntry is one goroutine's submission to the pipeline.
type proposalEntry struct {
	p        *shared.Proposal
	resultCh chan shared.ApplyResult
	accStart time.Time
}

// entryPool recycles proposalEntry objects to reduce GC pressure.
var entryPool = sync.Pool{
	New: func() any {
		return &proposalEntry{
			resultCh: make(chan shared.ApplyResult, 1),
		}
	},
}

// directProposer bypasses HashiCorp Raft for single-node embedded mode.
//
// Pipeline design:
//
//	applierLoop (goroutine 1)      writeLoop (goroutine 2)

//	Phase A: drain submitCh        Phase B: engine.ApplyBatch
//	         conflict detect                notify callers
//	         build engine batch             return pooled slices
//	         send to writeCh  →    receive from writeCh
//
// Phase A owns FSM state (keyEpoch, index) — single-threaded, no locks.
// Phase B owns no shared state — runs concurrently with the next Phase A.
// The writeCh depth of 1 means Phase A blocks only when Phase B is still
// committing, which is the natural backpressure point.
type directProposer struct {
	fsm           *dpxFSM
	closed        atomic.Bool
	index         uint64
	submitCh      chan *proposalEntry
	done          chan struct{}
	wg            sync.WaitGroup
	flushInterval time.Duration // configurable per proposer type
}

const (
	// submitBufSize is the channel buffer. Sized generously so producers
	// never block waiting for the applierLoop to drain.
	submitBufSize = 16384

	// maxBatchSize caps how many entries one phase-A pass may contain.
	maxBatchSize = 2048

	// defaultFlushInterval is used by the non-sharded single proposer.
	// Reduced from 1ms to 250µs to lower latency for the single-shard path.
	// The drain loop still fills batches naturally at high concurrency.
	defaultFlushInterval = 250 * time.Microsecond
)

const maxStackShadow = 64

type shadowEntry struct {
	key   string
	epoch engine.EpochRecord
}

func newDirectProposer(
	eng engine.StorageEngine,
	syncPolicy shared.SyncPolicy,
	w shared.WatchNotifier,
	metrics *shared.Metrics,
	telemetry *shared.Telemetry,
) (*directProposer, error) {
	return newDirectProposerWithInterval(eng, syncPolicy, w, metrics, telemetry, defaultFlushInterval)
}

// newDirectProposerNoLoop creates a directProposer without starting an
// applierLoop goroutine. Used by shardedDirectProposer where ProposeDirect
// calls ApplyOneDirect directly — the loop goroutine would just waste a
// thread sleeping on a ticker that nobody ever triggers via submitCh.
func newDirectProposerNoLoop(
	eng engine.StorageEngine,
	syncPolicy shared.SyncPolicy,
	w shared.WatchNotifier,
	metrics *shared.Metrics,
) (*directProposer, error) {
	clock := hlc.NewClock()
	f := newFSM(eng, syncPolicy, w, metrics, clock)
	f.skipHLC = true
	if _, err := f.open(nil); err != nil {
		return nil, err
	}
	return &directProposer{
		fsm:      f,
		submitCh: make(chan *proposalEntry, 1), // minimal; never drained
		done:     make(chan struct{}),
	}, nil
}

func newDirectProposerWithInterval(
	eng engine.StorageEngine,
	syncPolicy shared.SyncPolicy,
	w shared.WatchNotifier,
	metrics *shared.Metrics,
	telemetry *shared.Telemetry,
	interval time.Duration,
) (*directProposer, error) {
	clock := hlc.NewClock()
	f := newFSM(eng, syncPolicy, w, metrics, clock)
	f.setTelemetry(telemetry)
	f.skipHLC = true
	if _, err := f.open(nil); err != nil {
		return nil, err
	}
	d := &directProposer{
		fsm:           f,
		submitCh:      make(chan *proposalEntry, submitBufSize),
		done:          make(chan struct{}),
		flushInterval: interval,
	}
	// Always use the inline applyBatchDirect path (d.sharded = false).
	// The shardedDirectProposer already provides parallelism by routing each
	// proposal to one of 64 independent directProposers. Adding a phase-A/B
	// pipeline inside each shard's proposer added goroutine coordination cost
	// (128 extra goroutines) without useful overlap — batch size stayed ~43
	// because the writeCh backpressure ate the accumulation window.
	d.wg.Add(1)
	go d.applierLoop()
	return d, nil
}

// ProposeDirect implements shared.DirectProposer.
func (d *directProposer) ProposeDirect(p *shared.Proposal) (shared.ApplyResult, error) {
	if d.closed.Load() {
		return shared.ApplyResult{}, errDirectClosed
	}

	var t0 time.Time
	entry := entryPool.Get().(*proposalEntry)
	// A pooled entry may still hold the result of a request whose caller
	// gave up at shutdown (see the d.done case below). Drop it before
	// submitting, or the wait below would return that stale result before
	// this proposal is applied. Nothing else can write here: the applier
	// sends to an entry only after it was submitted, and pools it after.
	select {
	case <-entry.resultCh:
	default:
	}
	entry.p = p
	if d.fsm.telemetry != nil {
		t0 = time.Now()
		entry.accStart = t0
	}

	select {
	case d.submitCh <- entry:
		if d.fsm.telemetry != nil {
			d.fsm.telemetry.DirectSubmit.Record(time.Since(t0))
		}
	case <-d.done:
		entry.p = nil
		entryPool.Put(entry)
		return shared.ApplyResult{}, errDirectClosed
	}

	select {
	case res := <-entry.resultCh:
		if d.fsm.telemetry != nil {
			d.fsm.telemetry.DirectRoundTrip.Record(time.Since(t0))
		}
		// Do NOT reset entry.p here — applyBatchDirect may still be
		// reading entry.p.Writes for watcher notifications.
		// The entry is returned to the pool by applyBatchDirect after
		// all references are released.
		return res, nil
	case <-d.done:
		// After the send above, the entry belongs to the applier: it may
		// already have received it from submitCh and be applying it right
		// now, so touching entry (entry.p = nil, entryPool.Put) here would
		// race the applier's reads and double-return the entry to the
		// pool. The applier either applies the entry and pools it
		// normally, or — if it exited before receiving it — the entry
		// stays in the channel buffer and is collected by the GC.
		return shared.ApplyResult{}, errDirectClosed
	}
}

// Propose satisfies shared.Proposer — native codec, no reflection.
func (d *directProposer) Propose(data []byte) (shared.ApplyResult, error) {
	if d.closed.Load() {
		return shared.ApplyResult{}, errDirectClosed
	}
	var p shared.Proposal
	if err := p.Unmarshal(data); err != nil {
		return shared.ApplyResult{}, err
	}
	return d.ProposeDirect(&p)
}

func (d *directProposer) Shutdown() error {
	if !d.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(d.done)
	d.wg.Wait()
	return nil
}

// applierLoop — Phase A.
// Owns FSM state exclusively. Drains submitCh, runs conflict detection,
// builds the engine batch, then hands off to writeLoop via writeCh.
func (d *directProposer) applierLoop() {
	defer d.wg.Done()

	batch := make([]*proposalEntry, 0, maxBatchSize)
	ticker := time.NewTicker(d.flushInterval)
	defer ticker.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if d.fsm.telemetry != nil {
			d.fsm.telemetry.DirectAccumulate.Record(time.Since(batch[0].accStart))
		}
		d.applyBatchDirect(batch)
		for i := range batch {
			batch[i] = nil
		}
		batch = batch[:0]
	}

	for {
		select {
		case <-d.done:
			flush()
			return
		case <-ticker.C:
			flush()
		case entry := <-d.submitCh:
			batch = append(batch, entry)
		drain:
			for len(batch) < maxBatchSize {
				select {
				case e := <-d.submitCh:
					batch = append(batch, e)
				default:
					break drain
				}
			}
			if len(batch) >= maxBatchSize {
				flush()
			}
		}
	}
}

// applyBatchDirect is the non-sharded (inline) path.
// It fuses conflict detection, engine batch building, engine commit, and
// result delivery into a single call inside applierLoop — no preparedBatch
// allocation, no sync.Pool get/put, no writeCh send/receive, no goroutine
// wake-up. This is the original v1 applyBatch behaviour, recovered for the
// non-sharded engine where the phase-A/phase-B pipeline buys nothing.
// ApplyOneDirect applies a single proposal synchronously without going
// through the submit channel or applierLoop.
// Used by shardedDirectProposer when direct apply is needed.
func (d *directProposer) ApplyOneDirect(p *shared.Proposal) shared.ApplyResult {
	resultCh := make(chan shared.ApplyResult, 1)
	entry := &proposalEntry{p: p, resultCh: resultCh}
	d.applyBatchDirect([]*proposalEntry{entry})
	return <-resultCh
}

func (d *directProposer) applyBatchDirect(entries []*proposalEntry) {
	engBatch := d.fsm.engine.NewBatch()
	results := make([]shared.ApplyResult, len(entries))
	hasWrite := false

	if len(entries) <= maxStackShadow {
		var stackShadow [maxStackShadow]shadowEntry
		shadowLen := 0

		for i, entry := range entries {
			d.index++
			idx := d.index
			if !d.fsm.skipHLC && !entry.p.TimestampIsZero() {
				d.fsm.clock.Observe(hlc.Timestamp{
					Wall:    entry.p.TimestampWall,
					Counter: entry.p.TimestampCounter,
				})
			}

			conflict := false
			for _, re := range entry.p.ReadSet {
				k := unsafe.String(unsafe.SliceData(re.Key), len(re.Key))
				if c := d.fsm.state.keyEpoch[k]; c.Epoch > re.Epoch {
					if !(c.IsCredit && re.IsDebit) {
						conflict = true
						break
					}
				}
				for j := 0; j < shadowLen; j++ {
					if stackShadow[j].key == k {
						if !(stackShadow[j].epoch.IsCredit && re.IsDebit) {
							conflict = true
						}
						break
					}
				}
			}
			if conflict {
				if d.fsm.metrics != nil {
					d.fsm.metrics.ConflictTotal.Add(1)
				}
				results[i] = shared.ApplyResult{Conflict: true}
				continue
			}

			vkBuf := d.fsm.vkBufPool.Get().([]byte)
			var epochBuf [9]byte
			var appliedBuf [8]byte

			for _, w := range entry.p.Writes {
				isCredit := w.Op == shared.OpCredit
				switch w.Op {
				case shared.OpSet, shared.OpSetAppend:
					engBatch.Set(w.Key, w.Value)
				case shared.OpDelete:
					engBatch.Delete(w.Key)
				case shared.OpCredit, shared.OpDebit:
					engBatch.Merge(w.Key, w.Value)
				}
				er := engine.EpochRecord{Epoch: idx, IsCredit: isCredit}
				if w.Op != shared.OpSetAppend {
					engBatch.Set(versionKey(vkBuf, w.Key), encodeEpochRecord(er, epochBuf[:]))
				}
				if shadowLen < maxStackShadow {
					stackShadow[shadowLen] = shadowEntry{
						key:   unsafe.String(unsafe.SliceData(w.Key), len(w.Key)),
						epoch: er,
					}
					shadowLen++
				}
				d.fsm.state.keyEpoch[string(w.Key)] = er
			}
			engBatch.Set(appliedKey, encodeUint64(idx, appliedBuf[:]))
			d.fsm.vkBufPool.Put(vkBuf)
			hasWrite = true
			results[i] = shared.ApplyResult{}
		}
	} else {
		shadow := d.fsm.pool.Get().(map[string]engine.EpochRecord)
		defer func() {
			clear(shadow)
			d.fsm.pool.Put(shadow)
		}()
		for i, entry := range entries {
			d.index++
			idx := d.index
			if !d.fsm.skipHLC && !entry.p.TimestampIsZero() {
				d.fsm.clock.Observe(hlc.Timestamp{
					Wall:    entry.p.TimestampWall,
					Counter: entry.p.TimestampCounter,
				})
			}
			if d.fsm.detectConflict(entry.p, shadow) {
				if d.fsm.metrics != nil {
					d.fsm.metrics.ConflictTotal.Add(1)
				}
				results[i] = shared.ApplyResult{Conflict: true}
				continue
			}
			if err := d.fsm.applyProposalToBatch(idx, entry.p, shadow, engBatch); err != nil {
				results[i] = shared.ApplyResult{Err: err}
				continue
			}
			hasWrite = true
			results[i] = shared.ApplyResult{}
		}
	}

	if hasWrite {
		wo := engine.WriteOptions{Sync: d.fsm.syncPolicy == shared.SyncFull}
		t0 := time.Now()
		if err := d.fsm.engine.ApplyBatch(engBatch, wo); err != nil {
			for i := range results {
				if results[i].Err == nil && !results[i].Conflict {
					results[i] = shared.ApplyResult{Err: err}
				}
			}
		} else {
			if d.fsm.telemetry != nil {
				d.fsm.telemetry.EngineApply.Record(time.Since(t0))
			}
			d.fsm.applied.Store(d.index)
			if d.fsm.syncPolicy == shared.SyncBatch {
				d.fsm.engine.Sync()
			}
		}
	}

	d.deliverResults(entries, results)
}

// deliverResults notifies watchers and wakes the waiting callers.
func (d *directProposer) deliverResults(entries []*proposalEntry, results []shared.ApplyResult) {
	for i, entry := range entries {
		if results[i].Err == nil && !results[i].Conflict && d.fsm.watchers != nil {
			d.fsm.watchers.NotifyBatch(entry.p.Writes, d.fsm.metrics)
		}
		// ProposeDirect drains a reused entry before submitting it, so the
		// channel should be empty here. Drain anyway: a blocked send would
		// stall the applier and with it the whole node.
		select {
		case <-entry.resultCh:
		default:
		}
		entry.resultCh <- results[i]
		// Return entry to pool AFTER all references to entry.p are released.
		// ProposeDirect waits on entry.resultCh, so it won't reuse the entry
		// until this send completes. Then we reset and pool it.
		entry.p = nil
		entry.accStart = time.Time{}
		entryPool.Put(entry)
	}
}
