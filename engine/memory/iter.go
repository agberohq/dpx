package memory

import (
	"container/heap"
	"strings"

	"github.com/tidwall/btree"
)

// internalPrefix marks DPX's own bookkeeping keys, which iteration skips;
// internalEnd is the first key after every internal key.
const (
	internalPrefix = "__dpx:"
	internalEnd    = "__dpx;"
)

// pairSource yields visible pairs in ascending key order. ok is false once
// the range is exhausted.
type pairSource func() (key, value []byte, ok bool)

// pairIter is the iterator every memory engine returns. It pulls pairs from
// its source only as the caller advances, so a scan that stops after limit
// pairs reads about limit pairs, not the whole range. Pairs already returned
// are kept so Prev can step back over them.
//
// Keys and values are the engine's own immutable slices; callers copy what
// they keep, as engine.Iterator documents.
type pairIter struct {
	source pairSource
	pairs  [][2][]byte
	pos    int
	done   bool
}

func newPairIter(source pairSource) *pairIter {
	return &pairIter{source: source, pos: -1}
}

// pull appends the source's next pair, reporting whether there was one.
func (it *pairIter) pull() bool {
	if it.done {
		return false
	}
	key, value, ok := it.source()
	if !ok {
		it.done = true
		return false
	}
	it.pairs = append(it.pairs, [2][]byte{key, value})
	return true
}

func (it *pairIter) First() bool {
	it.pos = 0
	if len(it.pairs) == 0 {
		it.pull()
	}
	return it.Valid()
}

func (it *pairIter) Next() bool {
	if it.pos < len(it.pairs) {
		it.pos++
	}
	if it.pos == len(it.pairs) {
		it.pull()
	}
	return it.Valid()
}

func (it *pairIter) Prev() bool {
	if it.pos <= 0 {
		it.pos = -1
		return false
	}
	it.pos--
	return true
}

func (it *pairIter) Valid() bool { return it.pos >= 0 && it.pos < len(it.pairs) }

func (it *pairIter) Key() []byte {
	if !it.Valid() {
		return nil
	}
	return it.pairs[it.pos][0]
}

func (it *pairIter) Value() []byte {
	if !it.Valid() {
		return nil
	}
	return it.pairs[it.pos][1]
}

func (it *pairIter) Error() error { return nil }

func (it *pairIter) Close() error { return nil }

// mergeSources merges sources whose key sets are disjoint (the shards of one
// engine) into one source in the same direction.
func mergeSources(sources []pairSource, reverse bool) pairSource {
	if len(sources) == 1 {
		return sources[0]
	}
	h := &pairHeap{reverse: reverse}
	for i, src := range sources {
		if key, value, ok := src(); ok {
			h.heads = append(h.heads, headPair{key: key, value: value, src: i})
		}
	}
	heap.Init(h)
	return func() ([]byte, []byte, bool) {
		if h.Len() == 0 {
			return nil, nil, false
		}
		top := h.heads[0]
		if key, value, ok := sources[top.src](); ok {
			h.heads[0] = headPair{key: key, value: value, src: top.src}
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
		return top.key, top.value, true
	}
}

type headPair struct {
	key, value []byte
	src        int
}

// pairHeap orders the sources' current pairs: smallest key on top, or
// greatest when reverse.
type pairHeap struct {
	heads   []headPair
	reverse bool
}

func (h *pairHeap) Len() int { return len(h.heads) }
func (h *pairHeap) Less(i, j int) bool {
	if h.reverse {
		return string(h.heads[i].key) > string(h.heads[j].key)
	}
	return string(h.heads[i].key) < string(h.heads[j].key)
}
func (h *pairHeap) Swap(i, j int) { h.heads[i], h.heads[j] = h.heads[j], h.heads[i] }
func (h *pairHeap) Push(x any)    { h.heads = append(h.heads, x.(headPair)) }
func (h *pairHeap) Pop() any {
	last := h.heads[len(h.heads)-1]
	h.heads = h.heads[:len(h.heads)-1]
	return last
}

// chunkMax caps how many keys one pass of a chunked walk visits. A walk
// starts at one key and doubles, so a short scan holds the store's read lock
// only briefly and a long one amortises the locking.
const chunkMax = 64

// walkFunc visits keys in order under whatever lock the store needs: from
// from upwards (>= from), or when reverse from from downwards (<= from, or
// from the greatest key when top). It calls fn with each key and its value
// visible to the scan (visible is false when the key has no visible
// version); fn returns false to end the pass, and the lock is released when
// walk returns.
type walkFunc func(from string, top, reverse bool, fn func(key string, value []byte, visible bool) bool)

// scanRange is the bounds and direction of one scan. An empty end has no
// upper bound.
type scanRange struct {
	start, end string
	raw        bool // include internal keys
	reverse    bool // greatest key first
}

// chunkedSource walks a range in passes, holding the store's lock only
// during a pass and resuming after the last key it visited. A scan left open
// therefore never blocks writers, and one that stops early reads only what
// it returned.
func chunkedSource(walk walkFunc, r scanRange) pairSource {
	var buf [][2][]byte
	cursor, inclusive := r.start, true
	top := false
	if r.reverse {
		// end is exclusive; with no end the walk starts at the greatest key.
		cursor, inclusive, top = r.end, false, r.end == ""
	}
	exhausted, chunk := false, 1
	inRange := func(key string) bool {
		if r.reverse {
			return key >= r.start
		}
		return r.end == "" || key < r.end
	}
	fetch := func() {
		buf = buf[:0]
		visited, more := 0, false
		walk(cursor, top, r.reverse, func(key string, value []byte, visible bool) bool {
			if !inclusive && key == cursor {
				return true
			}
			if !inRange(key) {
				return false
			}
			if !r.raw && strings.HasPrefix(key, internalPrefix) {
				// Resume past every internal key in the next pass.
				if r.reverse {
					cursor, inclusive = internalPrefix, false
				} else {
					cursor, inclusive = internalEnd, true
				}
				top, more = false, true
				return false
			}
			cursor, inclusive, top = key, false, false
			visited++
			if visible {
				buf = append(buf, [2][]byte{[]byte(key), value})
			}
			if visited >= chunk {
				more = true
				return false
			}
			return true
		})
		exhausted = !more
		chunk = min(chunk*2, chunkMax)
	}
	return func() ([]byte, []byte, bool) {
		for len(buf) == 0 {
			if exhausted {
				return nil, nil, false
			}
			fetch()
		}
		pair := buf[0]
		buf = buf[1:]
		return pair[0], pair[1], true
	}
}

// treeWalk walks a copy-on-write tree. A snapshot's tree is never modified,
// so passes resumed between writes see the same data.
func treeWalk(tree *btree.BTreeG[item]) walkFunc {
	return func(from string, top, reverse bool, fn func(string, []byte, bool) bool) {
		visit := func(it item) bool { return fn(it.key, it.value, true) }
		switch {
		case !reverse:
			tree.Ascend(item{key: from}, visit)
		case top:
			tree.Reverse(visit)
		default:
			tree.Descend(item{key: from}, visit)
		}
	}
}

// mvccWalk walks one MVCC shard's live key index under the shard's read
// lock, exposing each key's version visible at seq. Keys written after the
// snapshot have no visible version.
func mvccWalk(st *mvccShard, seq uint64) walkFunc {
	return func(from string, top, reverse bool, fn func(string, []byte, bool) bool) {
		st.mu.RLock()
		defer st.mu.RUnlock()
		visit := func(k string) bool {
			av := st.data[k]
			entries := av.Load()
			if idx := latestVersionAt(av, entries, seq); idx >= 0 && !entries[idx].deleted {
				return fn(k, entries[idx].value, true)
			}
			return fn(k, nil, false)
		}
		switch {
		case !reverse:
			st.keys.Ascend(from, visit)
		case top:
			st.keys.Reverse(visit)
		default:
			st.keys.Descend(from, visit)
		}
	}
}

// treesIter is a lazy iterator over one or more copy-on-write trees.
func treesIter(trees []*btree.BTreeG[item], r scanRange) *pairIter {
	sources := make([]pairSource, len(trees))
	for i, tree := range trees {
		sources[i] = chunkedSource(treeWalk(tree), r)
	}
	return newPairIter(mergeSources(sources, r.reverse))
}

// mvccIter is a lazy iterator over every shard of an MVCC engine at seq.
func mvccIter(shards []*mvccShard, seq uint64, r scanRange) *pairIter {
	sources := make([]pairSource, len(shards))
	for i, st := range shards {
		sources[i] = chunkedSource(mvccWalk(st, seq), r)
	}
	return newPairIter(mergeSources(sources, r.reverse))
}
