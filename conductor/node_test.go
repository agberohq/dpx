package conductor

import (
	"fmt"
	"testing"

	"github.com/agberohq/dpx/engine/memory"
	"github.com/agberohq/dpx/shared"
)

func TestNode_SingleNode_Propose(t *testing.T) {
	eng := memory.New()
	cfg := shared.Config{
		NodeID: "node1",
		Engine: eng,
	}

	node, err := Open(cfg, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer node.Shutdown()

	p := &shared.Proposal{
		Writes: []shared.WriteEntry{
			{Op: shared.OpSet, Key: []byte("hello"), Value: []byte("world")},
		},
	}
	data := p.Marshal()

	result, err := node.Propose(data)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if result != (shared.ApplyResult{}) {
		t.Errorf("unexpected result: %+v", result)
	}

	val, err := eng.Get([]byte("hello"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(val) != "world" {
		t.Errorf("Get = %q, want %q", val, "world")
	}
}

// TestNode_LeaderPropose verifies that a single-node embedded open succeeds
// and immediately accepts proposals (no election wait needed — directProposer).
func TestNode_LeaderPropose(t *testing.T) {
	eng := memory.New()
	cfg := shared.Config{
		NodeID: "node1",
		Engine: eng,
	}

	proposer, err := Open(cfg, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer proposer.Shutdown()

	// directProposer accepts proposals immediately — no leader election needed.
	p := &shared.Proposal{
		Writes: []shared.WriteEntry{
			{Op: shared.OpSet, Key: []byte("probe"), Value: []byte("ok")},
		},
	}
	data := p.Marshal()
	_, err = proposer.Propose(data)
	if err != nil {
		t.Errorf("Propose on embedded node: %v", err)
	}
}

func TestNode_Shutdown(t *testing.T) {
	eng := memory.New()
	cfg := shared.Config{
		NodeID: "node1",
		Engine: eng,
	}

	node, err := Open(cfg, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := node.Shutdown(); err != nil {
		t.Errorf("Shutdown: %v", err)
	}

	err = node.Shutdown()
	if err != nil {
		t.Logf("second Shutdown returned: %v (expected)", err)
	}
}

func TestNode_ConcurrentProposals(t *testing.T) {
	eng := memory.New()
	cfg := shared.Config{
		NodeID: "node1",
		Engine: eng,
	}

	node, err := Open(cfg, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer node.Shutdown()

	const goroutines = 10
	errs := make(chan error, goroutines)

	for i := 0; i < goroutines; i++ {
		go func(id int) {
			p := &shared.Proposal{
				Writes: []shared.WriteEntry{
					{Op: shared.OpSet, Key: []byte{byte('a' + id)}, Value: []byte{byte(id)}},
				},
			}
			data := p.Marshal()
			_, err := node.Propose(data)
			errs <- err
		}(i)
	}

	for i := 0; i < goroutines; i++ {
		if err := <-errs; err != nil {
			t.Errorf("concurrent proposal %d: %v", i, err)
		}
	}

	for i := 0; i < goroutines; i++ {
		val, err := eng.Get([]byte{byte('a' + i)})
		if err != nil {
			t.Errorf("key %c missing: %v", 'a'+i, err)
		} else if len(val) != 1 || val[0] != byte(i) {
			t.Errorf("key %c: got %v, want %d", 'a'+i, val, i)
		}
	}
}

func TestNode_AppliedIndex(t *testing.T) {
	eng := memory.New()
	cfg := shared.Config{
		NodeID: "node1",
		Engine: eng,
	}

	node, err := Open(cfg, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer node.Shutdown()

	for i := 0; i < 5; i++ {
		p := &shared.Proposal{
			Writes: []shared.WriteEntry{
				{Op: shared.OpSet, Key: []byte{byte('a' + i)}, Value: []byte{1}},
			},
		}
		data := p.Marshal()
		node.Propose(data)
	}

	seq := eng.CurrentSequence()
	if seq < 5 {
		t.Errorf("CurrentSequence = %d, want >= 5", seq)
	}
}

// An entry abandoned by a shutdown returns to the shared pool with its result
// still buffered. A later proposal that takes it must wait for its own result:
// reading the stale one acknowledges the write before it is applied.
func TestNode_ReusedEntryDoesNotReturnStaleResult(t *testing.T) {
	eng := memory.New()
	node, err := Open(shared.Config{NodeID: "node1", Engine: eng}, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer node.Shutdown()

	const n = 64
	for range n {
		abandoned := &proposalEntry{resultCh: make(chan shared.ApplyResult, 1)}
		abandoned.resultCh <- shared.ApplyResult{Conflict: true}
		entryPool.Put(abandoned)
	}
	for i := range n {
		key := []byte(fmt.Sprintf("key-%d", i))
		p := &shared.Proposal{Writes: []shared.WriteEntry{{Op: shared.OpSet, Key: key, Value: []byte("v")}}}
		result, err := node.Propose(p.Marshal())
		if err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
		if result.Conflict {
			t.Fatalf("proposal %d returned a stale result", i)
		}
		if val, err := eng.Get(key); err != nil || string(val) != "v" {
			t.Fatalf("proposal %d was acknowledged before its write applied: %q, %v", i, val, err)
		}
	}
}
