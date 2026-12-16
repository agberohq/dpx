package conductor

import (
	"fmt"
	"sync"
	"testing"
	"time"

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

// Proposal entries are pooled across every node in the process. A node shut
// down with writes in flight must not leave results behind for another node's
// callers, and concurrent callers must each get their own result: every
// acknowledged write is visible as soon as Propose returns, and no caller
// waits forever for a result someone else took.
func TestNode_ProposeReturnsOwnResult(t *testing.T) {
	abandonInFlight(t)

	eng := memory.New()
	node, err := Open(shared.Config{NodeID: "node2", Engine: eng}, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer node.Shutdown()

	const writers, perWriter = 32, 300
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				key := []byte(fmt.Sprintf("w%02d-%04d", w, i))
				p := &shared.Proposal{Writes: []shared.WriteEntry{{Op: shared.OpSet, Key: key, Value: key}}}
				if _, err := node.Propose(p.Marshal()); err != nil {
					errs <- fmt.Errorf("propose %s: %w", key, err)
					return
				}
				if val, err := eng.Get(key); err != nil || string(val) != string(key) {
					errs <- fmt.Errorf("%s acknowledged before it was applied: %q, %v", key, val, err)
					return
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("a caller is still waiting for its result")
	}
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// abandonInFlight shuts a node down while writers are mid-proposal, so some
// callers give up on entries the applier still holds.
func abandonInFlight(t *testing.T) {
	t.Helper()
	eng := memory.New()
	node, err := Open(shared.Config{NodeID: "node1", Engine: eng}, eng, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				key := []byte(fmt.Sprintf("a%02d-%04d", w, i))
				p := &shared.Proposal{Writes: []shared.WriteEntry{{Op: shared.OpSet, Key: key, Value: key}}}
				if _, err := node.Propose(p.Marshal()); err != nil {
					return
				}
			}
		}()
	}
	time.Sleep(2 * time.Millisecond)
	_ = node.Shutdown()
	wg.Wait()
}
