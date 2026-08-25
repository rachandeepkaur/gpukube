package scheduler

import (
	"testing"
	"time"

	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/queue"
)

// TestHeartbeatPreservesPlacementState guards against a regression where
// re-registering a worker (which is what the C++ agent's heartbeat does)
// wiped out CurrentJobIDs and the scheduler's reserved-memory accounting,
// replacing it with the agent's live nvidia-smi reading.
func TestHeartbeatPreservesPlacementState(t *testing.T) {
	s := NewScheduler(FIFOPolicy{}, func(*queue.Job, *queue.Worker) error { return nil })

	s.RegisterWorker(&queue.Worker{
		ID: "w1", Address: "10.0.0.1:9001",
		GPUCount: 1, GPUMemTotalMB: 16_000, GPUMemUsedMB: 0,
	})

	// Simulate a placement reserving memory and tracking the job, as tick()
	// would do outside the lock we don't have direct access to here.
	s.mu.Lock()
	w := s.workers["w1"]
	w.GPUMemUsedMB += 4_000
	w.CurrentJobIDs = append(w.CurrentJobIDs, "job-1")
	s.mu.Unlock()

	// A heartbeat arrives reporting only identity/capacity, with a stale
	// (lower) memory-used figure and no knowledge of job-1.
	s.RegisterWorker(&queue.Worker{
		ID: "w1", Address: "10.0.0.1:9001",
		GPUCount: 1, GPUMemTotalMB: 16_000, GPUMemUsedMB: 0,
	})

	s.mu.Lock()
	defer s.mu.Unlock()
	got := s.workers["w1"]
	if got.GPUMemUsedMB != 4_000 {
		t.Fatalf("expected reserved memory to survive heartbeat, got GPUMemUsedMB=%d", got.GPUMemUsedMB)
	}
	if len(got.CurrentJobIDs) != 1 || got.CurrentJobIDs[0] != "job-1" {
		t.Fatalf("expected CurrentJobIDs to survive heartbeat, got %v", got.CurrentJobIDs)
	}
}

// TestMarkFinishedRemovesJobFromWorker ensures a completed job's ID doesn't
// linger in the worker's CurrentJobIDs forever now that heartbeats no
// longer clear it implicitly.
func TestMarkFinishedRemovesJobFromWorker(t *testing.T) {
	s := NewScheduler(FIFOPolicy{}, func(*queue.Job, *queue.Worker) error { return nil })
	s.RegisterWorker(&queue.Worker{ID: "w1", GPUCount: 1, GPUMemTotalMB: 16_000})

	s.mu.Lock()
	job := &queue.Job{ID: "job-1", WorkerID: "w1", Resources: queue.ResourceRequest{GPUMemMB: 4_000}}
	s.jobs["job-1"] = job
	w := s.workers["w1"]
	w.GPUMemUsedMB = 4_000
	w.CurrentJobIDs = []string{"job-1"}
	s.mu.Unlock()

	s.MarkFinished("job-1", 0)

	s.mu.Lock()
	defer s.mu.Unlock()
	got := s.workers["w1"]
	if len(got.CurrentJobIDs) != 0 {
		t.Fatalf("expected CurrentJobIDs to be empty after MarkFinished, got %v", got.CurrentJobIDs)
	}
	if got.GPUMemUsedMB != 0 {
		t.Fatalf("expected GPUMemUsedMB to be freed, got %d", got.GPUMemUsedMB)
	}
}

// TestTickReapsStaleState guards against unbounded growth of the in-memory
// job/worker maps: a long-finished job and a long-dead worker should both
// be pruned on the next scheduling tick.
func TestTickReapsStaleState(t *testing.T) {
	s := NewScheduler(FIFOPolicy{}, func(*queue.Job, *queue.Worker) error { return nil })
	s.SetJobRetention(time.Millisecond)
	s.workerRetention = time.Millisecond

	longAgo := time.Now().UTC().Add(-time.Hour)
	s.mu.Lock()
	s.jobs["old"] = &queue.Job{ID: "old", State: queue.StateDone, FinishedAt: &longAgo}
	s.jobs["pending"] = &queue.Job{ID: "pending", State: queue.StatePending, SubmittedAt: time.Now().UTC()}
	s.workers["dead"] = &queue.Worker{ID: "dead", LastHeartbeat: longAgo}
	s.mu.Unlock()

	time.Sleep(2 * time.Millisecond)
	s.tick()

	if s.GetJob("old") != nil {
		t.Fatal("expected long-finished job to be reaped")
	}
	if s.GetJob("pending") == nil {
		t.Fatal("expected pending job to survive the tick")
	}
	s.mu.Lock()
	_, deadStillPresent := s.workers["dead"]
	s.mu.Unlock()
	if deadStillPresent {
		t.Fatal("expected long-dead worker to be reaped")
	}
}
