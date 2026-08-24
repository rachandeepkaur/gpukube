package scheduler

import (
	"testing"
	"time"

	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/queue"
)

func TestBackfillFillsGapPriorityCannot(t *testing.T) {
	// One worker with 10GB free GPU memory.
	worker := &queue.Worker{ID: "w1", GPUCount: 1, GPUMemTotalMB: 10_000, GPUMemUsedMB: 0}

	big := &queue.Job{
		ID: "big", Priority: 10, SubmittedAt: time.Now(),
		Resources: queue.ResourceRequest{GPUCount: 1, GPUMemMB: 24_000}, // doesn't fit anywhere
	}
	small := &queue.Job{
		ID: "small", Priority: 1, SubmittedAt: time.Now().Add(time.Second),
		Resources: queue.ResourceRequest{GPUCount: 1, GPUMemMB: 4_000}, // fits fine
	}

	placements := BackfillPolicy{}.Plan([]*queue.Job{big, small}, []*queue.Worker{worker})

	if len(placements) != 1 {
		t.Fatalf("expected exactly 1 placement (small job backfilled), got %d", len(placements))
	}
	if placements[0].Job.ID != "small" {
		t.Fatalf("expected the small low-priority job to be backfilled, got job %q", placements[0].Job.ID)
	}
}

func TestPriorityPolicyOrdersByPriorityThenSubmitTime(t *testing.T) {
	worker := &queue.Worker{ID: "w1", GPUCount: 2, GPUMemTotalMB: 10_000}

	low := &queue.Job{ID: "low", Priority: 1, SubmittedAt: time.Now(),
		Resources: queue.ResourceRequest{GPUCount: 1, GPUMemMB: 1_000}}
	high := &queue.Job{ID: "high", Priority: 5, SubmittedAt: time.Now().Add(time.Second),
		Resources: queue.ResourceRequest{GPUCount: 1, GPUMemMB: 1_000}}

	placements := PriorityPolicy{}.Plan([]*queue.Job{low, high}, []*queue.Worker{worker})

	if len(placements) != 2 {
		t.Fatalf("expected 2 placements, got %d", len(placements))
	}
	if placements[0].Job.ID != "high" {
		t.Fatalf("expected higher-priority job scheduled first, got %q", placements[0].Job.ID)
	}
}

func TestWorkerCanFit(t *testing.T) {
	w := &queue.Worker{GPUCount: 1, GPUMemTotalMB: 8_000, GPUMemUsedMB: 6_000}
	if w.CanFit(queue.ResourceRequest{GPUCount: 1, GPUMemMB: 3_000}) {
		t.Fatal("expected CanFit to be false when request exceeds free memory")
	}
	if !w.CanFit(queue.ResourceRequest{GPUCount: 1, GPUMemMB: 1_500}) {
		t.Fatal("expected CanFit to be true when request fits in free memory")
	}
}
