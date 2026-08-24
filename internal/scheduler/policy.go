// Package scheduler implements the placement logic: given a set of pending
// jobs and a set of workers with known free capacity, decide what runs next
// and where. The Policy interface is a classic Strategy pattern so you can
// swap scheduling algorithms without touching the dispatch loop.
package scheduler

import (
	"sort"

	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/queue"
)

// Policy decides, given pending jobs and available workers, which
// (job, worker) pairs should be dispatched this cycle. Returning a slice
// (rather than a single decision) lets a policy pack multiple small jobs
// into one scheduling pass — this is what enables backfill.
type Policy interface {
	Name() string
	Plan(pending []*queue.Job, workers []*queue.Worker) []Placement
}

// Placement is one decision: run this job on this worker.
type Placement struct {
	Job    *queue.Job
	Worker *queue.Worker
}

// ---- FIFO -------------------------------------------------------------

// FIFOPolicy schedules strictly in submission order. This is the simplest
// possible policy and the baseline every HPC scheduler starts from.
type FIFOPolicy struct{}

func (FIFOPolicy) Name() string { return "fifo" }

func (FIFOPolicy) Plan(pending []*queue.Job, workers []*queue.Worker) []Placement {
	sorted := append([]*queue.Job(nil), pending...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].SubmittedAt.Before(sorted[j].SubmittedAt)
	})
	return greedyFirstFit(sorted, workers)
}

// ---- Priority -----------------------------------------------------------

// PriorityPolicy schedules higher-priority jobs first, breaking ties by
// submission time. This mirrors SLURM's `--priority` / LSF's job priority.
type PriorityPolicy struct{}

func (PriorityPolicy) Name() string { return "priority" }

func (PriorityPolicy) Plan(pending []*queue.Job, workers []*queue.Worker) []Placement {
	sorted := append([]*queue.Job(nil), pending...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Priority != sorted[j].Priority {
			return sorted[i].Priority > sorted[j].Priority
		}
		return sorted[i].SubmittedAt.Before(sorted[j].SubmittedAt)
	})
	return greedyFirstFit(sorted, workers)
}

// ---- Backfill -----------------------------------------------------------

// BackfillPolicy schedules by priority like PriorityPolicy, but if the
// highest-priority job can't fit anywhere right now, it looks further down
// the queue for a smaller job that CAN fit into currently-free capacity,
// rather than leaving GPUs idle. This is the single most valuable idea
// borrowed from LSF/SLURM and the one plain Kubernetes scheduling lacks.
type BackfillPolicy struct{}

func (BackfillPolicy) Name() string { return "backfill" }

func (BackfillPolicy) Plan(pending []*queue.Job, workers []*queue.Worker) []Placement {
	sorted := append([]*queue.Job(nil), pending...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Priority != sorted[j].Priority {
			return sorted[i].Priority > sorted[j].Priority
		}
		return sorted[i].SubmittedAt.Before(sorted[j].SubmittedAt)
	})

	// Track remaining free capacity per worker as we tentatively place jobs,
	// so later (lower-priority, smaller) jobs can still claim leftover space
	// in the same planning pass.
	remaining := make(map[string]int, len(workers))
	for _, w := range workers {
		remaining[w.ID] = w.FreeGPUMemMB()
	}

	var placements []Placement
	for _, job := range sorted {
		for _, w := range workers {
			if w.GPUCount < job.Resources.GPUCount {
				continue
			}
			if remaining[w.ID] >= job.Resources.GPUMemMB {
				placements = append(placements, Placement{Job: job, Worker: w})
				remaining[w.ID] -= job.Resources.GPUMemMB
				break
			}
			// Doesn't fit on this worker right now — backfill continues to
			// the next (lower-priority) job instead of blocking the queue.
		}
	}
	return placements
}

// ---- shared helper --------------------------------------------------------

// greedyFirstFit places each job on the first worker with enough free GPU
// memory, in the given job order. Used by policies that don't need
// backfill's "keep looking for something smaller" behavior.
func greedyFirstFit(jobs []*queue.Job, workers []*queue.Worker) []Placement {
	remaining := make(map[string]int, len(workers))
	for _, w := range workers {
		remaining[w.ID] = w.FreeGPUMemMB()
	}

	var placements []Placement
	for _, job := range jobs {
		for _, w := range workers {
			if w.GPUCount >= job.Resources.GPUCount && remaining[w.ID] >= job.Resources.GPUMemMB {
				placements = append(placements, Placement{Job: job, Worker: w})
				remaining[w.ID] -= job.Resources.GPUMemMB
				break
			}
		}
	}
	return placements
}
