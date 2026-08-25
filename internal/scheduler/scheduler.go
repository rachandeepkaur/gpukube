package scheduler

import (
	"log"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/queue"
)

// Scheduler owns all in-memory job/worker state and periodically runs the
// active Policy to turn pending jobs into placements. Swapping policy is a
// one-line change (see NewScheduler), which is the point of the Strategy
// pattern in policy.go.
type Scheduler struct {
	mu       sync.Mutex
	jobs     map[string]*queue.Job
	workers  map[string]*queue.Worker
	policy   Policy
	dispatch func(job *queue.Job, worker *queue.Worker) error

	// Job/worker state lives only in memory (no Postgres wiring yet — see
	// db/schema.sql), so both maps are reaped on a timer to bound growth on
	// a long-running instance. jobRetention keeps finished jobs around long
	// enough to answer `gjob status`; workerRetention is deliberately much
	// longer than the 30s heartbeat-miss cutoff used for scheduling, so a
	// node that flaps briefly doesn't lose its record, only its eligibility.
	jobRetention    time.Duration
	workerRetention time.Duration
}

// NewScheduler wires up a scheduler with the given policy and a dispatch
// callback (in production, this calls out to the worker over gRPC/HTTP;
// see internal/api for the HTTP version used by the worker agent).
func NewScheduler(policy Policy, dispatch func(*queue.Job, *queue.Worker) error) *Scheduler {
	return &Scheduler{
		jobs:            make(map[string]*queue.Job),
		workers:         make(map[string]*queue.Worker),
		policy:          policy,
		dispatch:        dispatch,
		jobRetention:    time.Hour,
		workerRetention: 10 * time.Minute,
	}
}

// SetJobRetention overrides how long finished (DONE/FAILED) jobs are kept
// in memory before being reaped. Default is 1 hour.
func (s *Scheduler) SetJobRetention(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobRetention = d
}

// Submit adds a new job to the pending queue and returns its assigned ID.
func (s *Scheduler) Submit(name, command string, priority int, res queue.ResourceRequest) *queue.Job {
	s.mu.Lock()
	defer s.mu.Unlock()

	job := &queue.Job{
		ID:          uuid.NewString(),
		Name:        name,
		Command:     command,
		Priority:    priority,
		Resources:   res,
		State:       queue.StatePending,
		SubmittedAt: time.Now().UTC(),
	}
	s.jobs[job.ID] = job
	return job
}

// RegisterWorker adds or updates a worker's advertised capacity. Called by
// the C++ agent on startup and on every heartbeat (the agent re-registers
// instead of sending a separate heartbeat payload).
func (s *Scheduler) RegisterWorker(w *queue.Worker) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	existing, ok := s.workers[w.ID]
	if !ok {
		w.LastHeartbeat = now
		s.workers[w.ID] = w
		return
	}

	// A heartbeat only carries identity/capacity — it doesn't know about
	// jobs the scheduler has placed since the last heartbeat. Overwriting
	// the whole record (as before) wiped CurrentJobIDs and replaced our
	// reserved-memory accounting with the agent's live nvidia-smi reading,
	// which lags real placements and never reflects mocked/subprocess jobs
	// at all. Update only what the heartbeat legitimately owns.
	existing.Address = w.Address
	existing.GPUCount = w.GPUCount
	existing.GPUMemTotalMB = w.GPUMemTotalMB
	existing.LastHeartbeat = now
}

// GetJob returns a job by ID, or nil if unknown.
func (s *Scheduler) GetJob(id string) *queue.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.jobs[id]
}

// ListJobs returns a snapshot of all known jobs.
func (s *Scheduler) ListJobs() []*queue.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*queue.Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		out = append(out, j)
	}
	return out
}

// MarkFinished records terminal state for a job, called when the worker
// reports completion. Frees the worker's reserved GPU memory.
func (s *Scheduler) MarkFinished(jobID string, exitCode int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, ok := s.jobs[jobID]
	if !ok {
		return
	}
	now := time.Now().UTC()
	job.FinishedAt = &now
	job.ExitCode = &exitCode
	if exitCode == 0 {
		job.State = queue.StateDone
	} else {
		job.State = queue.StateFailed
	}
	if w, ok := s.workers[job.WorkerID]; ok {
		w.GPUMemUsedMB -= job.Resources.GPUMemMB
		if w.GPUMemUsedMB < 0 {
			w.GPUMemUsedMB = 0
		}
		for i, id := range w.CurrentJobIDs {
			if id == jobID {
				w.CurrentJobIDs = append(w.CurrentJobIDs[:i], w.CurrentJobIDs[i+1:]...)
				break
			}
		}
	}
}

// RunLoop runs the scheduling cycle on a fixed interval until stop is
// closed. Each cycle: gather pending jobs + live workers, ask the policy
// for placements, dispatch them, and update state.
func (s *Scheduler) RunLoop(interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			s.tick()
		}
	}
}

func (s *Scheduler) tick() {
	s.mu.Lock()
	now := time.Now().UTC()

	var pending []*queue.Job
	for id, j := range s.jobs {
		if j.State == queue.StatePending {
			pending = append(pending, j)
			continue
		}
		if isTerminal(j.State) && j.FinishedAt != nil && now.Sub(*j.FinishedAt) > s.jobRetention {
			delete(s.jobs, id)
		}
	}

	var workers []*queue.Worker
	for id, w := range s.workers {
		if now.Sub(w.LastHeartbeat) > s.workerRetention {
			delete(s.workers, id)
			continue
		}
		// Drop workers that missed too many heartbeats — mirrors how
		// SLURM marks nodes DOWN/DRAIN on missed pings.
		if now.Sub(w.LastHeartbeat) < 30*time.Second {
			workers = append(workers, w)
		}
	}
	placements := s.policy.Plan(pending, workers)

	for _, p := range placements {
		p.Job.State = queue.StateScheduled
		p.Job.WorkerID = p.Worker.ID
		p.Worker.GPUMemUsedMB += p.Job.Resources.GPUMemMB
		p.Worker.CurrentJobIDs = append(p.Worker.CurrentJobIDs, p.Job.ID)
	}
	s.mu.Unlock()

	for _, p := range placements {
		go func(p Placement) {
			now := time.Now().UTC()
			s.mu.Lock()
			p.Job.State = queue.StateRunning
			p.Job.StartedAt = &now
			s.mu.Unlock()

			if err := s.dispatch(p.Job, p.Worker); err != nil {
				log.Printf("dispatch failed for job %s on worker %s: %v", p.Job.ID, p.Worker.ID, err)
				s.MarkFinished(p.Job.ID, -1)
			}
		}(p)
	}
}

func isTerminal(st queue.JobState) bool {
	return st == queue.StateDone || st == queue.StateFailed
}
