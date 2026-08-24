// Package queue defines the core domain types for jobs moving through the
// scheduler: their lifecycle states and the resource requests attached to
// them. This mirrors the vocabulary LSF/SLURM use (PENDING, RUNNING, DONE)
// so the mental model transfers directly.
package queue

import "time"

// JobState mirrors the lifecycle states you'd see in `bjobs`/`squeue`.
type JobState string

const (
	StatePending   JobState = "PENDING"
	StateScheduled JobState = "SCHEDULED"
	StateRunning   JobState = "RUNNING"
	StateDone      JobState = "DONE"
	StateFailed    JobState = "FAILED"
)

// ResourceRequest is what a job asks for. GPUMemMB is the key field that
// neither vanilla Kubernetes nor classic SLURM handles well out of the box:
// Kubernetes only knows "1 whole GPU", SLURM only knows CPU/RAM by default.
type ResourceRequest struct {
	GPUCount int `json:"gpu_count"`
	GPUMemMB int `json:"gpu_mem_mb"`
	CPUCores int `json:"cpu_cores"`
	MemMB    int `json:"mem_mb"`
}

// Job is a unit of work submitted to the scheduler.
type Job struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	Command    string          `json:"command"`   // e.g. path to a compiled CUDA binary
	Priority   int             `json:"priority"`  // higher = scheduled sooner
	Resources  ResourceRequest `json:"resources"`
	State      JobState        `json:"state"`
	WorkerID   string          `json:"worker_id,omitempty"`
	SubmittedAt time.Time      `json:"submitted_at"`
	StartedAt  *time.Time      `json:"started_at,omitempty"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
	ExitCode   *int            `json:"exit_code,omitempty"`
}

// Worker represents a registered compute node (one C++ agent instance).
type Worker struct {
	ID            string    `json:"id"`
	Address       string    `json:"address"` // host:port the scheduler dials to dispatch work
	GPUCount      int       `json:"gpu_count"`
	GPUMemTotalMB int       `json:"gpu_mem_total_mb"`
	GPUMemUsedMB  int       `json:"gpu_mem_used_mb"`
	CPUCores      int       `json:"cpu_cores"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	CurrentJobIDs []string  `json:"current_job_ids"`
}

// FreeGPUMemMB returns how much GPU memory is currently unallocated on this
// worker — the number every placement decision hinges on.
func (w *Worker) FreeGPUMemMB() int {
	free := w.GPUMemTotalMB - w.GPUMemUsedMB
	if free < 0 {
		return 0
	}
	return free
}

// CanFit reports whether this worker has enough free GPU memory and GPU
// count to run the given resource request. This is the bin-packing check
// that plain Kubernetes GPU scheduling (whole-GPU-only) doesn't do.
func (w *Worker) CanFit(r ResourceRequest) bool {
	return w.GPUCount >= r.GPUCount && w.FreeGPUMemMB() >= r.GPUMemMB
}
