// Package api exposes the scheduler over HTTP. Endpoints intentionally
// mirror LSF/SLURM commands so the mapping is obvious:
//
//	POST /jobs           ~ bsub / sbatch
//	GET  /jobs           ~ bjobs / squeue
//	GET  /jobs/{id}      ~ bjobs -l <id>
//	POST /workers        ~ node registration (no direct LSF/SLURM analog;
//	                       this is the container-native addition)
//	POST /workers/{id}/heartbeat
//	POST /jobs/{id}/complete   (called by the worker agent when a job exits)
package api

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/queue"
	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/scheduler"
)

type Server struct {
	sched *scheduler.Scheduler
	mux   *http.ServeMux
	token string
}

// NewServer wires up the HTTP API. token is a shared secret every caller
// (the gjob CLI, the worker agent) must present as `Authorization: Bearer
// <token>` — without it, anyone who can reach the scheduler could submit
// jobs (arbitrary commands, since the worker runs them via a shell),
// register fake workers, or forge job-completion reports.
func NewServer(sched *scheduler.Scheduler, token string) *Server {
	s := &Server{sched: sched, mux: http.NewServeMux(), token: token}
	s.routes()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// /healthz stays open so k8s liveness/readiness probes (which don't
	// carry the shared secret) keep working.
	if r.URL.Path == "/healthz" {
		s.mux.ServeHTTP(w, r)
		return
	}
	if !s.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	s.mux.ServeHTTP(w, r)
}

// authorized checks the request's bearer token against the configured
// shared secret. Uses a constant-time comparison so response timing can't
// be used to guess the token byte-by-byte.
func (s *Server) authorized(r *http.Request) bool {
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, prefix) {
		return false
	}
	got := strings.TrimPrefix(h, prefix)
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) == 1
}

func (s *Server) routes() {
	s.mux.HandleFunc("/jobs", s.handleJobs)
	s.mux.HandleFunc("/jobs/", s.handleJobByID) // /jobs/{id} and /jobs/{id}/complete
	s.mux.HandleFunc("/workers", s.handleRegisterWorker)
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
}

type submitJobRequest struct {
	Name      string                 `json:"name"`
	Command   string                 `json:"command"`
	Priority  int                    `json:"priority"`
	Resources queue.ResourceRequest  `json:"resources"`
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		var req submitJobRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		job := s.sched.Submit(req.Name, req.Command, req.Priority, req.Resources)
		writeJSON(w, http.StatusCreated, job)

	case http.MethodGet:
		writeJSON(w, http.StatusOK, s.sched.ListJobs())

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleJobByID(w http.ResponseWriter, r *http.Request) {
	// Path is /jobs/{id} or /jobs/{id}/complete
	id, suffix := splitJobPath(r.URL.Path)

	if r.Method == http.MethodPost && suffix == "complete" {
		var body struct {
			ExitCode int `json:"exit_code"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.sched.MarkFinished(id, body.ExitCode)
		w.WriteHeader(http.StatusOK)
		return
	}

	if r.Method == http.MethodGet {
		job := s.sched.GetJob(id)
		if job == nil {
			http.Error(w, "job not found", http.StatusNotFound)
			return
		}
		writeJSON(w, http.StatusOK, job)
		return
	}

	http.Error(w, "not found", http.StatusNotFound)
}

func (s *Server) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var worker queue.Worker
	if err := json.NewDecoder(r.Body).Decode(&worker); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.sched.RegisterWorker(&worker)
	writeJSON(w, http.StatusOK, worker)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// splitJobPath extracts the job ID and optional trailing action
// (e.g. "abc-123" and "complete" from "/jobs/abc-123/complete").
func splitJobPath(path string) (id string, suffix string) {
	trimmed := strings.TrimPrefix(path, "/jobs/")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) == 1 {
		return parts[0], ""
	}
	return parts[0], parts[1]
}
