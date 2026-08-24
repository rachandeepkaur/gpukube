package scheduler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/queue"
)

// HTTPDispatcher sends a job to a worker agent's /run endpoint. The worker
// agent (C++) is expected to expose a small HTTP server for this — see
// worker/agent.cpp. Swappable for a gRPC dispatcher without touching the
// scheduler's core logic, since Scheduler only depends on a func type.
func HTTPDispatcher(job *queue.Job, worker *queue.Worker) error {
	body, err := json.Marshal(job)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(
		fmt.Sprintf("http://%s/run", worker.Address),
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("worker %s returned status %d", worker.ID, resp.StatusCode)
	}
	return nil
}
