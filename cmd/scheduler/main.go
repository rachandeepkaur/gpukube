// Command scheduler runs the GPU job orchestrator's core service: it
// accepts job submissions and worker registrations over HTTP, runs a
// scheduling policy on a fixed interval, and dispatches placements to
// worker agents.
package main

import (
	"log"
	"net/http"
	"os"

	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/api"
	"github.com/rachandeepkaur/gpu-job-orchestrator/internal/scheduler"
	"time"
)

func main() {
	policyName := getenv("SCHED_POLICY", "backfill")
	addr := getenv("SCHED_ADDR", ":8080")

	var policy scheduler.Policy
	switch policyName {
	case "fifo":
		policy = scheduler.FIFOPolicy{}
	case "priority":
		policy = scheduler.PriorityPolicy{}
	default:
		policy = scheduler.BackfillPolicy{}
	}
	log.Printf("scheduler starting with policy=%s", policy.Name())

	sched := scheduler.NewScheduler(policy, scheduler.HTTPDispatcher)

	stop := make(chan struct{})
	go sched.RunLoop(2*time.Second, stop)
	defer close(stop)

	server := api.NewServer(sched)
	log.Printf("listening on %s", addr)
	if err := http.ListenAndServe(addr, server); err != nil {
		log.Fatal(err)
	}
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
