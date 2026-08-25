// agent.cpp — the worker agent that runs on every GPU node.
//
// Responsibilities:
//   1. On startup, discover local GPU capacity (via `nvidia-smi`) and
//      register with the scheduler.
//   2. Send periodic heartbeats so the scheduler can detect dead nodes.
//   3. Expose an HTTP endpoint (/run) the scheduler dispatches jobs to.
//   4. Execute the job's command as a subprocess, capture its exit code,
//      and report completion back to the scheduler.
//
// Build:
//   g++ -std=c++17 -O2 agent.cpp -o worker_agent -lpthread
//
// Run:
//   ./worker_agent <worker_id> <listen_port> <scheduler_addr>
//   e.g. ./worker_agent gpu-node-1 9001 localhost:8080

#include "vendor/httplib.h"
#include "vendor/json.hpp"

#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <sys/wait.h>

using json = nlohmann::json;

namespace {

// Runs a shell command and returns its combined stdout + exit code.
// This is intentionally simple (popen-based) — swap for a sandboxed
// container-launch (e.g. `docker run`) in a production version so jobs
// don't share the worker's host namespace.
struct CommandResult {
    std::string output;
    int exitCode;
};

CommandResult runCommand(const std::string& cmd) {
    std::array<char, 256> buffer{};
    std::string result;
    std::unique_ptr<FILE, decltype(&pclose)> pipe(popen((cmd + " 2>&1").c_str(), "r"), pclose);
    if (!pipe) {
        return {"failed to start process", -1};
    }
    while (fgets(buffer.data(), static_cast<int>(buffer.size()), pipe.get()) != nullptr) {
        result += buffer.data();
    }
    int status = pclose(pipe.release());
    int exitCode = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    return {result, exitCode};
}

// Queries nvidia-smi for total/used memory across all GPUs on this node.
// Falls back to a mocked single-GPU profile if nvidia-smi isn't present
// (e.g. running the agent on a CPU-only dev machine or in CI).
struct GPUInfo {
    int count = 0;
    int totalMemMB = 0;
    int usedMemMB = 0;
};

GPUInfo discoverGPUs() {
    CommandResult r = runCommand(
        "nvidia-smi --query-gpu=memory.total,memory.used --format=csv,noheader,nounits");
    GPUInfo info;
    if (r.exitCode != 0 || r.output.empty()) {
        std::cerr << "[worker] nvidia-smi unavailable, using mocked single-GPU profile\n";
        info.count = 1;
        info.totalMemMB = 16000;
        info.usedMemMB = 0;
        return info;
    }
    std::istringstream stream(r.output);
    std::string line;
    while (std::getline(stream, line)) {
        int total = 0, used = 0;
        if (sscanf(line.c_str(), "%d, %d", &total, &used) == 2) {
            info.count += 1;
            info.totalMemMB += total;
            info.usedMemMB += used;
        }
    }
    return info;
}

std::string g_workerID;
std::string g_schedulerAddr;
std::string g_token; // shared secret; empty means auth is disabled (dev only)

// Applies the shared-secret bearer token to an outgoing client, if one is
// configured. Every call site builds its own short-lived Client, so this
// has to be re-applied each time rather than set once globally.
void applyAuth(httplib::Client& cli) {
    if (!g_token.empty()) {
        cli.set_bearer_token_auth(g_token.c_str());
    }
}

void registerWithScheduler(const GPUInfo& gpu, const std::string& listenAddr) {
    httplib::Client cli(("http://" + g_schedulerAddr).c_str());
    applyAuth(cli);
    json body = {
        {"id", g_workerID},
        {"address", listenAddr},
        {"gpu_count", gpu.count},
        {"gpu_mem_total_mb", gpu.totalMemMB},
        {"gpu_mem_used_mb", gpu.usedMemMB},
    };
    auto res = cli.Post("/workers", body.dump(), "application/json");
    if (!res || res->status != 200) {
        std::cerr << "[worker] failed to register with scheduler\n";
    } else {
        std::cout << "[worker] registered as " << g_workerID << " (" << gpu.count
                  << " GPU(s), " << gpu.totalMemMB << "MB total)\n";
    }
}

void heartbeatLoop(const GPUInfo& initialGPU, const std::string& listenAddr) {
    while (true) {
        std::this_thread::sleep_for(std::chrono::seconds(10));
        GPUInfo gpu = discoverGPUs();
        registerWithScheduler(gpu, listenAddr); // re-registering also serves as heartbeat
    }
}

void reportJobComplete(const std::string& jobID, int exitCode) {
    httplib::Client cli(("http://" + g_schedulerAddr).c_str());
    applyAuth(cli);
    json body = {{"exit_code", exitCode}};
    auto res = cli.Post(("/jobs/" + jobID + "/complete").c_str(), body.dump(), "application/json");
    if (!res || res->status != 200) {
        std::cerr << "[worker] failed to report completion for job " << jobID << "\n";
    }
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 4) {
        std::cerr << "usage: " << argv[0] << " <worker_id> <listen_port> <scheduler_addr>\n";
        return 1;
    }
    g_workerID = argv[1];
    std::string port = argv[2];
    g_schedulerAddr = argv[3];
    std::string listenAddr = "localhost:" + port; // in k8s this is the pod's service DNS name

    if (const char* token = std::getenv("SCHED_TOKEN")) {
        g_token = token;
    }
    if (g_token.empty()) {
        std::cerr << "[worker] SCHED_TOKEN must be set in the environment — it's the shared "
                     "secret used both to authenticate to the scheduler and to protect this "
                     "agent's own /run endpoint (which executes arbitrary commands)\n";
        return 1;
    }

    GPUInfo gpu = discoverGPUs();
    registerWithScheduler(gpu, listenAddr);
    std::thread(heartbeatLoop, gpu, listenAddr).detach();

    httplib::Server svr;

    // /run executes an arbitrary shell command by design (that's the job),
    // so it's the most dangerous endpoint in the system if left open. Reject
    // anything without the shared secret before it reaches a handler.
    // /healthz stays open for the k8s probe, which doesn't send the token.
    svr.set_pre_routing_handler([](const httplib::Request& req, httplib::Response& res) {
        if (req.path == "/healthz" || g_token.empty()) {
            return httplib::Server::HandlerResponse::Unhandled;
        }
        std::string want = "Bearer " + g_token;
        if (req.get_header_value("Authorization") != want) {
            res.status = 401;
            res.set_content("unauthorized", "text/plain");
            return httplib::Server::HandlerResponse::Handled;
        }
        return httplib::Server::HandlerResponse::Unhandled;
    });

    // The scheduler POSTs a Job (matching internal/queue/job.go's JSON tags)
    // to this endpoint. We run it as a subprocess and report the result.
    svr.Post("/run", [](const httplib::Request& req, httplib::Response& res) {
        json job;
        try {
            job = json::parse(req.body);
        } catch (const std::exception& e) {
            res.status = 400;
            res.set_content(std::string("bad job payload: ") + e.what(), "text/plain");
            return;
        }

        std::string jobID = job.value("id", "");
        std::string command = job.value("command", "");
        std::cout << "[worker] running job " << jobID << ": " << command << "\n";

        res.status = 200;
        res.set_content("accepted", "text/plain");

        // Run asynchronously so we don't block the HTTP response on
        // potentially long-running GPU work.
        std::thread([jobID, command]() {
            CommandResult result = runCommand(command);
            std::cout << "[worker] job " << jobID << " finished, exit=" << result.exitCode
                      << "\n" << result.output << "\n";
            reportJobComplete(jobID, result.exitCode);
        }).detach();
    });

    svr.Get("/healthz", [](const httplib::Request&, httplib::Response& res) {
        res.set_content("ok", "text/plain");
    });

    std::cout << "[worker] " << g_workerID << " listening on port " << port << "\n";
    svr.listen("0.0.0.0", std::stoi(port));
    return 0;
}
