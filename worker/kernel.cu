// kernel.cu — a minimal CUDA workload used to exercise the scheduler.
// Real jobs would be arbitrary compiled binaries; this one just adds two
// vectors on the GPU and reports elapsed time, so you have something real
// for the scheduler to place, run, and measure without dragging in a full
// ML framework.
//
// Build:  nvcc -O2 kernel.cu -o vector_add
// Run:    ./vector_add <n_elements>

#include <cuda_runtime.h>
#include <cstdio>
#include <cstdlib>
#include <chrono>

__global__ void vectorAdd(const float* a, const float* b, float* c, int n) {
    int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) {
        c[i] = a[i] + b[i];
    }
}

#define CUDA_CHECK(call)                                                     \
    do {                                                                     \
        cudaError_t err = (call);                                            \
        if (err != cudaSuccess) {                                            \
            fprintf(stderr, "CUDA error %s:%d: %s\n", __FILE__, __LINE__,    \
                    cudaGetErrorString(err));                                \
            exit(1);                                                        \
        }                                                                    \
    } while (0)

int main(int argc, char** argv) {
    int n = (argc > 1) ? atoi(argv[1]) : 1 << 20; // default: ~1M elements
    size_t bytes = static_cast<size_t>(n) * sizeof(float);

    float *h_a, *h_b, *h_c;
    h_a = (float*)malloc(bytes);
    h_b = (float*)malloc(bytes);
    h_c = (float*)malloc(bytes);
    for (int i = 0; i < n; ++i) {
        h_a[i] = static_cast<float>(i);
        h_b[i] = static_cast<float>(2 * i);
    }

    float *d_a, *d_b, *d_c;
    CUDA_CHECK(cudaMalloc(&d_a, bytes));
    CUDA_CHECK(cudaMalloc(&d_b, bytes));
    CUDA_CHECK(cudaMalloc(&d_c, bytes));

    CUDA_CHECK(cudaMemcpy(d_a, h_a, bytes, cudaMemcpyHostToDevice));
    CUDA_CHECK(cudaMemcpy(d_b, h_b, bytes, cudaMemcpyHostToDevice));

    int threadsPerBlock = 256;
    int blocks = (n + threadsPerBlock - 1) / threadsPerBlock;

    auto start = std::chrono::high_resolution_clock::now();
    vectorAdd<<<blocks, threadsPerBlock>>>(d_a, d_b, d_c, n);
    CUDA_CHECK(cudaDeviceSynchronize());
    auto end = std::chrono::high_resolution_clock::now();

    CUDA_CHECK(cudaMemcpy(h_c, d_c, bytes, cudaMemcpyDeviceToHost));

    // Spot-check correctness so the job can report a real exit code.
    bool ok = true;
    for (int i = 0; i < n; i += n / 10 + 1) {
        if (h_c[i] != h_a[i] + h_b[i]) {
            ok = false;
            break;
        }
    }

    double ms = std::chrono::duration<double, std::milli>(end - start).count();
    printf("vector_add: n=%d elapsed_ms=%.3f correct=%s\n", n, ms, ok ? "true" : "false");

    cudaFree(d_a);
    cudaFree(d_b);
    cudaFree(d_c);
    free(h_a);
    free(h_b);
    free(h_c);

    return ok ? 0 : 1;
}
