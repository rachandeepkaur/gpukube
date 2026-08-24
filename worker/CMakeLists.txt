cmake_minimum_required(VERSION 3.18)
project(gpu_worker LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)

add_executable(worker_agent agent.cpp)
target_link_libraries(worker_agent PRIVATE Threads::Threads)

# CUDA kernel is optional — only built if the CUDA toolkit + a GPU-capable
# compiler are present. This lets `cmake --build .` succeed on CPU-only dev
# machines while still building the real workload when CUDA is available.
include(CheckLanguage)
check_language(CUDA)
if(CMAKE_CUDA_COMPILER)
  enable_language(CUDA)
  add_executable(vector_add kernel.cu)
  set_target_properties(vector_add PROPERTIES CUDA_ARCHITECTURES "70;80;90")
else()
  message(STATUS "CUDA compiler not found — skipping vector_add target. "
                  "Build it manually with: nvcc -O2 kernel.cu -o vector_add")
endif()
