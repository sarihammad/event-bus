#include "alloc_counter.h"

#include <atomic>
#include <cstdlib>
#include <new>

namespace {
std::atomic<std::size_t> g_allocs{0};
std::atomic<std::size_t> g_frees{0};
}

void* operator new(std::size_t size) {
  g_allocs.fetch_add(1, std::memory_order_relaxed);
  if (void* p = std::malloc(size)) {
    return p;
  }
  throw std::bad_alloc();
}

void operator delete(void* ptr) noexcept {
  if (ptr) {
    g_frees.fetch_add(1, std::memory_order_relaxed);
    std::free(ptr);
  }
}

void operator delete(void* ptr, std::size_t) noexcept {
  operator delete(ptr);
}

void* operator new(std::size_t size, std::align_val_t align) {
  g_allocs.fetch_add(1, std::memory_order_relaxed);
  const std::size_t alignment = static_cast<std::size_t>(align);
  const std::size_t rounded = (size + alignment - 1) / alignment * alignment;
  if (void* p = std::aligned_alloc(alignment, rounded)) {
    return p;
  }
  throw std::bad_alloc();
}

void operator delete(void* ptr, std::align_val_t) noexcept {
  if (ptr) {
    g_frees.fetch_add(1, std::memory_order_relaxed);
    std::free(ptr);
  }
}

void operator delete(void* ptr, std::size_t, std::align_val_t align) noexcept {
  operator delete(ptr, align);
}

namespace alloc_counter {

std::size_t allocations() noexcept { return g_allocs.load(std::memory_order_relaxed); }
std::size_t deallocations() noexcept { return g_frees.load(std::memory_order_relaxed); }
void reset() noexcept {
  g_allocs.store(0, std::memory_order_relaxed);
  g_frees.store(0, std::memory_order_relaxed);
}

}  // namespace alloc_counter
