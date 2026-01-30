#include <atomic>
#include <thread>

#include "eventbus/spsc_ring.h"

namespace {
constexpr int kIterations = 100000;
}

bool test_ring_basic() {
  eventbus::SpscRingBuffer<int> ring(8);
  if (!ring.empty()) return false;
  for (int i = 0; i < 4; ++i) {
    if (!ring.push(i)) return false;
  }
  if (ring.empty()) return false;
  for (int i = 0; i < 4; ++i) {
    int v = -1;
    if (!ring.pop(v)) return false;
    if (v != i) return false;
  }
  return ring.empty();
}

bool test_ring_wrap() {
  eventbus::SpscRingBuffer<int> ring(4);
  for (int i = 0; i < 4; ++i) {
    if (!ring.push(i)) return false;
  }
  int out = 0;
  if (!ring.pop(out) || out != 0) return false;
  if (!ring.push(4)) return false;
  for (int expected = 1; expected <= 4; ++expected) {
    if (!ring.pop(out) || out != expected) return false;
  }
  return ring.empty();
}

bool test_ring_threaded() {
  eventbus::SpscRingBuffer<int> ring(1024);
  std::atomic<bool> ok{true};
  std::thread producer([&] {
    for (int i = 0; i < kIterations; ++i) {
      while (!ring.push(i)) {
        std::this_thread::yield();
      }
    }
  });
  std::thread consumer([&] {
    for (int i = 0; i < kIterations; ++i) {
      int v = -1;
      while (!ring.pop(v)) {
        std::this_thread::yield();
      }
      if (v != i) {
        ok.store(false, std::memory_order_relaxed);
        return;
      }
    }
  });
  producer.join();
  consumer.join();
  return ok.load(std::memory_order_relaxed) && ring.empty();
}
