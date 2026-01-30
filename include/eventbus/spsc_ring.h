#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>

#include "eventbus/platform.h"

namespace eventbus {

// Single-producer single-consumer ring buffer.
template <typename T>
class SpscRingBuffer {
public:
  explicit SpscRingBuffer(uint32_t capacity)
      : capacity_(normalize_capacity(capacity)),
        mask_(capacity_ - 1),
        buffer_(std::make_unique<T[]>(capacity_)) {
  }

  SpscRingBuffer(const SpscRingBuffer&) = delete;
  SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;

  uint32_t capacity() const noexcept { return capacity_; }

  bool push(const T& item, bool* was_empty = nullptr) noexcept {
    const uint32_t tail = tail_.load(std::memory_order_relaxed);
    const uint32_t head = head_.load(std::memory_order_acquire);
    if ((tail - head) == capacity_) {
      return false;
    }
    if (was_empty) {
      *was_empty = (tail == head);
    }
    buffer_[tail & mask_] = item;
    tail_.store(tail + 1, std::memory_order_release);
    return true;
  }

  bool pop(T& out) noexcept {
    const uint32_t head = head_.load(std::memory_order_relaxed);
    const uint32_t tail = tail_.load(std::memory_order_acquire);
    if (head == tail) {
      return false;
    }
    out = buffer_[head & mask_];
    head_.store(head + 1, std::memory_order_release);
    return true;
  }

  bool empty() const noexcept {
    return head_.load(std::memory_order_acquire) ==
           tail_.load(std::memory_order_acquire);
  }

  bool full() const noexcept {
    const uint32_t head = head_.load(std::memory_order_acquire);
    const uint32_t tail = tail_.load(std::memory_order_acquire);
    return (tail - head) == capacity_;
  }

  uint32_t size_approx() const noexcept {
    const uint32_t head = head_.load(std::memory_order_acquire);
    const uint32_t tail = tail_.load(std::memory_order_acquire);
    return tail - head;
  }

private:
  static uint32_t normalize_capacity(uint32_t capacity) noexcept {
    if (capacity < 2) {
      return 2;
    }
    uint32_t pow2 = 1;
    while (pow2 < capacity) {
      pow2 <<= 1U;
    }
    return pow2;
  }

  alignas(kCacheLineSize) std::atomic<uint32_t> head_{0};
  alignas(kCacheLineSize) std::atomic<uint32_t> tail_{0};
  const uint32_t capacity_;
  const uint32_t mask_;
  std::unique_ptr<T[]> buffer_;
};

}  // namespace eventbus
