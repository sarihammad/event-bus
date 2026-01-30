#pragma once

#include <cstddef>
#include <new>

#if defined(_MSC_VER)
#include <intrin.h>
#endif

namespace eventbus {

#if defined(__cpp_lib_hardware_interference_size)
constexpr std::size_t kCacheLineSize = std::hardware_destructive_interference_size;
#else
constexpr std::size_t kCacheLineSize = 64;
#endif

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386) || defined(_M_IX86)
  #if defined(_MSC_VER)
  _mm_pause();
  #else
  __builtin_ia32_pause();
  #endif
#elif defined(__aarch64__) || defined(_M_ARM64)
  #if defined(_MSC_VER)
  __yield();
  #else
  __asm__ __volatile__("yield" ::: "memory");
  #endif
#else
  // Fallback: no-op.
#endif
}

}  // namespace eventbus
