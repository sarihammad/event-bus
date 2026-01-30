#pragma once

#include <atomic>
#include <cstddef>

namespace alloc_counter {

std::size_t allocations() noexcept;
std::size_t deallocations() noexcept;
void reset() noexcept;

}  // namespace alloc_counter
