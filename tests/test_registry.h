#pragma once

#include <cstddef>

using TestFn = bool (*)();

struct TestCase {
  const char* name;
  TestFn fn;
};

extern TestCase g_tests[];
extern const std::size_t g_test_count;
