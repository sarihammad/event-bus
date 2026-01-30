#include <cstdlib>
#include <iostream>

#include "test_registry.h"

int main() {
  std::size_t passed = 0;
  for (std::size_t i = 0; i < g_test_count; ++i) {
    const auto& test = g_tests[i];
    bool ok = false;
    try {
      ok = test.fn();
    } catch (const std::exception& ex) {
      std::cerr << "[EXCEPTION] " << test.name << ": " << ex.what() << "\n";
      ok = false;
    }
    if (ok) {
      ++passed;
      std::cout << "[PASS] " << test.name << "\n";
    } else {
      std::cerr << "[FAIL] " << test.name << "\n";
    }
  }
  std::cout << "Passed " << passed << " / " << g_test_count << " tests\n";
  return passed == g_test_count ? EXIT_SUCCESS : EXIT_FAILURE;
}
