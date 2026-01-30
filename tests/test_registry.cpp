#include "test_registry.h"

bool test_ring_basic();
bool test_ring_wrap();
bool test_ring_threaded();
bool test_event_fanout();
bool test_event_blocking();
bool test_no_allocations();
bool test_event_ordering();
bool test_backpressure_drop();

TestCase g_tests[] = {
  {"ring_basic", test_ring_basic},
  {"ring_wrap", test_ring_wrap},
  {"ring_threaded", test_ring_threaded},
  {"event_fanout", test_event_fanout},
  {"event_blocking", test_event_blocking},
  {"no_allocations", test_no_allocations},
  {"event_ordering", test_event_ordering},
  {"backpressure_drop", test_backpressure_drop},
};

const std::size_t g_test_count = sizeof(g_tests) / sizeof(g_tests[0]);
