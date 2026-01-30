# Event Bus (C++23)

High-performance, in-process publish/subscribe event bus optimized for low latency with zero allocations in the hot path.

## Architecture

```
+-----------+      publish(topic, event)       +---------------------------+
| Publisher |  ------------------------------> | EventBus                  |
+-----------+                                  |  fanout by topic          |
                                               |  per-subscriber queues    |
                                               +-------------+-------------+
                                                             |
                                                             v
                                                +-------------------------+
                                                | Subscriber (SPSC queue) |
                                                |  poll() or run_blocking  |
                                                +-------------------------+
```

## Key Properties

- No allocations after initialization in publish/dispatch hot path.
- Per-subscriber SPSC ring buffers (fanout cost scales with subscriber count).
- Backpressure policies per subscriber: drop or block/yield.
- Two delivery modes: polling/spinning or blocking (condition_variable).

## Threading Model

- The first call to `publish()` seals the bus and records the publisher thread.
- Debug builds abort if subsequent publishes come from a different thread.
- Subscribers can be polled from any thread (one consumer per subscriber queue).

## Memory Ordering

- Producer uses `release` when advancing tail after writing payload.
- Consumer uses `acquire` when reading tail before reading payload.
- Head/tail are on separate cache lines to reduce false sharing.

## Backpressure Policies

- `DropNew`: drop incoming event when subscriber queue is full.
- `BlockPublisher`: spin/yield until space (publisher latency can increase).
- `YieldThenSpin`: spin with periodic yield.

## Usage

```cpp
#include "eventbus/event_bus.h"

struct Tick { int64_t id; double px; };

eventbus::EventBus<64>::Config cfg{.max_topics=4, .max_subscribers=8, .queue_capacity=1024};
eventbus::EventBus<64> bus(cfg);

auto topic = bus.register_topic("ticks");
auto sub = bus.add_subscriber("s", {});
bus.subscribe(sub, topic);

auto cb = [](const Tick& t) { /* handle */ };
bus.on<Tick>(sub, topic, cb);

bus.publish(topic, Tick{1, 100.0});
bus.poll(sub, 16);
```

`publish_detail()` returns per-call enqueue/drop counts if you need metrics.

## Benchmarks

Build and run:

```
cmake -S . -B build
cmake --build build
./build/eventbus_bench --subs 4 --duration 2000 --capacity 4096 --policy drop
```

Example output fields:

- Attempts (publish calls)
- Throughput (events/sec)
- Latency p50/p99/p999 (nanoseconds)
- Dropped events (per-subscriber enqueues)

Flags:
- `--subs N`
- `--duration MS`
- `--capacity N`
- `--blocking`
- `--policy drop|block|yield`

## Tests

```
./build/eventbus_tests
```

## Examples

- `eventbus_example` (basic polling)
- `eventbus_blocking_example` (blocking consumer)

Tests include:
- SPSC ring correctness and wraparound.
- Two-thread producer/consumer correctness.
- Fanout delivery.
- Blocking consumer wakeup.
- Allocation counter to verify no allocations during publish/poll.

## Constraints & Tradeoffs

- Events must be trivially copyable and fit within the inline payload size.
- Single publishing thread enforced in debug builds.
- All topics/subscribers/subscriptions should be configured before publishing.
- Callback functors must outlive the bus (callbacks are stored as raw pointers).
- Drop-old overwrite semantics are not implemented for SPSC (producer does not mutate consumer head).

## Build Options

- `EVENTBUS_BUILD_TESTS` (default ON)
- `EVENTBUS_BUILD_BENCH` (default ON)
- `EVENTBUS_BUILD_EXAMPLES` (default ON)
- `EVENTBUS_SANITIZE` (default OFF; ASan/UBSan on GCC/Clang)

## Install

```
cmake -S . -B build
cmake --build build
cmake --install build
```

## Roadmap

- Optional MPSC queues or topic sharding for multi-publisher.
- Object pool for large payloads.
- More detailed latency histograms.
