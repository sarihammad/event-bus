#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "eventbus/event_bus.h"

#if defined(_MSC_VER)
#include <intrin.h>
#endif

using Clock = std::chrono::steady_clock;

struct Sample {
  uint64_t ts_ns;
};

struct Callback {
  Histogram* hist;
  void operator()(const Sample& s) const {
    auto now = Clock::now().time_since_epoch();
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
    hist->record(static_cast<uint64_t>(ns - s.ts_ns));
  }
};

struct Histogram {
  static constexpr size_t kBuckets = 64;
  std::atomic<uint64_t> buckets[kBuckets]{};

  void record(uint64_t ns) {
    size_t idx = bucket_for(ns);
    buckets[idx].fetch_add(1, std::memory_order_relaxed);
  }

  static size_t leading_zeros(uint64_t value) {
#if defined(_MSC_VER)
    return static_cast<size_t>(__lzcnt64(value));
#else
    return static_cast<size_t>(__builtin_clzll(value));
#endif
  }

  static size_t bucket_for(uint64_t ns) {
    if (ns == 0) return 0;
    size_t idx = 63 - leading_zeros(ns);
    if (idx >= kBuckets) return kBuckets - 1;
    return idx;
  }

  uint64_t percentile(double p) const {
    uint64_t total = 0;
    for (const auto& b : buckets) total += b.load(std::memory_order_relaxed);
    if (total == 0) return 0;
    uint64_t target = static_cast<uint64_t>(total * p);
    uint64_t cumulative = 0;
    for (size_t i = 0; i < kBuckets; ++i) {
      cumulative += buckets[i].load(std::memory_order_relaxed);
      if (cumulative >= target) {
        return 1ULL << i;
      }
    }
    return 1ULL << (kBuckets - 1);
  }
};

struct BenchConfig {
  int subscribers = 1;
  int duration_ms = 1000;
  bool blocking = false;
  int capacity = 4096;
  eventbus::BackpressurePolicy policy = eventbus::BackpressurePolicy::DropNew;
};

BenchConfig parse_args(int argc, char** argv) {
  BenchConfig cfg;
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--subs") == 0 && i + 1 < argc) {
      cfg.subscribers = std::atoi(argv[++i]);
    } else if (std::strcmp(argv[i], "--duration") == 0 && i + 1 < argc) {
      cfg.duration_ms = std::atoi(argv[++i]);
    } else if (std::strcmp(argv[i], "--blocking") == 0) {
      cfg.blocking = true;
    } else if (std::strcmp(argv[i], "--capacity") == 0 && i + 1 < argc) {
      cfg.capacity = std::atoi(argv[++i]);
    } else if (std::strcmp(argv[i], "--policy") == 0 && i + 1 < argc) {
      const char* val = argv[++i];
      if (std::strcmp(val, "drop") == 0) {
        cfg.policy = eventbus::BackpressurePolicy::DropNew;
      } else if (std::strcmp(val, "block") == 0) {
        cfg.policy = eventbus::BackpressurePolicy::BlockPublisher;
      } else if (std::strcmp(val, "yield") == 0) {
        cfg.policy = eventbus::BackpressurePolicy::YieldThenSpin;
      }
    }
  }
  return cfg;
}

int main(int argc, char** argv) {
  auto cfg = parse_args(argc, argv);

  eventbus::EventBus<64>::Config bus_cfg;
  bus_cfg.max_topics = 1;
  bus_cfg.max_subscribers = static_cast<uint32_t>(cfg.subscribers);
  bus_cfg.queue_capacity = static_cast<uint32_t>(cfg.capacity);
  eventbus::EventBus<64> bus(bus_cfg);

  auto topic = bus.register_topic("bench");
  Histogram hist;
  std::vector<std::thread> threads;
  threads.reserve(cfg.subscribers);

  std::vector<eventbus::SubscriberId> subs;
  subs.reserve(cfg.subscribers);

  std::vector<Callback> callbacks;
  callbacks.reserve(cfg.subscribers);

  for (int i = 0; i < cfg.subscribers; ++i) {
    eventbus::SubscriberConfig sub_cfg;
    sub_cfg.mode = cfg.blocking ? eventbus::DeliveryMode::Blocking
                                : eventbus::DeliveryMode::Polling;
    sub_cfg.backpressure = cfg.policy;
    auto sid = bus.add_subscriber("sub" + std::to_string(i), sub_cfg);
    bus.subscribe(sid, topic);
    callbacks.push_back(Callback{&hist});
    bus.on<Sample>(sid, topic, callbacks.back());
    subs.push_back(sid);
  }

  std::atomic<bool> stop{false};
  for (auto sid : subs) {
    if (cfg.blocking) {
      threads.emplace_back([&bus, sid] { bus.run_blocking(sid); });
    } else {
      threads.emplace_back([&bus, sid, &stop] {
        while (!stop.load(std::memory_order_relaxed)) {
          bus.poll(sid, 256);
        }
      });
    }
  }

  auto start = Clock::now();
  auto end = start + std::chrono::milliseconds(cfg.duration_ms);
  uint64_t attempted = 0;
  uint64_t published = 0;
  uint64_t dropped = 0;
  while (Clock::now() < end) {
    auto now = Clock::now().time_since_epoch();
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
    auto result = bus.publish_detail(topic, Sample{static_cast<uint64_t>(ns)});
    ++attempted;
    published += result.enqueued;
    dropped += result.dropped;
  }

  stop.store(true, std::memory_order_relaxed);
  bus.stop();
  for (auto& t : threads) t.join();

  auto elapsed = std::chrono::duration_cast<std::chrono::duration<double>>(Clock::now() - start);
  double throughput = published / elapsed.count();

  std::cout << "Subscribers: " << cfg.subscribers << "\n";
  std::cout << "Mode: " << (cfg.blocking ? "blocking" : "polling") << "\n";
  std::cout << "Attempts: " << attempted << "\n";
  std::cout << "Published: " << published << "\n";
  std::cout << "Dropped: " << dropped << "\n";
  std::cout << "Throughput: " << throughput << " events/sec\n";
  std::cout << "Latency p50: " << hist.percentile(0.50) << " ns\n";
  std::cout << "Latency p99: " << hist.percentile(0.99) << " ns\n";
  std::cout << "Latency p999: " << hist.percentile(0.999) << " ns\n";

  return 0;
}
