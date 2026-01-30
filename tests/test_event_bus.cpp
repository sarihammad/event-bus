#include <atomic>
#include <chrono>
#include <thread>

#include "alloc_counter.h"
#include "eventbus/event_bus.h"

struct Ping {
  int value;
};

bool test_event_fanout() {
  eventbus::EventBus<64>::Config cfg;
  cfg.max_topics = 4;
  cfg.max_subscribers = 4;
  cfg.queue_capacity = 128;
  eventbus::EventBus<64> bus(cfg);

  auto topic = bus.register_topic("ping");
  eventbus::SubscriberConfig sub_cfg;
  auto sub1 = bus.add_subscriber("s1", sub_cfg);
  auto sub2 = bus.add_subscriber("s2", sub_cfg);
  bus.subscribe(sub1, topic);
  bus.subscribe(sub2, topic);

  std::atomic<int> count1{0};
  std::atomic<int> count2{0};
  auto cb1 = [&](const Ping&) { count1.fetch_add(1, std::memory_order_relaxed); };
  auto cb2 = [&](const Ping&) { count2.fetch_add(1, std::memory_order_relaxed); };
  bus.on<Ping>(sub1, topic, cb1);
  bus.on<Ping>(sub2, topic, cb2);

  for (int i = 0; i < 100; ++i) {
    if (!bus.publish(topic, Ping{i})) {
      return false;
    }
  }
  bus.poll(sub1, 200);
  bus.poll(sub2, 200);

  return count1.load(std::memory_order_relaxed) == 100 &&
         count2.load(std::memory_order_relaxed) == 100;
}

bool test_event_blocking() {
  eventbus::EventBus<64>::Config cfg;
  cfg.max_topics = 2;
  cfg.max_subscribers = 2;
  cfg.queue_capacity = 16;
  eventbus::EventBus<64> bus(cfg);

  auto topic = bus.register_topic("ping");
  eventbus::SubscriberConfig sub_cfg;
  sub_cfg.mode = eventbus::DeliveryMode::Blocking;
  auto sub = bus.add_subscriber("block", sub_cfg);
  bus.subscribe(sub, topic);

  std::atomic<int> count{0};
  auto cb = [&](const Ping&) { count.fetch_add(1, std::memory_order_relaxed); };
  bus.on<Ping>(sub, topic, cb);

  std::thread runner([&] { bus.run_blocking(sub); });
  bus.publish(topic, Ping{42});
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  bus.stop();
  runner.join();

  return count.load(std::memory_order_relaxed) == 1;
}

bool test_no_allocations() {
  eventbus::EventBus<64>::Config cfg;
  cfg.max_topics = 2;
  cfg.max_subscribers = 2;
  cfg.queue_capacity = 32;
  eventbus::EventBus<64> bus(cfg);

  auto topic = bus.register_topic("ping");
  eventbus::SubscriberConfig sub_cfg;
  auto sub = bus.add_subscriber("s", sub_cfg);
  bus.subscribe(sub, topic);

  int seen = 0;
  auto cb = [&](const Ping&) { ++seen; };
  bus.on<Ping>(sub, topic, cb);

  alloc_counter::reset();
  auto before = alloc_counter::allocations();
  bus.publish(topic, Ping{1});
  bus.poll(sub, 10);
  auto after = alloc_counter::allocations();

  return seen == 1 && before == after;
}

bool test_event_ordering() {
  eventbus::EventBus<64>::Config cfg;
  cfg.max_topics = 1;
  cfg.max_subscribers = 1;
  cfg.queue_capacity = 128;
  eventbus::EventBus<64> bus(cfg);

  auto topic = bus.register_topic("ping");
  eventbus::SubscriberConfig sub_cfg;
  auto sub = bus.add_subscriber("s", sub_cfg);
  bus.subscribe(sub, topic);

  std::atomic<int> last{-1};
  std::atomic<bool> ok{true};
  auto cb = [&](const Ping& p) {
    int expected = last.load(std::memory_order_relaxed) + 1;
    if (p.value != expected) {
      ok.store(false, std::memory_order_relaxed);
    }
    last.store(p.value, std::memory_order_relaxed);
  };
  bus.on<Ping>(sub, topic, cb);

  for (int i = 0; i < 100; ++i) {
    if (!bus.publish(topic, Ping{i})) {
      return false;
    }
  }
  bus.poll(sub, 200);
  return ok.load(std::memory_order_relaxed) && last.load(std::memory_order_relaxed) == 99;
}

bool test_backpressure_drop() {
  eventbus::EventBus<64>::Config cfg;
  cfg.max_topics = 1;
  cfg.max_subscribers = 1;
  cfg.queue_capacity = 2;
  eventbus::EventBus<64> bus(cfg);

  auto topic = bus.register_topic("ping");
  eventbus::SubscriberConfig sub_cfg;
  sub_cfg.backpressure = eventbus::BackpressurePolicy::DropNew;
  auto sub = bus.add_subscriber("s", sub_cfg);
  bus.subscribe(sub, topic);

  int seen = 0;
  auto cb = [&](const Ping&) { ++seen; };
  bus.on<Ping>(sub, topic, cb);

  auto r1 = bus.publish_detail(topic, Ping{1});
  auto r2 = bus.publish_detail(topic, Ping{2});
  auto r3 = bus.publish_detail(topic, Ping{3});
  auto r4 = bus.publish_detail(topic, Ping{4});

  bus.poll(sub, 10);

  const auto& counters = bus.counters(sub, topic);
  auto dropped = counters.dropped.load(std::memory_order_relaxed);
  auto delivered = counters.delivered.load(std::memory_order_relaxed);

  return r1.enqueued == 1 && r2.enqueued == 1 && r3.enqueued == 0 && r4.enqueued == 0 &&
         dropped == 2 && delivered == 2 && seen == 2;
}
