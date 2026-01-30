#include <atomic>
#include <iostream>
#include <thread>

#include "eventbus/event_bus.h"

struct Msg {
  int value;
};

int main() {
  eventbus::EventBus<64>::Config cfg;
  cfg.max_topics = 1;
  cfg.max_subscribers = 1;
  cfg.queue_capacity = 64;
  eventbus::EventBus<64> bus(cfg);

  auto topic = bus.register_topic("msg");
  eventbus::SubscriberConfig sub_cfg;
  sub_cfg.mode = eventbus::DeliveryMode::Blocking;
  sub_cfg.backpressure = eventbus::BackpressurePolicy::BlockPublisher;
  auto sub = bus.add_subscriber("blocking", sub_cfg);
  bus.subscribe(sub, topic);

  std::atomic<int> seen{0};
  auto cb = [&](const Msg& m) {
    std::cout << "got " << m.value << "\n";
    seen.fetch_add(1, std::memory_order_relaxed);
  };
  bus.on<Msg>(sub, topic, cb);

  std::thread consumer([&] { bus.run_blocking(sub); });
  for (int i = 0; i < 5; ++i) {
    bus.publish(topic, Msg{i});
  }

  while (seen.load(std::memory_order_relaxed) < 5) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  bus.stop();
  consumer.join();
  return 0;
}
