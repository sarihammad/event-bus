#include <iostream>
#include <thread>

#include "eventbus/event_bus.h"

struct PriceTick {
  int64_t id;
  double price;
};

int main() {
  eventbus::EventBus<64>::Config cfg;
  cfg.max_topics = 2;
  cfg.max_subscribers = 2;
  cfg.queue_capacity = 1024;
  eventbus::EventBus<64> bus(cfg);

  auto topic = bus.register_topic("ticks");
  eventbus::SubscriberConfig sub_cfg;
  auto sub = bus.add_subscriber("printer", sub_cfg);
  bus.subscribe(sub, topic);

  auto on_tick = [&](const PriceTick& tick) {
    std::cout << "tick " << tick.id << " price=" << tick.price << "\n";
  };
  bus.on<PriceTick>(sub, topic, on_tick);

  for (int i = 0; i < 5; ++i) {
    bus.publish(topic, PriceTick{i, 100.0 + i});
    bus.poll(sub, 8);
  }

  return 0;
}
