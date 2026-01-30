#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "eventbus/platform.h"
#include "eventbus/spsc_ring.h"

namespace eventbus {

using TopicId = uint32_t;
using SubscriberId = uint32_t;

enum class BackpressurePolicy : uint8_t {
  DropNew,
  BlockPublisher,
  YieldThenSpin
};

enum class DeliveryMode : uint8_t {
  Polling,
  Blocking
};

struct SubscriberConfig {
  BackpressurePolicy backpressure = BackpressurePolicy::DropNew;
  DeliveryMode mode = DeliveryMode::Polling;
  uint32_t max_spin_iters = 1000;
};

template <size_t MaxPayload>
struct InlineEvent {
  uint32_t type_id = 0;
  uint32_t size = 0;
  alignas(8) std::byte payload[MaxPayload];
};

namespace detail {

constexpr uint32_t fnv1a_32(const char* data, size_t size) noexcept {
  uint32_t hash = 2166136261u;
  for (size_t i = 0; i < size; ++i) {
    hash ^= static_cast<uint32_t>(data[i]);
    hash *= 16777619u;
  }
  return hash;
}

template <typename T>
consteval uint32_t type_id() {
#if defined(__clang__) || defined(__GNUC__)
  constexpr const char* name = __PRETTY_FUNCTION__;
#elif defined(_MSC_VER)
  constexpr const char* name = __FUNCSIG__;
#else
  constexpr const char* name = "unknown";
#endif
  return fnv1a_32(name, std::char_traits<char>::length(name));
}

}  // namespace detail

template <size_t MaxPayload = 256>
class EventBus {
public:
  struct Config {
    uint32_t max_topics = 64;
    uint32_t max_subscribers = 64;
    uint32_t queue_capacity = 1024;
  };

  using RawCallback = void (*)(void* user, const void* data, size_t size);

  explicit EventBus(const Config& cfg)
      : config_(cfg),
        topics_(cfg.max_topics),
        topic_subs_(cfg.max_topics),
        subscribers_(cfg.max_subscribers) {
    for (auto& topic : topic_subs_) {
      topic.ids.resize(cfg.max_subscribers);
    }
    for (auto& sub : subscribers_) {
      sub.topic_ids.resize(cfg.max_topics);
      sub.callbacks.resize(cfg.max_topics);
      sub.queues.resize(cfg.max_topics);
      sub.counters.resize(cfg.max_topics);
    }
  }

  EventBus(const EventBus&) = delete;
  EventBus& operator=(const EventBus&) = delete;

  TopicId register_topic(const std::string& name) {
    ensure_not_running();
    if (topic_count_ >= config_.max_topics) {
      return invalid_id();
    }
    const TopicId id = topic_count_++;
    topics_[id] = name;
    return id;
  }

  SubscriberId add_subscriber(const std::string& name, const SubscriberConfig& cfg) {
    ensure_not_running();
    if (subscriber_count_ >= config_.max_subscribers) {
      return invalid_id();
    }
    const SubscriberId id = subscriber_count_++;
    Subscriber& sub = subscribers_[id];
    sub.name = name;
    sub.cfg = cfg;
    return id;
  }

  void subscribe(SubscriberId subscriber, TopicId topic) {
    ensure_not_running();
    if (!valid_subscriber(subscriber) || !valid_topic(topic)) {
      return;
    }
    Subscriber& sub = subscribers_[subscriber];
    if (!subscribed(sub, topic)) {
      sub.topic_ids[sub.topic_count++] = topic;
      topic_subs_[topic].ids[topic_subs_[topic].count++] = subscriber;
      sub.queues[topic] = std::make_unique<SpscRingBuffer<InlineEvent<MaxPayload>>>(
          config_.queue_capacity);
    }
  }

  template <class T, class F>
  void on(SubscriberId subscriber, TopicId topic, F& callback) {
    ensure_not_running();
    if (!valid_subscriber(subscriber) || !valid_topic(topic)) {
      return;
    }
    auto& entry = subscribers_[subscriber].callbacks[topic];
    entry.type_id = detail::type_id<T>();
    entry.user = &callback;
    entry.fn = [](void* user, const void* data, size_t size) {
      if (size != sizeof(T)) {
        return;
      }
      auto& cb = *static_cast<F*>(user);
      cb(*static_cast<const T*>(data));
    };
    entry.enabled = true;
  }

  template <class T>
  void on(SubscriberId subscriber, TopicId topic, void (*callback)(const T&)) {
    ensure_not_running();
    if (!valid_subscriber(subscriber) || !valid_topic(topic)) {
      return;
    }
    auto& entry = subscribers_[subscriber].callbacks[topic];
    entry.type_id = detail::type_id<T>();
    entry.user = reinterpret_cast<void*>(callback);
    entry.fn = [](void* user, const void* data, size_t size) {
      if (size != sizeof(T)) {
        return;
      }
      auto cb = reinterpret_cast<void (*)(const T&)>(user);
      cb(*static_cast<const T*>(data));
    };
    entry.enabled = true;
  }

  void on_raw(SubscriberId subscriber, TopicId topic, RawCallback callback, void* user) {
    ensure_not_running();
    if (!valid_subscriber(subscriber) || !valid_topic(topic)) {
      return;
    }
    auto& entry = subscribers_[subscriber].callbacks[topic];
    entry.type_id = 0;
    entry.user = user;
    entry.fn = callback;
    entry.enabled = true;
  }

  template <class T>
  bool publish(TopicId topic, const T& event) {
    auto result = publish_detail(topic, event);
    return result.enqueued > 0;
  }

  struct PublishResult {
    uint32_t enqueued = 0;
    uint32_t dropped = 0;
    uint32_t subscribers = 0;
  };

  template <class T>
  PublishResult publish_detail(TopicId topic, const T& event) {
    static_assert(std::is_trivially_copyable_v<T>, "Event must be trivially copyable");
    PublishResult result{};
    if (!valid_topic(topic)) {
      return result;
    }
    seal_if_needed();
    InlineEvent<MaxPayload> msg;
    msg.type_id = detail::type_id<T>();
    msg.size = static_cast<uint32_t>(sizeof(T));
    if (msg.size > MaxPayload) {
      return result;
    }
    std::memcpy(msg.payload, &event, sizeof(T));

    const TopicSubs& subs = topic_subs_[topic];
    result.subscribers = static_cast<uint32_t>(subs.count);
    for (size_t i = 0; i < subs.count; ++i) {
      auto sid = subs.ids[i];
      auto& sub = subscribers_[sid];
      auto& queue = sub.queues[topic];
      if (!queue) {
        continue;
      }
      bool was_empty = false;
      if (enqueue_with_policy(*queue, sub.cfg, msg, was_empty)) {
        ++result.enqueued;
        sub.counters[topic].published.fetch_add(1, std::memory_order_relaxed);
        if (sub.cfg.mode == DeliveryMode::Blocking && was_empty) {
          std::lock_guard<std::mutex> lock(sub.notify_mutex);
          sub.notify_flag = true;
          sub.notify_cv.notify_one();
        }
      } else {
        ++result.dropped;
        sub.counters[topic].dropped.fetch_add(1, std::memory_order_relaxed);
      }
    }
    return result;
  }

  size_t poll(SubscriberId subscriber, size_t max_events) {
    if (!valid_subscriber(subscriber)) {
      return 0;
    }
    seal_if_needed();
    Subscriber& sub = subscribers_[subscriber];
    size_t processed = 0;
    InlineEvent<MaxPayload> msg;
    for (size_t i = 0; i < sub.topic_count && processed < max_events; ++i) {
      TopicId topic = sub.topic_ids[i];
      auto& queue = sub.queues[topic];
      auto& cb = sub.callbacks[topic];
      while (processed < max_events && queue && queue->pop(msg)) {
        if (cb.enabled && (cb.type_id == 0 || cb.type_id == msg.type_id)) {
          cb.fn(cb.user, msg.payload, msg.size);
          sub.counters[topic].delivered.fetch_add(1, std::memory_order_relaxed);
        }
        ++processed;
      }
    }
    return processed;
  }

  uint32_t pending(SubscriberId subscriber, TopicId topic) const {
    if (!valid_subscriber(subscriber) || !valid_topic(topic)) {
      return 0;
    }
    const auto& queue = subscribers_[subscriber].queues[topic];
    return queue ? queue->size_approx() : 0;
  }

  void run_blocking(SubscriberId subscriber) {
    if (!valid_subscriber(subscriber)) {
      return;
    }
    seal_if_needed();
    Subscriber& sub = subscribers_[subscriber];
    while (!stop_.load(std::memory_order_acquire)) {
      poll(subscriber, sub.topic_count ? config_.queue_capacity : 0);
      std::unique_lock<std::mutex> lock(sub.notify_mutex);
      sub.notify_cv.wait(lock, [&] {
        return sub.notify_flag || stop_.load(std::memory_order_acquire) ||
               subscriber_has_data(sub);
      });
      sub.notify_flag = false;
    }
  }

  void stop() {
    stop_.store(true, std::memory_order_release);
    for (auto& sub : subscribers_) {
      std::lock_guard<std::mutex> lock(sub.notify_mutex);
      sub.notify_flag = true;
      sub.notify_cv.notify_all();
    }
  }

  struct Counters {
    std::atomic<uint64_t> published{0};
    std::atomic<uint64_t> delivered{0};
    std::atomic<uint64_t> dropped{0};
  };

  const Counters& counters(SubscriberId subscriber, TopicId topic) const {
    return subscribers_[subscriber].counters[topic];
  }

  static constexpr TopicId invalid_id() noexcept { return ~TopicId{0}; }

private:
  struct CallbackEntry {
    uint32_t type_id = 0;
    RawCallback fn = nullptr;
    void* user = nullptr;
    bool enabled = false;
  };

  struct Subscriber {
    std::string name;
    SubscriberConfig cfg;
    std::vector<TopicId> topic_ids;
    size_t topic_count = 0;
    std::vector<CallbackEntry> callbacks;
    std::vector<std::unique_ptr<SpscRingBuffer<InlineEvent<MaxPayload>>>> queues;
    std::vector<Counters> counters;
    std::mutex notify_mutex;
    std::condition_variable notify_cv;
    bool notify_flag = false;
  };

  struct TopicSubs {
    std::vector<SubscriberId> ids;
    size_t count = 0;
  };

  bool valid_topic(TopicId topic) const noexcept { return topic < topic_count_; }
  bool valid_subscriber(SubscriberId subscriber) const noexcept {
    return subscriber < subscriber_count_;
  }

  bool subscribed(const Subscriber& sub, TopicId topic) const noexcept {
    for (size_t i = 0; i < sub.topic_count; ++i) {
      if (sub.topic_ids[i] == topic) {
        return true;
      }
    }
    return false;
  }

  bool enqueue_with_policy(SpscRingBuffer<InlineEvent<MaxPayload>>& queue,
                           const SubscriberConfig& cfg,
                           const InlineEvent<MaxPayload>& msg,
                           bool& was_empty) {
    if (queue.push(msg, &was_empty)) {
      return true;
    }
    if (cfg.backpressure == BackpressurePolicy::DropNew) {
      return false;
    }
    uint32_t spins = 0;
    while (!stop_.load(std::memory_order_acquire)) {
      if (queue.push(msg, &was_empty)) {
        return true;
      }
      if (++spins >= cfg.max_spin_iters) {
        if (cfg.backpressure == BackpressurePolicy::YieldThenSpin) {
          std::this_thread::yield();
        } else {
          std::this_thread::sleep_for(std::chrono::microseconds(1));
        }
        spins = 0;
      } else {
        cpu_relax();
      }
    }
    return false;
  }

  bool subscriber_has_data(const Subscriber& sub) const {
    for (size_t i = 0; i < sub.topic_count; ++i) {
      TopicId topic = sub.topic_ids[i];
      const auto& queue = sub.queues[topic];
      if (queue && !queue->empty()) {
        return true;
      }
    }
    return false;
  }

  void ensure_not_running() const {
#ifndef NDEBUG
    if (running_.load(std::memory_order_acquire)) {
      std::abort();
    }
#endif
  }

  void seal_if_needed() {
    bool expected = false;
    if (running_.compare_exchange_strong(expected, true)) {
      publisher_thread_id_ = std::this_thread::get_id();
    }
#ifndef NDEBUG
    if (std::this_thread::get_id() != publisher_thread_id_) {
      std::abort();
    }
#endif
  }

  Config config_;
  std::vector<std::string> topics_;
  std::vector<TopicSubs> topic_subs_;
  std::vector<Subscriber> subscribers_;
  std::atomic<bool> running_{false};
  std::atomic<bool> stop_{false};
  std::thread::id publisher_thread_id_{};
  TopicId topic_count_ = 0;
  SubscriberId subscriber_count_ = 0;
};

}  // namespace eventbus
