# Contributing

Thanks for your interest in contributing.

## Development

- Build: `cmake -S . -B build && cmake --build build`
- Tests: `./build/eventbus_tests`
- Bench: `./build/eventbus_bench --subs 4 --duration 2000`

## Guidelines

- Keep hot-path code allocation-free.
- Favor explicit memory orderings for atomics.
- Add tests for concurrency and backpressure changes.
