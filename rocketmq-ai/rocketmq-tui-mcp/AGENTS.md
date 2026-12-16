# Admin TUI MCP adapter

This is a standalone Cargo workspace. Use the repository root guide for general Rust and lifecycle rules.

- Expose only the six session tools defined by `rocketmq-tui-protocol`. The selected TUI owns
  authorization, command admission, execution and result projection. Keep Query and Control independent.
- Use `rocketmq-tui-transport` for local discovery and IPC. Never select a window by alias or open
  a new connection implicitly for an execution. Do not depend on Admin Core, the TUI or Broker clients.
- Reserve stdout for MCP messages. Keep arguments, credentials, paths, raw exceptions and short codes
  out of diagnostics. Cancelling an MCP wait must never issue a TUI cancellation.
- Run these checks from this directory. Inspect the dependency tree for the boundaries above.

```sh
cargo fmt --all -- --check
cargo test --locked
cargo clippy --locked --all-targets --no-deps -- -D warnings
cargo tree --locked -e features
```

Run the stdio tests with a real client and a controlled local window. For changes to shared protocol or
transport behavior, also run the relevant package tests from the repository root.
