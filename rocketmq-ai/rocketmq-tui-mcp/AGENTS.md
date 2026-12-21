# Admin TUI MCP adapter

This is a standalone Cargo workspace. Use the repository root guide for general Rust and lifecycle rules.

- Expose only the eight session tools defined by `rocketmq-tui-protocol`. The selected TUI owns
  authorization, command admission, execution and result projection. Keep Query and Control independent.
- Use `rocketmq-tui-transport` for local discovery and IPC. Never select a window by alias or open
  a new connection implicitly for an execution. Do not depend on Admin Core, the TUI or Broker clients.
- Send `tui_propose_change` once for a draft with protocol-approved public fields only. The TUI
  requires `--agent-proposal-trial` for commands beyond `topic.update`. Never submit a write or
  add a confirmation tool. Only the operator in the paired window can execute a change.
- Send `tui_set_view` once on the existing connection for its currently visible result. Accept only
  `chart` or `table` and return the actual view reported by the window, including table fallback.
  Never switch focus, recover a hidden result or rerun a query to change its view.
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
