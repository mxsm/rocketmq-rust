# Disposable lab worker

## Scope

This package is a root workspace member. Follow the root instructions for shared changes.

- Keep the Broker and NameServer dependencies inside the worker. The admin CLI starts the
  sibling executable, owns its stdin pipe and removes its private directory after exit.
- Run both services under one `RuntimeOwner` using the public service builders. Keep every
  listener on IPv4 loopback, including the Broker fast port and HA. Disable health probes.
- Accept a single bounded request with the six supported Broker settings. Construct all paths,
  identities and addresses locally. Use fresh signing material only for authenticated rehearsals.
- Treat the store as disposable. Check the owner's lease before starting and keep the worker
  lock through shutdown. Never reopen a store or reuse a session for a second request.
- Keep protocol changes synchronized with the CLI launcher and the real-process tests.
  Exclude credentials, request bodies and source metadata from diagnostics.

## Validation

Run the focused worker checks from the workspace root.

```bash
cargo fmt -p rocketmq-lab -- --check
cargo test -p rocketmq-lab
```

For Linux end-to-end validation, export `CARGO_TARGET_DIR` and build the five executables in
the same target directory. The harness starts its own two Brokers and NameServer.

```bash
cargo build -p rocketmq-admin-cli -p rocketmq-lab -p rocketmq-broker -p rocketmq-namesrv --bins
python3 -B rocketmq-lab/tests/e2e/acceptance.py
```
