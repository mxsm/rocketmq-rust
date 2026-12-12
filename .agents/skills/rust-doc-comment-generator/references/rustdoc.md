## Standards & References

Follow these Rust documentation standards:

- [Rust API Guidelines — Documentation](https://rust-lang.github.io/api-guidelines/documentation.html)
- [The Rustdoc Book](https://doc.rust-lang.org/rustdoc/)
- [Rust Style Guide](https://doc.rust-lang.org/style-guide/)

## Supported Targets

This skill applies to the following Rust items:

- `struct`, `enum`, `union`
- `trait`
- `impl` blocks
- `fn` / `async fn`
- Modules (`mod`)
- `unsafe` blocks and functions

## Comment & Documentation Rules

### 1. Comment Types

| Context                       | Format                |
|-------------------------------|-----------------------|
| Public item                   | `///` Rustdoc comment |
| Module-level documentation    | `//!`                 |
| Private implementation detail | `//`                  |
| Unsafe API explanation        | `/// # Safety`        |

### 2. Rustdoc Section Usage

Include Rustdoc sections only when semantically relevant:

- `# Examples`
- `# Panics`
- `# Errors`
- `# Safety`
- `# Performance`

Empty or boilerplate sections are not allowed.

### 3. Language & Tone

- Use formal, neutral, technical language
- Avoid conversational or instructional phrasing
- Avoid marketing or subjective language
- Describe behavior, constraints, and guarantees precisely

✅ Correct:

> Represents the configuration used by the message consumer.

❌ Incorrect:

> This struct is very useful and highly optimized.

### 4. Blocking vs Async Behavior

#### Blocking APIs

Document blocking behavior explicitly.

```rust
/// Blocks the current thread until a message is available.
```

#### Async / Non-Blocking APIs

Document async behavior explicitly.

```rust
/// Asynchronously waits for the next message.
///
/// This function does not block the calling thread.
```

### 5. Unsafe Code Documentation

For an unsafe API, document caller obligations in a `# Safety` section. Immediately precede each unsafe block with `// SAFETY:` explaining how its invariants hold.

```rust
/// # Safety
///
/// The caller must ensure that the pointer is valid and properly aligned
/// for the duration of the call.
```

Vague or generic safety statements are forbidden.
