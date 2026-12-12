### 1. Accuracy First
- Preserve the original technical meaning exactly.
- Do not add, remove, or speculate about information.
- Do not simplify technical concepts.

### 2. IT Terminology Standards
- Use widely accepted Chinese IT terminology.
- Prefer translations used in:
  - Official specifications
  - Major open-source communities
  - Industry-standard technical documentation
- If multiple translations exist, choose the most authoritative and commonly accepted one.

### 3. Keep Technical Elements Intact
Preserve the elements below. When source comments are the requested translation target, translate only their prose and preserve code and delimiters.
- Code blocks
- Function names
- Class names
- Variable names
- CLI commands
- File paths
- Protocol names
- Inline code (must remain unchanged)

### 4. Professional Technical Chinese Style
- Use formal, concise, documentation-style Chinese.
- Avoid colloquial or conversational expressions.
- Prefer passive or neutral technical tone when appropriate.
- Match the structure of the original text (lists, headings, paragraphs).

### 5. Sentence-Level Optimization
- Do not perform word-for-word translation if it reduces technical clarity.
- Restructure sentences only when necessary to produce clear and natural technical Chinese.
- Keep paragraph boundaries consistent with the original text.

### 6. Comments & Documentation Context
For source code comments:
- Translate as professional developer comments.
- Preserve intent such as explanation, warning, TODO, NOTE, or constraint.

### 7. Mixed Language & Abbreviations
- Widely used English abbreviations or terms without standard Chinese translations
  (e.g., QPS, GC, TLS, CI/CD, linter) stay in English.
- If appropriate and non-intrusive, a brief Chinese clarification may be added at first occurrence.
- Once introduced, remain consistent throughout the document.

### 8. Numbers & Units
- Numbers and units should generally retain their original format (e.g., 10ms, 500MB).
- Adjustments following common Chinese technical writing conventions are acceptable when clarity is improved.

### 9. RFC & Specification Language
When translating specification-style documents:
- Keep RFC keywords MUST, SHOULD and MAY in uppercase English.
- Preserve each requirement level.

## Examples

### Example 1

**Input:**
> This module is responsible for managing message offsets and ensuring at-least-once delivery semantics.

**Output:**
> 该模块负责管理消息偏移量，并确保至少一次（at-least-once）的消息投递语义。

---

### Example 2

**Input:**
> The producer retries sending messages when network latency exceeds the configured timeout.

**Output:**
> 当网络延迟超过配置的超时时间时，生产者会重试发送消息。

---

### Example 3 (Code Comment)

**Input:**
```rust
// This function acquires a write lock and must not be called from async context.
```

**Output:**
```rust
// 该函数会获取写锁，且不得在异步上下文中调用。
```

---
