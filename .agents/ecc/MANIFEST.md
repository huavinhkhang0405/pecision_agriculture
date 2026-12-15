# ECC Multi-Agent Harness Manifest

- **Upstream Source**: `https://github.com/affaan-m/ECC` (Everything Claude Code)
- **Pinned Version**: `2.2.3`
- **Integration Strategy**: On-demand curated subset stored under `.agents/ecc/` (outside always-on rule roots) to prevent eager context bloat during lightweight tasks.

## Curated Specialist Agents (`.agents/ecc/agents/`)

| Role File | Domain Focus | Typical Trigger |
| --- | --- | --- |
| `planner.md` | Multi-step implementation planning | Ambiguous or cross-module feature plans |
| `architect.md` | System architecture & contract boundaries | Cross-stack changes (Python / Java / Node.js / ESP32) |
| `code-explorer.md` | Deep codebase exploration | Complex legacy tracing when graph lookup needs synthesis |
| `code-reviewer.md` | General diff & invariant review | Multi-file PRs or pre-merge checks |
| `python-reviewer.md` | Python ML, ERA5-Land, FastAPI/edge node | Changes in `src/`, `scripts/`, `tests/` |
| `java-reviewer.md` | Java DL4J inference module | Changes in `java-dl4j/` |
| `cpp-reviewer.md` | ESP32 / PlatformIO / Wokwi firmware | Changes in `firmware/` |
| `security-reviewer.md` | Security, secrets, input validation, Sentinel guardrails | Auth, API routes, assistant grounding, `.env`/config changes |
| `tdd-guide.md` | Test-first implementation & coverage | New contracts, bug regressions, invariant suites |
| `build-error-resolver.md` | Compilation & dependency recovery | Maven, PlatformIO, Node.js, or Python build failures |
| `refactor-cleaner.md` | Dead-code removal & structural cleanup | Post-feature cleanup paired with `CodeGraphContext` |
| `silent-failure-hunter.md` | Swallowed errors, telemetry drops, DLQ gaps | Streaming, Kafka, MQTT, or edge-node reliability work |

## Context Modes (`.agents/ecc/contexts/`)

- `dev.md` — Implementation-focused execution context.
- `research.md` — Exploration and architecture analysis context.
- `review.md` — Verification, audit, and defect-hunting context.

## Stack-Specific Rules (`.agents/ecc/rules/`)

Loaded on demand by ECC specialists only when scheduled:
- `common/` — Universal engineering, testing, and security baselines.
- `python/` — Python ML & backend conventions.
- `java/` — Java DL4J conventions.
- `cpp/` — Embedded C++ / ESP32 conventions.
- `web/` — Frontend/web platform conventions.

## Execution Invocation in Antigravity

When the Execution Scheduler routes a task to **Tier 2** or **Tier 3**:
1. Read only the required `.agents/ecc/agents/<role>.md` and matching `.agents/ecc/rules/<stack>/` file(s).
2. Spawn isolated subagents using `define_subagent` / `invoke_subagent`, passing the ECC role prompt and bounded file scope.
3. Keep the parent coordinator context lean by summarizing subagent outputs into actionable diffs and verification evidence.
