---
name: execution-scheduler
description: >-
  Token-aware task router that decides between Lightweight Direct Mode (AGENTS.md + SKILL.md),
  Hybrid Mode (+1 ECC specialist), and Full ECC Multi-Agent Mode (.agents/ecc/). Use this skill
  at the start of non-trivial tasks to minimize token consumption while preserving quality and
  verification rigor.
---

# Token-Aware Execution Scheduler

This skill implements the scheduling mechanism that selects between relying on
`AGENTS.md` + targeted `SKILL.md` files (low token cost) versus escalating to the ECC
multi-agent harness in `.agents/ecc/` (higher token cost, stronger separation of concerns).

Policy specification: [scheduler_policy.yaml](../../ecc/scheduler_policy.yaml)
ECC catalog: [MANIFEST.md](../../ecc/MANIFEST.md)

## Scheduling Algorithm

At the start of any multi-step task, score the request against the 5 rubric factors before
loading extra rules or spawning subagents:

| Factor | 0 pts | 1–2 pts | 3–4 pts |
| --- | --- | --- | --- |
| **File spread** | 1–3 files (0) | 4–8 files (1) | 9+ files (3) |
| **Cross-stack boundary** | 1 stack (0) | 2 stacks (2) | 3+ stacks (4) |
| **Contract / schema impact** | None (0) | Read-only dependency (1) | Modifies `configs/*_contract.yaml` or `schemas/` (3) |
| **Verification / risk** | Routine unit test (0) | Integration / UI check (1) | Security / Sentinel invariants / immutable plan gate (3) |
| **Ambiguity** | Clear & bounded (0) | Moderate unknowns (1) | Architectural uncertainty (2) |

### Routing Decision

1. **Score 0–2 → Tier 1: Lightweight Direct Mode (`AGENTS.md` + `SKILL.md`)**
   - Do **not** load `.agents/ecc/` files or spawn ECC subagents.
   - Use `CodeGraphContext` (`find_code`, `analyze_code_relationships`) to locate exact lines.
   - Activate at most 1–2 relevant skills (e.g., `ui-ux-pro-max` for dashboard UI, `code-graph-context` for exploration).
   - Implement and run targeted tests directly.

2. **Score 3–5 → Tier 2: Hybrid Assisted Mode (`AGENTS.md` + `SKILL.md` + 1 ECC Specialist)**
   - Implement in the primary agent using `AGENTS.md` + targeted `SKILL.md`.
   - Select **one** ECC specialist from `.agents/ecc/agents/` matching the highest risk (e.g., `python-reviewer.md`, `java-reviewer.md`, `cpp-reviewer.md`, `security-reviewer.md`, or `silent-failure-hunter.md`).
   - Run that single specialist via `invoke_subagent` with a bounded diff/file list instead of passing the entire repo.

3. **Score 6+ (or Hard Override) → Tier 3: Full ECC Multi-Agent Mode**
   - Load the matching ECC context (`.agents/ecc/contexts/research.md`, `dev.md`, or `review.md`).
   - Decompose execution into isolated stages:
     - **Stage A (Plan / Explore)**: `planner.md` or `architect.md` + `CodeGraphContext` blast-radius map.
     - **Stage B (Implement)**: Primary agent or scoped worker per stack (`src/`, `java-dl4j/`, `firmware/`, `stitch_smart_irrigation_decision_platform/`).
     - **Stage C (Independent Audit)**: `code-reviewer.md` + `security-reviewer.md` (or stack-specific reviewer) verifying diffs against contracts and tests.
   - Pair with `immutable-plan-audit` when executing a frozen multi-step plan.

## Escalation & De-Escalation Rules

- **Escalate mid-task** if `analyze_code_relationships` reveals unexpected callers in another stack or a hidden dependency on `configs/*_contract.yaml`.
- **De-escalate** once cross-stack design and verification are resolved: do not keep multi-agent loops active for trivial follow-ups or formatting fixes.
- **Record the routing decision** in one line at the start of execution plans:
  `Route: Tier <1|2|3> (score=<N>, triggers=<factors>, skills=[...], ecc_roles=[...])`
