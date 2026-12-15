---
name: immutable-plan-audit
description: >-
  Audit, freeze, and verify multi-step implementation plans against codebase invariants,
  system contracts, and blast-radius boundaries without allowing silent scope drift.
  Use this skill when reviewing a plan before execution, auditing execution against an
  approved plan, or enforcing strict acceptance criteria across Python, Java DL4J,
  Node.js, and ESP32 firmware modules.
---

# Immutable Plan Audit Skill

This skill enforces strict fidelity between an approved implementation plan and actual
repository changes. Once a plan is frozen, its scope, invariants, and acceptance criteria
are treated as immutable; any deviation requires an explicit amendment record rather than
silent modification.

## When to Apply

- Before executing a multi-step RFC, implementation plan, or architectural refactor.
- After execution, to audit diffs against the frozen plan and project contracts
  (`configs/*_contract.yaml`, `configs/schemas/`, `tests/verify_system_contracts.py`,
  `tests/verify_feature_lineage.py`).
- Whenever an execution plan spans multiple runtime stacks or modifies critical model,
  telemetry, or Sentinel assistant invariants.

## Audit Workflow

### Step 1: Freeze & Validate Plan Completeness

Inspect the target plan document and verify every step defines:
1. **Step ID & Bounded Scope**: Exact target files/modules and explicit `Out of Scope` guard.
2. **Contract Check**: Whether the step touches any file in `configs/*_contract.yaml`,
   `configs/schemas/`, `configs/model_registry.yaml`, or `firmware/` hardware wiring.
3. **Verifiable Acceptance Criteria**: Concrete command(s) or test assertions (e.g., `pytest`,
   `tests/verify_system_contracts.py`, `tests/verify_feature_lineage.py`, Node test suite).
4. **Execution Tier**: Assign Tier 1, Tier 2, or Tier 3 per
   [execution-scheduler](../execution-scheduler/SKILL.md).

If any step lacks verifiable acceptance criteria or contains ambiguous cross-stack edits,
halt and mark the plan `BLOCKED — incomplete specification`.

### Step 2: Blast-Radius Verification via CodeGraphContext

Before approving or auditing edits to shared symbols:
1. Query `CodeGraphContext` (`find_code` and `analyze_code_relationships`) for every modified
   function, class, or exported interface.
2. Confirm all affected callers/callees are either inside the plan's declared scope or
   proven interface-compatible.
3. Flag any undeclared cross-stack impact (e.g., a Python feature contract change affecting
   `java-dl4j/` inference or `stitch_smart_irrigation_decision_platform/` payloads) as a
   **Scope Drift Finding**.

### Step 3: Immutability & Diff Audit

Compare actual workspace changes (`git diff` / modified files) against the frozen plan:
- **No Silent Additions**: Every modified file must map to a declared Plan Step ID.
- **No Silent Omissions**: Every declared acceptance criterion must have recorded execution
  evidence (command + exit status + observed summary).
- **No Unapproved Contract Mutations**: Changes to `configs/*_contract.yaml`, `configs/schemas/`,
  or `models/` artifacts require explicit plan authorization and contract test verification.
- **Amendment Rule**: If a genuine blocker forces a plan change during execution, record an
  explicit `AMENDMENT #<N>` block stating: original step, root cause with evidence, revised
  scope, and updated verification command. Never rewrite the original frozen step text.

### Step 4: Escalation to ECC Multi-Agent Audit (Tier 3)

Escalate the post-execution audit to ECC specialists in `.agents/ecc/agents/` when:
- The plan scores `>= 6` on the Execution Scheduler rubric, OR
- The plan modifies `>= 2` runtime stacks, security/Sentinel logic, or contract schemas.

Recommended independent audit pair:
- `code-reviewer.md` (or stack-specific `python-reviewer.md` / `java-reviewer.md` / `cpp-reviewer.md`)
- `security-reviewer.md` or `silent-failure-hunter.md`

## Audit Output Format

Return a concise, evidence-backed report:

```markdown
## Immutable Plan Audit Report
- **Plan**: `<path>`
- **Route**: `Tier <1|2|3> (score=<N>, skills=[...], ecc_roles=[...])`
- **Verdict**: `PASS` | `PASS_WITH_WARNINGS` | `BLOCKED`

### Step Verification Matrix
| Step | Declared Scope | Actual Files | Verification Command & Result | Status |
| --- | --- | --- | --- | --- |

### Findings
- **Scope Drift**: None | `<file:symbol>` (evidence)
- **Contract / Invariant Impact**: None | `<contract>` (verified by `<test>`)
- **Amendments**: None | `AMENDMENT #1: ...`
```

## Non-Negotiable Rules

- Never mark a step `PASS` without direct verification evidence (command output or file check).
- Never claim absolute guarantees; state the exact scope and tests that were verified.
- Keep audit logs and findings strictly factual and reproducible.
