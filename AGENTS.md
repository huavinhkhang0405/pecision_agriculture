# Precision Agriculture — Agent Operating Manual (`AGENTS.md`)

> **Language Policy**: All agent rules, skills, technical documentation, and code comments in
> this repository must be written in **English**.

## 1. Project Overview

Production-oriented Precision Agriculture and Smart Irrigation Decision Platform for the
Mekong Delta (An Giang & Dong Thap, Vietnam). The repository spans four runtime stacks:

| Stack | Directory | Purpose |
| --- | --- | --- |
| **Python ML & Edge** | `src/`, `scripts/`, `tests/`, `ERA5-Land/` | ERA5-Land reanalysis, FAO-56 soil balance, forecasting models, 500 EPS edge node |
| **Web Decision Platform** | `stitch_smart_irrigation_decision_platform/` | Node.js Express server, SSE telemetry, UI dashboard, Sentinel assistant |
| **Java DL4J Inference** | `java-dl4j/` | DeepLearning4J model inference module (`pom.xml`) |
| **ESP32 Firmware** | `firmware/` | PlatformIO / Wokwi C++ sensor node (`VWC Pin 32 + DHT22`) |
| **System Contracts** | `configs/` | Canonical feature, lineage, state, SLO, DLQ, routing, and schema YAML contracts |

Master end-to-end launcher: `run_all.py` (Python `.venv/bin/python` + Node.js).

## 2. Token-Aware Execution Scheduler (Direct vs. ECC)

Always select the lowest-cost execution tier that satisfies task risk and complexity. Full
rubric and policy live in `.agents/skills/execution-scheduler/SKILL.md` and
`.agents/ecc/scheduler_policy.yaml`.

| Tier | Mode | Trigger (Rubric Score) | Loaded Context |
| --- | --- | --- | --- |
| **Tier 1 (Default)** | **Direct (`AGENTS.md` + `SKILL.md`)** | Score `0–2`: `<= 3` files, 1 stack, no contract/schema changes | `AGENTS.md` + `0–2` relevant skills + `CodeGraphContext`. **Do not load `.agents/ecc/`.** |
| **Tier 2** | **Hybrid (+1 ECC Specialist)** | Score `3–5`: `4–8` files or focused review/security/build recovery | Tier 1 + **1** targeted `.agents/ecc/agents/<role>.md` via subagent. |
| **Tier 3** | **Full ECC Multi-Agent** | Score `6+` or hard override: `>= 2` stacks, `configs/*_contract.yaml` changes, security audit, or multi-phase immutable plan | `.agents/ecc/contexts/` + `2–4` staged ECC subagents (`planner`, `architect`, stack reviewers, `security-reviewer`) + `immutable-plan-audit`. |

**Token Guardrails**:
- Keep `.agents/ecc/` strictly on-demand; never preload unused ECC agent or rule files.
- De-escalate to Tier 1 for trivial follow-ups, formatting, or documentation updates.

## 3. CodeGraphContext-First Scanning

`CodeGraphContext` (`cgc`) indexes this repository into FalkorDB (MCP config:
`~/.gemini/config/mcp_config.json`, mirror: `.agents/mcp/codegraphcontext.json`).

- **Before** broad `grep` or reading `> 3` files, use `CodeGraphContext` MCP tools
  (`find_code`, `analyze_code_relationships`, `find_most_complex_functions`, `find_dead_code`)
  to locate exact file paths, line ranges, and caller/callee blast radius.
- Refresh the graph after major structural edits:
  `cgc index /home/rockyhua/projects/pecision_agriculture --no-progress`
- Respect `.cgcignore` (excludes `.venv/`, `node_modules/`, `data/`, `models/`, `firmware/.pio/`, `java-dl4j/target/`).

## 4. Workspace Skills & ECC Routing

| Skill / Resource | Path | When to Activate |
| --- | --- | --- |
| **Immutable Plan Audit** | `.agents/skills/immutable-plan-audit/SKILL.md` | Freezing, executing, or auditing multi-step plans and contract invariants |
| **Execution Scheduler** | `.agents/skills/execution-scheduler/SKILL.md` | Scoring task complexity and choosing Direct vs. Hybrid vs. ECC mode |
| **CodeGraphContext** | `.agents/skills/code-graph-context/SKILL.md` | Graph-backed symbol lookup, dependency tracing, and blast-radius analysis |
| **UI/UX Pro Max** | `.agents/skills/ui-ux-pro-max/SKILL.md` | Designing, building, or reviewing dashboard UI/UX in `stitch_smart_irrigation_decision_platform/` |
| **ECC Multi-Agent Harness** | `.agents/ecc/MANIFEST.md` | Tier 2 / Tier 3 specialist roles (`planner`, `architect`, `python/java/cpp-reviewer`, `security-reviewer`, `silent-failure-hunter`, `tdd-guide`) |

## 5. Verification & Invariant Standards

- **Contract Integrity**: Never alter `configs/*_contract.yaml` or `configs/schemas/` without
  running `tests/verify_system_contracts.py` and `tests/verify_feature_lineage.py`.
- **Evidence-Based Completion**: Report exact commands run and observed results. Do not claim
  tests pass without executing them.
- **No Secrets**: Never commit or echo values from `.env` or `.cdsapirc`.
