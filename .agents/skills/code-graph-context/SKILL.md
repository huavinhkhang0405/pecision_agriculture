---
name: code-graph-context
description: >-
  Use CodeGraphContext (CGC) graph-backed MCP tools and CLI to scan, locate symbols,
  trace callers/callees, and assess change blast radius before performing broad file reads
  or repository-wide text searches. Use this skill whenever exploring codebase architecture,
  refactoring cross-module functions, auditing plans, or minimizing context token usage.
---

# CodeGraphContext (CGC) Project Scanning Skill

CodeGraphContext (`https://github.com/CodeGraphContext/CodeGraphContext.git`) parses this
repository (Python, JavaScript/Node.js, Java DL4J, and C++ ESP32 firmware) into a queryable
code graph backed by FalkorDB. Querying the graph first avoids blind full-repo scans and
reduces prompt token overhead.

## Prerequisite & Index Maintenance

- **MCP Server**: Configured in `~/.gemini/config/mcp_config.json` and mirrored at
  `.agents/mcp/codegraphcontext.json` (`cgc mcp start`).
- **Ignore Rules**: `.cgcignore` excludes `.venv/`, `node_modules/`, `data/`, `models/`,
  `reports/`, `firmware/.pio/`, `java-dl4j/target/`, and `.agents/`.
- **Refresh Index** after major structural changes or before a full audit:

```bash
cgc index /home/rockyhua/projects/pecision_agriculture --no-progress
```

- **Check Indexed Projects**:

```bash
cgc list
```

## Graph-First Scanning Protocol

Before running recursive `grep` or reading multiple large files, query the code graph:

1. **Locate Symbols (`find_code`)**:
   Find exact definitions for functions, classes, or modules by name or pattern instead of
   scanning directories blindly.
2. **Trace Blast Radius (`analyze_code_relationships`)**:
   Before modifying any shared function, contract loader, feature extractor, or API route,
   inspect callers, callees, imports, and inheritance chains to bound the edit scope.
3. **Detect Complexity Hotspots (`find_most_complex_functions`)**:
   Prioritize review or refactoring targets by cyclomatic complexity rather than reading
   every module sequentially.
4. **Identify Unused Code (`find_dead_code`)**:
   Verify whether legacy helpers or unused exports can be safely removed during cleanup.

## Token-Optimization Rules

- **Graph -> Targeted Read**: Query `CodeGraphContext` to obtain exact file paths and line
  ranges, then read only those line spans with `read_file`.
- **Fallback Policy**: If the MCP server is unavailable in the current session, run `cgc`
  CLI queries or fall back to scoped file/symbol searches inside the relevant subdirectory
  (`src/`, `stitch_smart_irrigation_decision_platform/src/`, `java-dl4j/src/`, `firmware/src/`).
- **Never Index Artifacts**: Keep `.cgcignore` updated so generated datasets, checkpoints,
  and dependencies do not pollute the graph.
