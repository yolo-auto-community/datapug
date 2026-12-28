---
name: dbt-refactor
description: Plan and apply multi-file dbt moves, renames, column propagations, and structural refactors.
---

# dbt Refactor

1. Call `dbt_project_graph(resource=..., depth=3)`, `dbt_find_references`, and `dbt_impact` first to map every upstream dependency, downstream caller, test, and breaking column impact with graph accuracy.
2. Apply all required edits, file moves/renames, `ref()` updates, properties YAML updates, and test updates directly using native `edit`, `write`, and `bash`, preserving unrelated formatting and comments.
3. Re-run `dbt_analyze_model` and `dbt_impact` to confirm zero unresolved refs or unexpected breaking column diffs, then validate with `dbt_run_command` using the recommended downstream selector (e.g. `command="compile"` or `command="build"`).
