# Use the AI assistant and control what it shares

Connect an optional OpenAI-compatible provider, work on SQL and dbt projects with native [oh-my-pi (`omp`)](install.md#optional-omp-agent-runtime) Protocol v2 sessions backed by ShadowGit turn history, and control exactly what DataPug shares, checks, or executes. For inline suggestions as you type, see [AI completion](completion.md#ai-completion). [User guide](../GUIDE.md)

## Why DataPug's AI is built for dbt

When the official **`datapug-dbt`** extension is installed and a dbt project is open, DataPug connects OMP directly to the IDE's live workspace engine instead of forcing the model to grep through files or parse raw terminal logs:

- **Instant Turn-1 dbt workspace context** — every turn automatically starts with a bounded snapshot of your active model's DAG neighborhood (upstream/downstream neighbors and attached tests), live offline SQL/Jinja diagnostics and join fanout risks, the latest `Runs` failure summary, and resolved `@resource` mentions.
- **10 native dbt IDE host tools** — the assistant can query DataPug's in-memory DAG, offline static analyzer, lineage/impact planner, AST-verified rename planner, run history, and target-guarded dbt runner in milliseconds.
- **Warm dynamic skill switching** — switching between `/fix`, `/test`, `/impact`, `/review`, `/health`, `/doc`, `/rename`, and `/compile` injects the matching specialized skill without restarting the OMP worker.
- **Live IDE synchronization** — disk edits reload clean open tabs automatically, record per-turn ShadowGit diffs with `+N -M` counts, and let you **Keep all**, **Revert turn**, or **Build affected** (`dbt build --select <changed>+`) in one click. AI-initiated `dbt_run_command` executions publish directly into DataPug's **Runs** panel, persist run history, refresh model health badges, and reload manifest diagnostics.

## dbt IDE superpower tools

| Tool | What it gives the assistant |
| --- | --- |
| `dbt_project_graph` | Instant in-memory DAG lookup for models, sources, seeds, snapshots, macros, tests, exposures, vars, columns, and multi-hop upstream/downstream neighbors. |
| `dbt_analyze_model` | Millisecond offline SQL+Jinja static analysis on saved files, live open drafts, or snippets: syntax/Jinja errors, unresolved `ref()`/`source()`, column-level lineage origins, join fanout / grain risks, missing sources, and verified `SELECT *` expansions. |
| `dbt_impact` | Downstream blast radius, breaking column/type diffs against Git/ShadowGit history, incremental `--full-refresh` blast radius, and optimal `dbt build --select ...` plan. |
| `dbt_compile_sql` | Authoritative manifest Jinja rendering with an automatic sandboxed offline preview fallback when `manifest.json` has not been built yet (still rejecting unresolved `ref()`/`source()`). |
| `dbt_find_references` | Graph-verified downstream callers, attached tests, and cursor-based symbol references across SQL and YAML. |
| `dbt_project_health` | One-call offline health audit of the entire project: broken refs/sources, join fanout risks, SQL diagnostics, untested models ranked by downstream impact, missing YAML, documentation coverage %, and leaf models. |
| `dbt_investigate_failure` | One-call root-cause failure diagnosis combining failed node reason, exact compiled test SQL, direct upstream models and tests, and live offline SQL/fanout analysis. |
| `dbt_plan_rename` | Graph- and AST-verified preview plan for renaming a model (`kind="model"`) or an output column (`kind="column"`) across SQL, tests, YAML properties, exposures, and selectors before touching disk. |
| `dbt_recent_runs` | Structured results from DataPug's **Runs** panel, including per-node status, row counts, execution times, and compiled failed-test SQL. |
| `dbt_run_command` | Target-guarded execution of `dbt compile`, `run`, `build`, `test`, `seed`, `snapshot`, `show`, `ls`, `parse`, or `debug` using DataPug's exact dbt runtime, `DBT_PROFILES_DIR`, and `DBT_TARGET`. Refuses writes on protected targets, returns structured per-node outcomes, and publishes the run directly to **Runs**. |

## Settings organization

AI controls are grouped under **Settings**:

| Settings section | What it controls |
| --- | --- |
| **AI: Providers & Models** | Provider profiles (base URL, model ID, **Populate models**, unified **Effort**, max output tokens, streaming usage opt-in, API key and custom headers in the OS keyring). |
| **AI: Runtime & Tools** | Optional OMP binary override and **Check runtime**, allowed native/host tools, tool approval mode (**Auto-approve** vs **Ask before writes**), restricted folders, and active-elapsed turn ceiling. |
| **AI: Data & Execution Permissions** | Schema metadata sharing, per-workspace query history, sample data and sample-row cap, SQL validation (`EXPLAIN` / plan-only checks), and opt-in bounded read-only SQL execution. |
| **AI: Assistance & Skills** | Inline AI completion while typing, auto-apply vs diff review for AI edits, auto-document new pages, and bundled **Skills** preview. |
| **AI: Usage** | Locally saved workspace totals across **Chat**, **Completion**, and **Utilities** (Page details, Document Project, Evidence, and Dreams). |

## Connect a provider

1. Open **Settings → AI: Providers & Models → Providers**. Select a profile or choose **New provider**.
2. Enter the base URL (including any gateway path and `/v1`). For bearer authentication, paste just the token into **API key**. DataPug sends `authorization: Bearer <token>`. Leave **Request headers** blank unless your provider needs additional headers, one `Name: value` per line. If you supply `Authorization` yourself, leave **API key** blank. Enter the model ID or choose **Populate models** to send a single `GET /models` request with no SQL or redirects.
3. Choose **Remember API key and headers in system keyring**, then **Save & use**. Leave **Remember** off for a session-only secret.

Provider secrets stay inside DataPug's OS keyring / process memory and never enter `omp` process environments, `models.yml`, child shells, or logs. Interactive agent turns talk to your configured provider through DataPug's per-session loopback forwarder (`127.0.0.1`), which enforces `follow_redirects=False` and rejects echoed credentials (`CredentialEcho`).

## Chat workflow, slash commands & `@` mentions

1. Open any SQL query, dbt model, or local function and press **Ctrl+J** (or click **Ask AI**).
2. Check the live context strip above the transcript: in a dbt project it displays the active resource's upstream/downstream counts, failed tests or diagnostics, join fanout warnings, and approval/edit mode (`Auto` / `Ask` · `Auto-apply` / `Review`).
3. Click **⤢** in the header or press **Alt+Z** (or type `/expand [wide|full|dock]`) to cycle AI width through **Docked → Wide (~58%) → Fullscreen (100%) → Docked** for reading SQL diffs, lineage tables, and plans cleanly.
4. Type **`/`** at the start of the composer to open the live-filtered **Slash Command Menu** (use **↑/↓** to navigate, **Tab** to complete, **Enter** to run, **Esc** to dismiss), or click one of the dbt quick-action chips (**Fix**, **Test**, **Impact**, **Review**, **Health**, **Compile**) above the composer:

| Slash command | What it does |
| --- | --- |
| `/fix [focus]` | Investigates recent dbt failures (`dbt_investigate_failure`) or model diagnostics, applies minimal root-cause edits, and verifies with `dbt_run_command`. |
| `/test [focus]` | Inspects the model and authors high-signal `unique`, `not_null`, and `relationships` tests (especially around join fanout risks), then runs `dbt test`. |
| `/impact [model]` / `/lineage [model]` | Traces upstream/downstream DAG dependencies, column lineage, breaking diffs, and optimal `dbt build --select` selector. |
| `/review [focus]` | Audits the active model for SQL/Jinja errors, join fanout risks, missing sources, missing key tests, and downstream breaking impacts. |
| `/health [focus]` | Runs a 1-call offline health audit across the entire dbt project. |
| `/doc [focus]` | Writes accurate model and column descriptions in properties YAML without inventing business semantics. |
| `/compile [model]` | Compiles dbt Jinja SQL offline (falling back to `dbt_run_command(command='compile')` when dynamic macros require it). |
| `/rename <request>` | Previews a graph- and AST-verified model or column rename plan via `dbt_plan_rename` before editing files. |
| `/compact [instructions]` | Triggers OMP's native RPC context compaction for long conversations without losing your session. |
| `/expand [wide\|full\|dock]` | Cycles AI focus width: **Docked → Wide (~58%) → Fullscreen (100%) → Docked** (**Alt+Z**). |
| `/copy` | Copies the last assistant reply to the clipboard. |
| `/mode [auto\|ask\|apply\|review]` | Quickly toggles tool approvals (`auto` / `ask`) or edit handling (`apply` / `review`) without opening Settings. |
| `/model` / `/effort` / `/new` / `/help` | Switch per-chat model/provider, change reasoning effort, start a new conversation (**Ctrl+N**), or display command help. |

5. Type **`@`** anywhere in a dbt prompt to open the live **dbt Resource Mention Menu** (`@fct_orders`, `@raw.orders`, `@cents_to_dollars`, etc.). Mentioned resources are resolved from `DbtIndex` and attached with their columns, neighbors, tests, and SQL context on Turn 1.
6. Press **↑/↓** in a single-line composer to step through prompt history for the current chat. Press **Enter** to send, **Shift+Enter** for a newline, **Steer** to interrupt a running turn with a follow-up, **Cancel** to stop, or **Alt+I** to hide/show the live tool stream.

### Review, keep, revert, or build AI edits

In a dbt workspace, OMP edits project files directly while DataPug captures a pre-turn ShadowGit snapshot:

- Changed files appear under **Last turn** with `+N -M` line stats, alongside a compact persisted **tool summary strip** (e.g. `✓ dbt analyze (fct_orders.sql) · ✓ File edit ×2 · ✓ dbt run (build) · 3.1s`). Select any changed file to open its inline diff in the editor.
- Choose **Keep all** to accept pending edits (keeping does not stage files in Git), **Revert turn** to restore every file touched in that turn to its pre-turn ShadowGit baseline, or **Build affected** to dispatch `dbt build --select <changed>+` directly into DataPug's **Runs** panel.
- Open the **AI Edits** sidebar tab at any time to review pending hunks across turns or **Git** to stage and commit when ready.

In non-dbt SQL workspaces, OMP runs with no host shell and uses DataPug's SQL/DB host tools (`read_current_sql`, `edit_current_sql`, `create_sql_page`, `list_local_functions`, `edit_function_draft`, `save_local_function`, `inspect_schema`, `refresh_schema`, `validate_sql`, `explain_query`, `test_query`, `sample_table`, `profile_table`, `read_query_history`) to edit scratch SQL tabs and local `@param` functions safely with single-step undo.

### Structured questions and approvals

When the assistant needs clarification or permission (for example, saving a local function or approving a write when **Ask before writes** is active), DataPug renders OMP's RPC `select`, `input`, `confirm`, or multi-field `form` prompts natively:

- Choose an option with the arrows and **Enter**, or choose **Other** to type a custom answer. Approvals require selecting a listed option explicitly (never free-text).
- `secret:true` inputs mask typed characters and are excluded from chat transcripts.
- Unsupported UI requests auto-cancel cleanly so a turn never hangs.

## Choose what chat may share and check

| Permission (**Settings → AI: Data & Execution Permissions**) | Scope and boundary |
| --- | --- |
| **Share schema metadata** | Exposes cached/refreshed table names, columns, types, FKs, and indexes (no row values). Disabling omits schema from chat, inline completion, and Document Project. |
| **Allow Query History in Chat** | Per-workspace opt-in (off by default). Chat can read or search only the 10 newest SQL entries in this workspace. History is never sent to inline completion. |
| **Allow Sample Data** | Opt-in (off by default); controls bounded unordered table samples/profiles and row output in read-only SQL/dbt checks. |
| **Validate proposed SQL** | Enables offline lexical/Jinja checks plus PostgreSQL `EXPLAIN (FORMAT JSON, ANALYZE FALSE)` and plan-only server preparation. |
| **Allow read-only SQL execution** | Enables bounded read-only `test_query` execution (PostgreSQL/DuckDB read-only transaction; Cloudflare D1 `EXPLAIN` write-guard + bounded `SELECT`). Refused inside open user transactions. |

Protected dbt targets remain blocked for write commands (`run`, `build`, `seed`, `snapshot`, `debug`) in `dbt_run_command` and in **Build affected**.

## Bundled assistant skills

DataPug bundles three core SQL skills and `datapug-dbt` contributes six dbt skills (previewable under **Settings → AI: Assistance & Skills**):

- [sql-authoring](../datapug/ai/skills/sql-authoring/SKILL.md) — native PostgreSQL 18.7, DuckDB Parquet, and Cloudflare D1 SQLite query drafting and repair.
- [local-function-authoring](../datapug/ai/skills/local-function-authoring/SKILL.md) — source-scoped `@param` local function templates and explicit save approval.
- [diagnostic-repair](../datapug/ai/skills/diagnostic-repair/SKILL.md) — repairing Problems diagnostics on the active draft or reporting concrete blockers.
- [dbt-model-authoring](../packages/datapug-dbt/datapug_dbt/ai/skills/dbt-model-authoring/SKILL.md) — creating, editing, and auditing dbt models using `dbt_project_graph`, `dbt_analyze_model`, `dbt_project_health`, and `dbt_impact`.
- [dbt-test-authoring](../packages/datapug-dbt/datapug_dbt/ai/skills/dbt-test-authoring/SKILL.md) — authoring high-signal schema and singular dbt data tests targeting key integrity and join fanout risks.
- [dbt-macro-authoring](../packages/datapug-dbt/datapug_dbt/ai/skills/dbt-macro-authoring/SKILL.md) — Jinja macro authoring and graph-verified call-site updates.
- [dbt-repair](../packages/datapug-dbt/datapug_dbt/ai/skills/dbt-repair/SKILL.md) — root-cause failure diagnosis with `dbt_investigate_failure`, preserving legitimate data-quality tests, and verifying fixes via `dbt_run_command`.
- [dbt-refactor](../packages/datapug-dbt/datapug_dbt/ai/skills/dbt-refactor/SKILL.md) — AST-verified model/column renames (`dbt_plan_rename`) and downstream impact verification.
- [dbt-documentation](../packages/datapug-dbt/datapug_dbt/ai/skills/dbt-documentation/SKILL.md) — bounded prose descriptions preserving authored YAML structure.

## Bounded stateless utilities

Small single-shot utilities bypass OMP and use DataPug's minimal stateless HTTP transport (one attempt, no tools, bounded timeout/bytes, `CredentialEcho`-screened):

- **Page details** — manual or background title/description generation with a visible **Cancel** button; never edits or executes SQL.
- **Document Project** — starts with a deterministic offline metadata scan; click **Write missing descriptions** explicitly to draft batched AI descriptions.
- **Attach object / Plan node / Regression / Dreams** — sends only the exact reviewed attachment and current question, with no chat history or tools; usage is recorded under workspace **Utilities**.

## Manage conversations

Select the model in the header or choose **More → Effort** to override the provider/model or reasoning effort (`off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, `auto`) for subsequent turns in one conversation.

Use **+** or **Ctrl+N** in chat to start another conversation. Tabs appear when another conversation exists. **More** gives quick access to **Settings**, **Effort**, **Expand / Dock AI pane (`Alt+Z`)**, **Approvals** and **Edits** mode toggles, **Copy last reply**, **Usage**, **Logs**, **History**, **Close chat**, and **Open dbt model as context**.

Closing a tab keeps its draft and transcript and pools its settled OMP worker for fast reuse; permanently deleting a chat removes its persisted transcript and OMP session file. Startup restores interrupted turns as interrupted and never auto-resumes provider or SQL requests.
