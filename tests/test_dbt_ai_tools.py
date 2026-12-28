"""Tests for DataPug's dbt superpower AI tools, Turn-1 dbt context, bash env, and chat UX."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from datapug.ai.host_tools import HostToolBroker
from datapug.ai.omp_rpc import build_omp_env
from datapug.ai.tasks import TaskEnvelope, build_append_system_prompt, build_turn_context
from datapug.fs import ProjectError
from datapug.tui.ai import AITarget, _render_transcript, _select_dbt_skill
from datapug.tui.session import Session

from datapug_dbt.ai.dbt_tools import (
    DbtToolContext,
    build_dbt_omp_env,
    build_dbt_turn_context,
    dbt_host_tool_specs,
    execute_dbt_host_tool,
    format_dbt_cli_hint,
)
from datapug_dbt.dbt_profiles import DbtTarget, DbtTargetSettings
from datapug_dbt.dbt_run import DbtNodeResult, DbtRunResult
from datapug_dbt.run_history import RunNode, RunRecord


def _build_shop_project(root: Path) -> Path:
    (root / "models" / "staging").mkdir(parents=True)
    (root / "models" / "marts").mkdir(parents=True)
    (root / "macros").mkdir(parents=True)
    (root / "tests").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        "name: shop\nversion: '1.0'\nconfig-version: 2\nprofile: shop\n"
        "model-paths: ['models']\nmacro-paths: ['macros']\ntest-paths: ['tests']\n"
        "vars:\n  currency: USD\n",
        encoding="utf-8",
    )
    (root / "models" / "staging" / "schema.yml").write_text(
        "version: 2\n"
        "sources:\n"
        "  - name: raw\n"
        "    schema: raw\n"
        "    tables:\n"
        "      - name: orders\n"
        "      - name: customers\n"
        "models:\n"
        "  - name: stg_orders\n"
        "    columns:\n"
        "      - name: order_id\n"
        "        data_tests: [unique, not_null]\n"
        "      - name: customer_id\n"
        "      - name: amount\n",
        encoding="utf-8",
    )
    (root / "models" / "staging" / "stg_orders.sql").write_text(
        "SELECT id AS order_id, customer_id, amount FROM {{ source('raw', 'orders') }}\n",
        encoding="utf-8",
    )
    (root / "models" / "staging" / "stg_customers.sql").write_text(
        "SELECT id AS customer_id, name AS customer_name FROM {{ source('raw', 'customers') }}\n",
        encoding="utf-8",
    )
    (root / "models" / "marts" / "fct_orders.sql").write_text(
        "SELECT o.order_id, o.customer_id, c.customer_name, o.amount\n"
        "FROM {{ ref('stg_orders') }} o\n"
        "LEFT JOIN {{ ref('stg_customers') }} c ON o.customer_id = c.customer_id\n",
        encoding="utf-8",
    )
    (root / "macros" / "cents_to_dollars.sql").write_text(
        "{% macro cents_to_dollars(col) %}({{ col }} / 100.0){% endmacro %}\n",
        encoding="utf-8",
    )
    return root


def _make_ctx(tmp_path: Path, project: Path, *, allow_dbt_exec: bool = True, runs: Any = None) -> tuple[Session, DbtToolContext]:
    session = Session(data_dir=tmp_path / "state", dbt_root=project)
    ctx = DbtToolContext(
        home=str(project),
        dialect="postgres",
        session=session,
        source=session.source,
        target_settings=DbtTargetSettings("", ""),
        active_file="models/marts/fct_orders.sql",
        allow_dbt_exec=allow_dbt_exec,
        runs_getter=(lambda: runs) if runs is not None else None,
    )
    return session, ctx


def test_dbt_graph_analyze_impact_compile_and_references_tools(tmp_path):
    project = _build_shop_project(tmp_path / "shop")
    _, ctx = _make_ctx(tmp_path, project)

    # 1) dbt_project_graph overview + resource inspection + macro/var search
    overview = asyncio.run(execute_dbt_host_tool(ctx, "dbt_project_graph", {}))
    assert overview["project"] == "shop"
    assert overview["counts"]["model"] == 3
    assert overview["counts"]["macro"] == 1
    assert overview["counts"]["var"] == 1

    fct = asyncio.run(execute_dbt_host_tool(ctx, "dbt_project_graph", {"resource": "fct_orders"}))
    up_names = {n["name"] for n in fct["upstream"]}
    assert {"stg_orders", "stg_customers"}.issubset(up_names)
    assert any(n["path"] == "models/staging/stg_orders.sql" for n in fct["upstream"])

    macros = asyncio.run(execute_dbt_host_tool(ctx, "dbt_project_graph", {"kind": "macro"}))
    assert [m["name"] for m in macros["macros"]] == ["cents_to_dollars"]

    # 2) dbt_analyze_model catches join fanout risk (stg_customers has no unique test) & column lineage
    analysis = asyncio.run(execute_dbt_host_tool(ctx, "dbt_analyze_model", {"path": "models/marts/fct_orders.sql"}))
    assert not analysis["diagnostics"]
    col_names = [c["name"] for c in analysis["output_columns"]]
    assert col_names == ["order_id", "customer_id", "customer_name", "amount"]
    assert any(inf["kind"] == "join" and inf["fanout_risk"] for inf in analysis["row_influences"])

    # Draft SQL with broken ref reports diagnostic offline
    broken = asyncio.run(
        execute_dbt_host_tool(ctx, "dbt_analyze_model", {"sql": "SELECT * FROM {{ ref('does_not_exist') }}"})
    )
    assert any("does_not_exist" in d["message"] or "resolve" in d["message"].lower() for d in broken["diagnostics"])

    # 3) dbt_impact traces downstream affected models and recommends selector
    impact = asyncio.run(execute_dbt_host_tool(ctx, "dbt_impact", {"model": "stg_orders"}))
    assert any(n["name"] == "fct_orders" for n in impact["downstream_affected"])
    assert impact["recommended_select"] == "stg_orders+"

    # 4) dbt_compile_sql renders Jinja offline cleanly (and still rejects missing refs)
    compiled = asyncio.run(execute_dbt_host_tool(ctx, "dbt_compile_sql", {"path": "models/marts/fct_orders.sql"}))
    assert compiled["compiled"] is True
    assert compiled["mode"] == "offline_preview"
    assert "stg_orders" in compiled["compiled_sql"]
    assert "{{" not in compiled["compiled_sql"]

    bad_compile = asyncio.run(
        execute_dbt_host_tool(ctx, "dbt_compile_sql", {"sql": "SELECT * FROM {{ ref('no_such_model') }}"})
    )
    assert bad_compile["compiled"] is False
    assert "no_such_model" in bad_compile["error"]

    # 5) dbt_find_references finds downstream callers and tests
    refs = asyncio.run(execute_dbt_host_tool(ctx, "dbt_find_references", {"resource": "stg_orders"}))
    assert any(r["name"] == "fct_orders" for r in refs["referenced_by"])
    assert len(refs["tests"]) >= 2


def test_dbt_recent_runs_and_turn_context_and_host_broker_wiring(tmp_path):
    project = _build_shop_project(tmp_path / "shop")
    failed_node = RunNode(
        unique_id="test.shop.unique_stg_orders_order_id",
        status="fail",
        reason="Got 3 results, configured to fail if != 0",
        path="models/staging/schema.yml",
        row=10,
    )
    rec = RunRecord(
        id="run-1",
        workspace="dbt:shop",
        project=str(project),
        label="Build",
        target="shop / dev",
        started=1000.0,
        status="failed",
        exit_code=1,
        nodes={failed_node.unique_id: failed_node},
    )
    fake_runs = SimpleNamespace(records=[rec])
    session, ctx = _make_ctx(tmp_path, project, runs=fake_runs)

    # dbt_recent_runs returns failed test details
    recent = asyncio.run(execute_dbt_host_tool(ctx, "dbt_recent_runs", {"only_failures": True}))
    assert len(recent["runs"]) == 1
    assert recent["runs"][0]["failed_nodes"][0]["unique_id"] == "test.shop.unique_stg_orders_order_id"

    # Turn-1 dbt context packs project counts, active resource neighbors, and latest failure
    dbt_turn = build_dbt_turn_context(ctx)
    assert dbt_turn["project"]["name"] == "shop"
    assert dbt_turn["active_resource"]["name"] == "fct_orders"
    assert {n["name"] for n in dbt_turn["active_resource"]["upstream"]} == {"stg_orders", "stg_customers"}
    assert dbt_turn["latest_run"]["failed_nodes"][0]["unique_id"] == "test.shop.unique_stg_orders_order_id"
    assert "fct_orders" in dbt_turn["models"]

    env = TaskEnvelope(action_id="dbt-chat", skill="dbt-model-authoring", dialect="postgres", dbt_enabled=True, project_root=str(project))
    sys_prompt = build_append_system_prompt(env)
    assert "dbt_project_graph" in sys_prompt and "dbt_run_command" in sys_prompt
    block = build_turn_context(env, dbt_context=dbt_turn)
    assert '"fct_orders"' in block and '"latest_run"' in block

    # HostToolBroker exposes and executes extension-contributed dbt tools
    broker = HostToolBroker(
        session=session,
        source=session.source,
        source_key=session.source_key(),
        generation_check=lambda: True,
        extra_tool_specs=dbt_host_tool_specs(allow_dbt_exec=True),
        extra_tool_executor=lambda name, args: execute_dbt_host_tool(ctx, name, args),
    )
    names = {s.name for s in broker.tool_specs()}
    assert {"dbt_project_graph", "dbt_analyze_model", "dbt_impact", "dbt_compile_sql", "dbt_find_references", "dbt_recent_runs", "dbt_run_command"}.issubset(names)
    res = asyncio.run(broker.execute("req-1", "dbt_project_graph", {"resource": "stg_orders"}))
    assert not res.is_error
    parsed = json.loads(res.text)
    assert parsed["resource"]["name"] == "stg_orders"


def test_dbt_run_command_respects_protection_and_returns_structured_results(tmp_path, monkeypatch):
    project = _build_shop_project(tmp_path / "shop")
    session, ctx = _make_ctx(tmp_path, project)

    # Blocked when allow_dbt_exec=False
    _, ro_ctx = _make_ctx(tmp_path, project, allow_dbt_exec=False)
    blocked = asyncio.run(execute_dbt_host_tool(ro_ctx, "dbt_run_command", {"command": "build"}))
    assert blocked["ok"] is False and "disabled" in blocked["error"].lower()

    # Protected target blocks write commands
    protected_target = DbtTarget(
        profile="shop",
        profiles_dir=project,
        name="prod",
        adapter="postgres",
        database="prod_db",
        profile_revision=b"rev1",
        schema="analytics",
    )

    class _FakeRun:
        def __init__(self, target):
            self.target = target

        def execute(self, progress=None):
            if progress:
                progress("Completed 1 pass, 1 fail")
            return DbtRunResult(
                exit_code=1,
                nodes=(
                    DbtNodeResult("model.shop.stg_orders", "success", "", path="models/staging/stg_orders.sql", rows_affected=10, execution_time=0.42),
                    DbtNodeResult(
                        "test.shop.not_null_stg_orders_order_id",
                        "fail",
                        "Got 2 results",
                        path="models/staging/schema.yml",
                        compiled_sql="SELECT * FROM stg_orders WHERE order_id IS NULL",
                    ),
                ),
            )

    import datapug_dbt.ai.dbt_tools as dbt_tools_mod

    monkeypatch.setattr(dbt_tools_mod, "prepare_dbt_run", lambda *a, **kw: _FakeRun(protected_target))
    monkeypatch.setattr(session, "with_dbt_password", lambda run: run)

    def _reject_protected(target):
        if target and target.name == "prod":
            raise ProjectError("PROTECTED dbt target 'prod': command blocked.")

    monkeypatch.setattr(session, "check_dbt_dispatch", _reject_protected)
    denied = asyncio.run(execute_dbt_host_tool(ctx, "dbt_run_command", {"command": "build", "select": "stg_orders"}))
    assert denied["ok"] is False and "PROTECTED" in denied["error"]

    # Unprotected target executes cleanly and returns structured nodes + compiled failed test SQL
    dev_target = DbtTarget(
        profile="shop",
        profiles_dir=project,
        name="dev",
        adapter="postgres",
        database="dev_db",
        profile_revision=b"rev1",
        schema="dev",
    )
    monkeypatch.setattr(dbt_tools_mod, "prepare_dbt_run", lambda *a, **kw: _FakeRun(dev_target))
    ran = asyncio.run(execute_dbt_host_tool(ctx, "dbt_run_command", {"command": "build", "select": "stg_orders"}))
    assert ran["ok"] is False and ran["exit_code"] == 1
    assert ran["summary"]["total"] == 2
    assert ran["summary"]["success"] == 1 and ran["summary"]["fail"] == 1
    assert ran["failed_nodes"][0]["compiled_sql"] == "SELECT * FROM stg_orders WHERE order_id IS NULL"


def test_dbt_omp_env_cli_hint_skill_routing_and_transcript_rendering(tmp_path):
    project = _build_shop_project(tmp_path / "shop")
    profiles_dir = tmp_path / "my profiles"
    profiles_dir.mkdir()
    settings = DbtTargetSettings(str(profiles_dir), "dev")

    extra = build_dbt_omp_env(str(project), target_settings=settings)
    assert extra["DBT_PROFILES_DIR"] == str(profiles_dir)
    assert extra["DBT_TARGET"] == "dev"

    merged = build_omp_env(tmp_path / "agent", extra_env=tuple(extra.items()))
    assert merged["DBT_PROFILES_DIR"] == str(profiles_dir)
    assert merged["DBT_TARGET"] == "dev"

    hint = format_dbt_cli_hint(str(project), target_settings=settings)
    assert "--profiles-dir" in hint and "--target" in hint and "dev" in hint

    # Automatic dbt skill routing
    assert _select_dbt_skill("fix the failing order_id test") == "dbt-repair"
    assert _select_dbt_skill("add unique and not_null tests to fct_orders") == "dbt-test-authoring"
    assert _select_dbt_skill("rename customer_id across downstream models") == "dbt-refactor"
    assert _select_dbt_skill("write a jinja macro to normalize currency") == "dbt-macro-authoring"
    assert _select_dbt_skill("document the columns in fct_orders") == "dbt-documentation"
    assert _select_dbt_skill("build a new mart model for revenue") == "dbt-model-authoring"

    # Rich transcript renderer preserves exact text while adding styling spans
    raw = "You: /review\n\nAssistant: ## Findings\n- **Join fanout** on `stg_customers`\n```sql\nSELECT 1\n```\n"
    rendered = _render_transcript(raw)
    assert str(rendered) == raw
    assert len(rendered.spans) >= 5


def test_ai_panel_slash_commands_in_tui(tmp_path):
    from textual.widgets import Static

    from datapug.tui.ai import AIPanel
    from datapug.tui.app import DataPugApp

    project = _build_shop_project(tmp_path / "shop")
    app = DataPugApp(session=Session(data_dir=tmp_path / "state", dbt_root=project))

    async def _run():
        async with app.run_test(size=(140, 44)) as pilot:
            await pilot.pause()
            panel = app.query_one(AIPanel)
            target = panel.snapshot()
            # /help handled locally without starting a turn
            handled, prompt, skill = panel._expand_slash_command("/help", target)
            assert handled is True and prompt == "" and skill == ""
            assert "/fix" in str(panel.query_one("#ai-status", Static).content)
            # /fix, /impact, /review expand into focused dbt prompts with skill routing
            handled, fix_prompt, fix_skill = panel._expand_slash_command("/fix order_id", target)
            assert handled is False and fix_skill == "dbt-repair"
            assert "dbt_recent_runs" in fix_prompt and "order_id" in fix_prompt
            handled, impact_prompt, impact_skill = panel._expand_slash_command("/impact stg_orders", target)
            assert handled is False and impact_skill == "dbt-refactor"
            assert "dbt_impact" in impact_prompt and "stg_orders" in impact_prompt
            handled, review_prompt, review_skill = panel._expand_slash_command("/review", target)
            assert handled is False and review_skill == "dbt-model-authoring"
            assert "dbt_analyze_model" in review_prompt
            # Non-slash text passes through untouched
            assert panel._expand_slash_command("explain fct_orders", target) == (False, "explain fct_orders", "")

    asyncio.run(_run())
