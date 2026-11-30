"""Dagster によるオーケストレーション。

パイプライン: 取り込み（Python） → dbt build（run + test を一括実行）

設計メモ:
- dagster-dbt 連携ライブラリは使わず、dbt は CLI を subprocess で呼ぶ。
  理由: 依存を減らし、「何が・どの順で実行されるか」をコードで追えるようにするため。
  実務で dbt のアセット連携（lineage を Dagster 側にも出す）が要るなら
  dagster-dbt への移行が次のステップになる。
- 失敗時は Dagster の RetryPolicy で最大2回まで自動リトライする。
  取り込みスクリプトは冪等（同じ期間なら同じ結果で上書き）なので再実行が安全。
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from dagster import (
    Definitions,
    DailyPartitionsDefinition,
    RetryPolicy,
    job,
    op,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_project"
VENV_BIN = PROJECT_ROOT / ".venv" / "bin"

# 日次パーティション（実行日ごとに1回、という粒度を明示する）
daily_partitions = DailyPartitionsDefinition(start_date="2025-01-01")


def _run(cmd: list[str], context, cwd: Path = PROJECT_ROOT) -> None:
    context.log.info(f"run: {' '.join(cmd)} (cwd={cwd})")
    proc = subprocess.run(
        cmd,
        cwd=cwd,
        capture_output=True,
        text=True,
    )
    if proc.stdout:
        context.log.info(proc.stdout)
    if proc.returncode != 0:
        if proc.stderr:
            context.log.error(proc.stderr)
        raise RuntimeError(f"command failed ({proc.returncode}): {' '.join(cmd)}")


@op(retry_policy=RetryPolicy(max_retries=2, delay=30))
def ingest_weather(context) -> str:
    """公開APIから気象データを取得し raw 層（Parquet）を更新する。

    戻り値として raw ファイルのパスを返し、後段の dbt_build への
    依存関係（実行順序）を Dagster 上で明示する。
    """
    python = str(VENV_BIN / "python") if (VENV_BIN / "python").exists() else sys.executable
    _run([python, str(PROJECT_ROOT / "ingest" / "fetch_weather.py")], context)
    return str(PROJECT_ROOT / "data" / "raw" / "weather_daily.parquet")


@op(retry_policy=RetryPolicy(max_retries=1, delay=10))
def dbt_build(context, raw_path: str) -> None:
    """dbt build: モデル実行（run）とテスト（test）を依存順に一括実行する。

    テストが1件でも落ちればこの op は失敗し、ジョブ全体が失敗として記録される。
    つまり「品質テストに落ちたデータは下流に流れたことにしない」運用になる。
    raw_path は中身ではなく「取り込みが終わってから実行する」という
    依存関係を表現するために受け取る。
    """
    context.log.info(f"input raw file: {raw_path}")
    dbt = str(VENV_BIN / "dbt") if (VENV_BIN / "dbt").exists() else "dbt"
    # profiles.yml 内の相対パス（DuckDBファイル、raw Parquet）は
    # dbt_project/ 起点で書かれているため、cwd を dbt_project/ に合わせる。
    _run(
        [
            dbt,
            "build",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROJECT_DIR),
        ],
        context,
        cwd=DBT_PROJECT_DIR,
    )


@job(partitions_def=daily_partitions)
def weather_pipeline_job() -> None:
    dbt_build(ingest_weather())


defs = Definitions(jobs=[weather_pipeline_job])
