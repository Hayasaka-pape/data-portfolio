# weather-analytics-portfolio

公開気象データを題材にした、end-to-end のデータパイプラインのポートフォリオです。
**取り込み（Python）→ 変換（dbt）→ 品質テスト（dbt）→ オーケストレーション（Dagster）** までを
1つのリポジトリで動く形にしています。

> 位置づけ: データエンジニア転職に向けた学習成果物です。実務のデータ基盤経験ではなく、
> 「設計して・動かして・テストで品質を担保する」一連の流れを自分で構築した記録として
> 面接で説明することを想定しています。

## 何を作ったか

- 題材: Open-Meteo Archive API（APIキー不要の公開API）から取得する、日本5都市
  （札幌・東京・名古屋・大阪・福岡）の日次気象データ（2023–2024年、約3,650行）
- 成果物: 都市×月の集計（猛暑日数・熱帯夜数・降水量など）と都市×年の集計マート
- 派生指標の定義（猛暑日=最高気温35℃以上 等）は気象庁の用語に合わせ、
  intermediate 層で一元管理しています

## アーキテクチャ

```mermaid
flowchart LR
    A[Open-Meteo Archive API<br/>キー不要の公開API] -->|Python / requests| B[raw 層<br/>Parquet ファイル]
    B -->|read_parquet| C[staging<br/>型・命名の正規化]
    C --> D[intermediate<br/>派生指標の一元定義]
    D --> E[marts<br/>都市×月 / 都市×年 集計]
    C -.-> T[dbt tests<br/>schema tests + singular tests]
    D -.-> T
    E -.-> T
    O[Dagster<br/>ingest → dbt build<br/>リトライ付きジョブ] -.-> A
    O -.-> C
```

## ディレクトリ構成

```
data-portfolio/
├── ingest/            # 取り込み（Python）
│   └── fetch_weather.py
├── dbt_project/       # 変換・テスト（dbt）
│   ├── dbt_project.yml
│   ├── profiles.yml   # dev=DuckDB / bigquery の2ターゲット
│   ├── models/
│   │   ├── staging/        stg_weather_daily
│   │   ├── intermediate/   int_weather_daily_enriched
│   │   └── marts/          mart_weather_monthly / mart_weather_yearly
│   └── tests/              singular tests（2本）
├── orchestration/     # オーケストレーション（Dagster）
│   └── definitions.py
├── data/
│   ├── raw/           # 取り込み結果（Parquet + メタ情報JSON）
│   ├── sample/        # オフライン検証用のサンプルCSV
│   └── warehouse.duckdb  # ローカル実行時の生成物（git管理外）
├── logs/              # 実行ログ
├── requirements.txt
└── 面接想定質問メモ.md
```

## 実行手順

前提: Python 3.11+

```bash
cd data-portfolio
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 1) 取り込み（公開APIから取得して raw を作る）
python ingest/fetch_weather.py
#    オフラインで試す場合: python ingest/fetch_weather.py --use-sample

# 2) 変換 + テスト（dbt build = run + test）
cd dbt_project
dbt build --profiles-dir .
cd ..

# 3) オーケストレーション経由で全工程を実行（取り込み→dbt build、リトライ付き）
python -c "from orchestration.definitions import weather_pipeline_job; weather_pipeline_job.execute_in_process(partition_key='2025-01-01')"
#    UIで確認する場合: dagster dev -f orchestration/definitions.py
```

結果の確認（DuckDB）:

```bash
python -c "
import duckdb
con = duckdb.connect('data/warehouse.duckdb', read_only=True)
print(con.execute('select * from mart_weather_yearly order by city_name, observed_year').fetchall())
"
```

## 設計判断とその理由

| 判断 | 理由 |
|---|---|
| ローカル検証は DuckDB、本番想定は BigQuery | GCPアカウントなしでも end-to-end を検証できること。モデルSQLは標準SQL寄りで書き、差異が出る「raw の読み込み」は staging の1ファイルだけに閉じ込めて、アダプタ差し替え可能にした |
| raw は Parquet ファイルで保持 | 列指向で型が保持され、BigQuery の外部テーブル／ロードとも相性が良い。CSVより再現性が高い |
| 3層構成（staging / intermediate / marts） | staging=整形のみ、intermediate=指標定義の一元化、marts=利用粒度、と責務を分けることで「指標の定義が散らばる」事故を防ぐ |
| 猛暑日などの定義を intermediate に集約 | 同じ指標を複数マートで再定義すると数値がずれる。定義は1箇所だけにする |
| テストを dbt build に含める | テストが落ちたらジョブ全体を失敗にする。「壊れたデータを下流に流したことにしない」ため |
| 複合キー一意性を singular test で書いた | dbt_utils の generic test でも書けるが、依存を増やさず標準機能で表現できるため。依存は少ないほど保守が楽 |
| Dagster から dbt を CLI で呼ぶ（dagster-dbt 不使用） | 実行順序と失敗箇所をコードで追えることを優先した。lineage を Dagster 側にも出す要件が出たら dagster-dbt へ移行するのが次のステップ |
| 取り込みを冪等にした | 同じ期間で再実行しても同じ結果になるため、リトライや再実行が安全。オーケストレーションのリトライ前提条件 |
| staging を view でなくテーブルにした | view のままだと Parquet の相対パスが「参照した時点のカレントディレクトリ」に依存して壊れる（実際に踏んだ）。テーブル化すれば読み込みは build 時点で確定し、下流はどこからでも参照できる |

## データ品質テスト

- schema tests: `not_null`（キー列）、`accepted_values`（都市コード・月）など
- singular tests:
  - `assert_max_temp_gte_min_temp`: 最高気温 < 最低気温という物理的にあり得ない行を検出
  - `assert_unique_city_date`: (都市, 日付) の重複を検出
- テストが落ちた場合: `dbt build` が失敗し、Dagster ジョブも失敗として記録されます。
  マートは前回成功時の状態のまま残るため、「壊れた集計が公開される」ことはありません。
  対応手順は (1) raw とソースAPIのデータを確認 (2) staging の変換を確認 (3) 修正後に
  ジョブを再実行、の順で切り分けます。

## BigQuery へ移す場合の手順（未実施・手順のみ）

1. GCP プロジェクトを作成し、BigQuery API を有効化する
2. raw の Parquet を Cloud Storage バケットへ配置する
   （例: `gsutil cp data/raw/weather_daily.parquet gs://<bucket>/raw/`）
3. BigQuery に外部テーブルを作成する
   （データセット `weather_analytics` に、Parquet を指す external table `weather_daily`）
4. `dbt_project/profiles.yml` の `bigquery` ターゲットの `project` を実プロジェクトIDに
   差し替え、認証（`gcloud auth application-default login` 等）を設定する
5. staging の読み込み部分を差し替える: `stg_weather_daily.sql` の source CTE を
   `read_parquet(...)` から外部テーブル `weather_daily` への参照に変更する
   （差し替えが必要なのはこの1ファイルだけで、下流は無変更で動く設計にしてある）
6. `dbt build --target bigquery` を実行する
   - DuckDB と BigQuery の方言差（関数名など）が他に出た場合は staging 層で吸収する

> 注意: 本リポジトリの検証はすべてローカル（DuckDB）で実施しています。
> BigQuery への実接続・実データでの検証は未実施です。

## 面接で語れるポイント

- 「なぜ3層に分けたか」「指標定義をなぜ1箇所に寄せたか」を自分の言葉で説明できる
- テストが落ちたときの運用（下流に流さない、切り分け手順）を語れる
- ローカル（DuckDB）と本番（BigQuery）の差異をどこで吸収する設計にしたか
- 冪等性とリトライの関係（再実行が安全だから自動リトライできる）

詳しくは同梱の `面接想定質問メモ.md` を参照。

## 制約・今後の課題

- BigQuery 実接続は未実施（手順の整備まで）
- スケジュール実行は Dagster の partitions 定義までで、常駐運用はしていない
- データ量は約3,650行と小規模。パーティション／クラスタリングの効果検証は今後の課題
- Looker Studio 等の可視化は未接続（マートを参照先として用意済み）
