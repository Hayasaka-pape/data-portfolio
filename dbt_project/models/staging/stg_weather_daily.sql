-- staging: raw の型と命名を整えるだけの層。ビジネスロジックは入れない。
--
-- raw（Parquet）の読み込みはこのファイルだけが担う。
-- DuckDB では read_parquet() で直接読む。BigQuery へ移す場合は、
-- この CTE を「外部テーブル weather_daily への参照」に差し替えるだけで済み、
-- 下流（intermediate / marts）は無変更で動く設計にしている。
-- パスは dbt 実行時のカレントディレクトリ（= dbt_project/）起点。
with source as (
select * from read_parquet('../data/raw/weather_daily.parquet')
),

renamed as (
select
cast(city_code as varchar) as city_code,
cast(city_name as varchar) as city_name,
cast(date as date) as observed_date,
cast(temperature_max_c as double) as temperature_max_c,
cast(temperature_min_c as double) as temperature_min_c,
cast(temperature_mean_c as double) as temperature_mean_c,
cast(precipitation_mm as double) as precipitation_mm,
cast(wind_speed_max_kmh as double) as wind_speed_max_kmh
from source
)

select * from renamed
