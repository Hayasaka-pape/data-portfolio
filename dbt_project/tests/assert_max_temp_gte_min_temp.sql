-- singular test: 物理的にあり得ないレコード（最高気温 < 最低気温）を検出する。
-- 失敗する行を返すのが dbt の singular test の規約（0行 = 合格）。
select
    city_code,
    observed_date,
    temperature_max_c,
    temperature_min_c
from {{ ref('stg_weather_daily') }}
where temperature_max_c < temperature_min_c
