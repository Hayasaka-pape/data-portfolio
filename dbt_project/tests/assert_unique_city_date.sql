-- singular test: (都市, 日付) の複合キーが一意であることを確認する。
-- dbt_utils の unique_combination_of_columns でも書けるが、
-- 依存パッケージを増やさず標準機能だけで表現できるため singular test を選んだ。
select
    city_code,
    observed_date,
    count(*) as record_count
from {{ ref('stg_weather_daily') }}
group by city_code, observed_date
having count(*) > 1
