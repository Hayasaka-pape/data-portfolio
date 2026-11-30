-- intermediate: 分析で繰り返し使う派生指標をここで一元定義する。
-- 「猛暑日」「真夏日」等の定義は気象庁の用語に合わせ、ここ以外では再定義しない。
with daily as (
    select * from {{ ref('stg_weather_daily') }}
),

enriched as (
    select
        city_code,
        city_name,
        observed_date,
        extract(year from observed_date) as observed_year,
        extract(month from observed_date) as observed_month,
        temperature_max_c,
        temperature_min_c,
        temperature_mean_c,
        temperature_max_c - temperature_min_c as temperature_range_c,
        precipitation_mm,
        wind_speed_max_kmh,
        -- 気象庁の定義: 最高気温35℃以上=猛暑日、30℃以上=真夏日、最低気温25℃以上=熱帯夜
        temperature_max_c >= 35 as is_extremely_hot_day,
        temperature_max_c >= 30 as is_hot_day,
        temperature_min_c >= 25 as is_tropical_night,
        precipitation_mm >= 1.0 as is_rainy_day
    from daily
)

select * from enriched
