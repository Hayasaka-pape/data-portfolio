-- mart: 都市 × 年 の集計。年次比較（猛暑日数の推移など）のための粒度。
with enriched as (
    select * from {{ ref('int_weather_daily_enriched') }}
),

yearly as (
    select
        city_code,
        city_name,
        observed_year,
        count(*) as days_in_year,
        round(avg(temperature_mean_c), 2) as avg_temperature_c,
        round(sum(precipitation_mm), 1) as total_precipitation_mm,
        sum(case when is_extremely_hot_day then 1 else 0 end) as extremely_hot_days,
        sum(case when is_hot_day then 1 else 0 end) as hot_days,
        sum(case when is_tropical_night then 1 else 0 end) as tropical_nights,
        round(max(wind_speed_max_kmh), 1) as max_wind_speed_kmh
    from enriched
    group by city_code, city_name, observed_year
)

select * from yearly
