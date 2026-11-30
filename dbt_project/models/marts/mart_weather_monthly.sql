-- mart: 都市 × 年月 の集計。ダッシュボードやレポートが直接参照する粒度。
with enriched as (
    select * from {{ ref('int_weather_daily_enriched') }}
),

monthly as (
    select
        city_code,
        city_name,
        observed_year,
        observed_month,
        count(*) as days_in_month,
        round(avg(temperature_mean_c), 2) as avg_temperature_c,
        round(max(temperature_max_c), 1) as max_temperature_c,
        round(min(temperature_min_c), 1) as min_temperature_c,
        round(sum(precipitation_mm), 1) as total_precipitation_mm,
        sum(case when is_extremely_hot_day then 1 else 0 end) as extremely_hot_days,
        sum(case when is_hot_day then 1 else 0 end) as hot_days,
        sum(case when is_tropical_night then 1 else 0 end) as tropical_nights,
        sum(case when is_rainy_day then 1 else 0 end) as rainy_days
    from enriched
    group by city_code, city_name, observed_year, observed_month
)

select * from monthly
