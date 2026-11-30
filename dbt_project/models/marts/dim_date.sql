-- One row per calendar day. Runs to one year after today so new "live" orders always find their date.
with days as (
    select cast(range as date) as date_day
    from range(date '2016-01-01', current_date + interval 366 day, interval 1 day)
)
select
    cast(strftime(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    year(date_day)                 as year,
    quarter(date_day)              as quarter,
    month(date_day)                as month,
    monthname(date_day)            as month_name,
    strftime(date_day, '%Y-%m')    as year_month,
    day(date_day)                  as day_of_month,
    isodow(date_day)               as day_of_week,
    dayname(date_day)              as day_name,
    isodow(date_day) in (6, 7)     as is_weekend
from days
