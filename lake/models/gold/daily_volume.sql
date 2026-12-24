-- Money settled per day, currency and method.
--
-- materialized: table
--
-- unique: day, currency, method
-- not_null: day, currency, method, payments, volume
-- test nothing_lost: select 1 from (select sum(payments) as n from gold.daily_volume)
--    where n is distinct from (select nullif(count(*), 0) from silver.payments where status = 'settled' and not _deleted)
--
-- column day: Day of the settlement, in UTC.
-- column payments: Payments settled on this day, whenever they were created.
-- column volume: Sum of the amounts, in the smallest unit of the currency.
select
  settled_on as day,
  currency,
  method,
  count(*) as payments,
  sum(amount)::bigint as volume,
  avg(amount) as average
from silver.payments
where status = 'settled' and not _deleted
group by all
order by all
