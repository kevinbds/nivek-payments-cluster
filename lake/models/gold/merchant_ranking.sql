-- Merchants by settled volume, in each currency.
--
-- materialized: table
--
-- unique: currency, merchant_id
-- not_null: currency, merchant_id, position, payments, volume
-- test shares_add_up: select currency from gold.merchant_ranking group by currency having abs(sum(share) - 1) > 1e-6
--
-- column position: 1 for the largest volume. Merchants with the same volume share a position.
-- column volume: Sum of the amounts, in the smallest unit of the currency.
-- column share: Part of the volume of the currency, from 0 to 1.
with volumes as (
  select currency, merchant_id, count(*) as payments, sum(amount)::bigint as volume
  from silver.payments
  where status = 'settled' and not _deleted
  group by all
)
select
  currency,
  rank() over (partition by currency order by volume desc) as position,
  merchant_id,
  payments,
  volume,
  volume / sum(volume) over (partition by currency) as share
from volumes
order by currency, position, merchant_id
