-- One row per payment, as its latest version left it.
--
-- materialized: merge
-- key: id
-- version: _lsn
-- partition: day(created_at)
-- source bronze.payments_payments: id VARCHAR, merchant_id VARCHAR, customer_id VARCHAR, amount BIGINT, currency VARCHAR,
--    method VARCHAR, country VARCHAR, device_id VARCHAR, status VARCHAR, reason VARCHAR, score DOUBLE, model VARCHAR,
--    created_at VARCHAR, updated_at VARCHAR, _op VARCHAR, _lsn BIGINT
--
-- not_null: merchant_id, customer_id, amount, currency, method, status, created_at, updated_at
-- accepted_values status: received, scored, approved, declined, settled, failed
-- accepted_values method: card, pix, boleto
-- test amount_is_positive: select * from silver.payments where amount <= 0
-- test settled_after_created: select * from silver.payments where epoch_us(settled_at) < epoch_us(created_at)
--
-- column amount: In the smallest unit of the currency, such as cents.
-- column reason: Why it was declined or failed.
-- column score: Probability of fraud, from 0 to 1.
-- column created_on: Day of created_at in UTC.
-- column settled_at: When it got the status settled, which is final.
-- column settled_on: Day of settled_at in UTC.
-- column _lsn: Position of the change that made this version. The highest one wins.
-- column _deleted: The row is gone from the database.
with typed as (
  -- Not ::timestamp, which ignores the offset in the text.
  select *, created_at::timestamptz as created, updated_at::timestamptz as updated
  from bronze.payments_payments
)
select
  id,
  merchant_id,
  customer_id,
  amount,
  currency,
  method,
  country,
  device_id,
  status,
  reason,
  score,
  model,
  created as created_at,
  updated as updated_at,
  make_timestamp(epoch_us(created))::date as created_on,
  case when status = 'settled' then updated end as settled_at,
  case when status = 'settled' then make_timestamp(epoch_us(updated))::date end as settled_on,
  _lsn,
  _op = 'd' as _deleted
from typed
