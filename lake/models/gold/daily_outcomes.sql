-- What became of the payments created on each day: approval and fraud rate.
--
-- materialized: table
--
-- unique: day, method
-- not_null: day, method, created, settled, declined, failed, pending
-- test every_payment_counts_once: select * from gold.daily_outcomes where created <> settled + declined + failed + pending
-- test rates_are_shares: select * from gold.daily_outcomes where approval_rate not between 0 and 1 or fraud_rate not between 0 and 1
--
-- column day: Day on which the payments were created, in UTC.
-- column declined: Stopped by the antifraud model.
-- column failed: Rejected by the ledger, for example without funds.
-- column pending: Not finished yet.
-- column approval_rate: Settled, as a share of the finished ones. Null while none is.
-- column fraud_rate: Declined by the antifraud model, as a share of the finished ones.
with counted as (
  select
    created_on as day,
    method,
    count(*) as created,
    count(*) filter (where status = 'settled') as settled,
    count(*) filter (where status = 'declined') as declined,
    count(*) filter (where status = 'failed') as failed
  from silver.payments
  where not _deleted
  group by all
)
select
  *,
  created - settled - declined - failed as pending,
  settled / nullif(settled + declined + failed, 0) as approval_rate,
  declined / nullif(settled + declined + failed, 0) as fraud_rate
from counted
order by day, method
