-- One row per transfer of the ledger. A payment settles with a posted transfer.
--
-- materialized: merge
-- key: id
-- version: _lsn
-- partition: day(created_at)
-- source bronze.ledger_transfers: id VARCHAR, payment_id VARCHAR, kind VARCHAR, status VARCHAR, reason VARCHAR,
--    currency VARCHAR, created_at VARCHAR, _op VARCHAR, _lsn BIGINT
--
-- not_null: kind, status, currency, created_at
-- accepted_values kind: opening, payment
-- accepted_values status: posted, rejected
-- relationships payment_id: silver.payments.id
-- test payment_has_an_id: select * from silver.transfers where kind = 'payment' and payment_id is null
--
-- column payment_id: Null in the transfer that opens an account.
-- column reason: Why it was rejected.
-- column _lsn: Position of the change that made this version. The highest one wins.
-- column _deleted: The row is gone from the database.
select
  id,
  payment_id,
  kind,
  status,
  reason,
  currency,
  created_at::timestamptz as created_at,
  _lsn,
  _op = 'd' as _deleted
from bronze.ledger_transfers
