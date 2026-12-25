-- An idempotency key lives as long as its payment, so nobody looks for the
-- old ones.
drop index if exists payments.idempotency_keys_by_age;
