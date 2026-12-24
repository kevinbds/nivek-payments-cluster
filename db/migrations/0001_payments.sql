create schema payments;

create table payments.payments (
  id              uuid primary key,            -- version 7: ordered by creation time, which keyset pagination relies on
  merchant_id     text not null,
  customer_id     text not null,
  amount          bigint not null check (amount > 0),
  currency        text not null check (currency ~ '^[A-Z]{3}$'),
  method          text not null check (method in ('card', 'pix', 'boleto')),
  country         text not null check (country ~ '^[A-Z]{2}$'),
  device_id       text not null,
  status          text not null default 'received'
                  check (status in ('received', 'scored', 'approved', 'declined', 'settled', 'failed')),
  reason          text,
  score           double precision check (score between 0 and 1),
  model           text,
  idempotency_key text not null,               -- not unique on purpose: /v1/invariants counts repeated keys
  created_at      timestamptz not null default now(),
  updated_at      timestamptz not null default now()
);
create index payments_by_status on payments.payments (status, id);
create index payments_by_merchant on payments.payments (merchant_id, id);
create index payments_by_customer on payments.payments (customer_id, id);
create index payments_by_key on payments.payments (idempotency_key);

-- The services check the state machine before writing. This is the second
-- check, for the bug nobody imagined yet.
create function payments.check_status() returns trigger language plpgsql as $$
begin
  if tg_op = 'INSERT' then
    if new.status <> 'received' then
      raise exception 'payment % cannot be born %', new.id, new.status
        using errcode = 'check_violation', constraint = 'payment_status_moves';
    end if;
  elsif (old.status, new.status) not in (
    ('received', 'scored'),
    ('scored', 'approved'), ('scored', 'declined'),
    ('approved', 'settled'), ('approved', 'failed')
  ) then
    raise exception 'payment % cannot go from % to %', old.id, old.status, new.status
      using errcode = 'check_violation', constraint = 'payment_status_moves';
  end if;
  return new;
end $$;

create trigger check_status_on_insert before insert on payments.payments
  for each row execute function payments.check_status();
create trigger check_status_on_update before update of status on payments.payments
  for each row when (old.status is distinct from new.status) execute function payments.check_status();

create table payments.transitions (
  payment_id uuid not null references payments.payments (id),
  id         bigint generated always as identity,
  status     text not null,
  reason     text,
  trace_id   text,                             -- opens the trace that made this change
  at         timestamptz not null default clock_timestamp(),
  primary key (payment_id, id)
);

create table payments.idempotency_keys (
  key          text primary key,
  request_hash bytea not null,
  payment_id   uuid not null,
  created_at   timestamptz not null default now()
);
create index idempotency_keys_by_age on payments.idempotency_keys (created_at);

-- Events wait here until the relay publishes them. internal/outbox explains
-- the lease columns.
create table payments.outbox (
  id           bigint generated always as identity primary key,
  event_id     uuid not null default gen_random_uuid(),   -- becomes Nats-Msg-Id
  aggregate_id text not null,
  subject      text not null,
  payload      json not null,                             -- json, not jsonb: published byte by byte as written
  traceparent  text,
  created_at   timestamptz not null default now(),
  attempts     integer not null default 0,
  locked_by    text,
  locked_until timestamptz,
  published_at timestamptz,
  -- Same meaning as "published_at is null". Without statistics Postgres takes
  -- a null for rare and a boolean for a coin toss, and only the second guess
  -- makes it read a long queue in order instead of sorting all of it.
  waiting      boolean not null generated always as (published_at is null) stored
);
create index outbox_waiting on payments.outbox (id) where waiting;
create index outbox_waiting_by_aggregate on payments.outbox (aggregate_id, id) where waiting;
create index outbox_published on payments.outbox (published_at) where not waiting;
