-- Progress of POST /v1/payments:import, written with every batch of rows.
create table payments.imports (
  id           text primary key,               -- the Idempotency-Key of the upload
  format       text not null check (format in ('csv', 'jsonl')),
  status       text not null check (status in ('running', 'done', 'interrupted')),
  bytes        bigint not null default 0,
  rows         bigint not null default 0,
  accepted     bigint not null default 0,
  duplicates   bigint not null default 0,
  rejected     bigint not null default 0,
  detail       text,
  locked_until timestamptz not null,           -- the pod reading the upload renews it
  started_at   timestamptz not null default now(),
  updated_at   timestamptz not null default now()
);

create table payments.import_errors (
  import_id text not null references payments.imports (id) on delete cascade,
  line      bigint not null,
  detail    text not null,
  primary key (import_id, line)
);
