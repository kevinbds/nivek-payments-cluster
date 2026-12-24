create schema ledger;

create table ledger.accounts (
  id         text primary key,                 -- <kind>:<owner>:<currency>
  kind       text not null check (kind in ('customer', 'merchant', 'fees', 'cash')),
  owner      text not null,
  currency   text not null check (currency ~ '^[A-Z]{3}$'),
  balance    bigint not null default 0,
  version    bigint not null default 0,        -- how many entries the balance contains
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  constraint wallet_not_negative check (kind <> 'customer' or balance >= 0)
) with (fillfactor = 50);                      -- room for new versions of hot rows in the same page

create table ledger.transfers (
  id         uuid primary key,
  dedup_key  text not null unique,             -- one transfer per payment, however many times the message arrives
  payment_id uuid,
  kind       text not null check (kind in ('opening', 'payment')),
  status     text not null check (status in ('posted', 'rejected')),
  reason     text,
  currency   text not null,
  created_at timestamptz not null default now()
);
create index transfers_by_payment on ledger.transfers (payment_id) where payment_id is not null;

create table ledger.entries (
  id          bigint generated always as identity primary key,
  transfer_id uuid not null references ledger.transfers (id),
  account_id  text not null references ledger.accounts (id),
  amount      bigint not null check (amount <> 0),   -- negative is a debit
  created_at  timestamptz not null default now()
);
create index entries_by_transfer on ledger.entries (transfer_id);
create index entries_by_account on ledger.entries (account_id) include (amount);

-- Runs at commit, when the whole transfer is visible.
create function ledger.check_transfer() returns trigger language plpgsql as $$
declare
  transfer uuid;
  problem  text;
begin
  if tg_table_name = 'entries' then transfer := new.transfer_id; else transfer := new.id; end if;
  select case
    when t.status = 'rejected' and count(e.id) > 0 then 'is rejected and has entries'
    when t.status = 'posted' and count(e.id) < 2 then 'needs at least two entries'
    when sum(e.amount) <> 0 then 'does not add up to zero: ' || sum(e.amount)
    when bool_or(t.currency <> (select a.currency from ledger.accounts a where a.id = e.account_id)) then 'mixes currencies'
  end into problem
  from ledger.transfers t
  left join ledger.entries e on e.transfer_id = t.id
  where t.id = transfer
  group by t.id;
  if problem is not null then
    raise exception 'transfer % %', transfer, problem using errcode = 'check_violation', constraint = 'transfer_balanced';
  end if;
  return null;
end $$;

create constraint trigger transfer_balanced after insert on ledger.transfers
  deferrable initially deferred for each row execute function ledger.check_transfer();
create constraint trigger transfer_balanced after insert on ledger.entries
  deferrable initially deferred for each row execute function ledger.check_transfer();

-- Mistakes in a ledger are fixed with a new transfer, never by editing.
create function ledger.refuse_change() returns trigger language plpgsql as $$
begin
  raise exception 'ledger.% is append only', tg_table_name using errcode = 'restrict_violation';
end $$;
create trigger append_only before update or delete on ledger.entries
  for each row execute function ledger.refuse_change();
create trigger append_only before update or delete on ledger.transfers
  for each row execute function ledger.refuse_change();

create table ledger.outbox (like payments.outbox including all);
