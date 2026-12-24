create schema cdc;

-- Every change of the captured tables, written by a trigger in the same
-- transaction as the change itself. internal/cdc explains how it is read.
create table cdc.change_log (
  pos         bigint generated always as identity primary key,
  xid         xid8 not null default pg_current_xact_id(),
  schema_name text not null,
  table_name  text not null,
  op          text not null check (op in ('c', 'u', 'd', 'r')),
  before      jsonb,
  after       jsonb,
  traceparent text,
  at          timestamptz not null default clock_timestamp()
);

-- Positions start at the current time in microseconds. A database created
-- again from zero then continues above everything the queue and the lake
-- already saw, so "the highest position is the latest state" stays true.
select setval(pg_get_serial_sequence('cdc.change_log', 'pos'), (extract(epoch from clock_timestamp()) * 1000000)::bigint);

-- Progress of each reader and the lease that allows only one at a time.
create table cdc.offsets (
  name         text primary key,
  pos          bigint not null default 0,      -- everything up to here is in the queue
  holder       text,
  epoch        bigint not null default 0,      -- grows with every new holder
  leased_until timestamptz not null default '-infinity'
);

create table cdc.tables (
  schema_name   text not null,
  table_name    text not null,
  snapshot_key  jsonb,                         -- primary key of the last row copied
  snapshot_done boolean not null default false,
  attached_at   timestamptz not null default now(),
  primary key (schema_name, table_name)
);

create function cdc.capture() returns trigger language plpgsql security definer set search_path = pg_catalog as $$
begin
  insert into cdc.change_log (schema_name, table_name, op, before, after, traceparent)
  values (tg_table_schema, tg_table_name,
          case tg_op when 'INSERT' then 'c' when 'UPDATE' then 'u' else 'd' end,
          case when tg_op <> 'INSERT' then to_jsonb(old) end,
          case when tg_op <> 'DELETE' then to_jsonb(new) end,
          -- A service may leave its trace here with set_config(..., is_local => true).
          nullif(current_setting('cluster.traceparent', true), ''));
  return null;
end $$;

-- Truncate fires no row triggers: the lake would keep rows that are gone.
create function cdc.refuse_truncate() returns trigger language plpgsql as $$
begin
  raise exception '%.% is captured for the lake: use delete instead of truncate', tg_table_schema, tg_table_name
    using errcode = 'object_not_in_prerequisite_state';
end $$;

-- Starts capturing a table. Rows that already exist are copied later by
-- snapshot_chunk. Calling it again has no effect.
create function cdc.attach(in_schema text, in_table text) returns void language plpgsql as $$
declare
  target regclass := to_regclass(format('%I.%I', in_schema, in_table));
  empty  boolean;
begin
  if exists (select from cdc.tables t where t.schema_name = in_schema and t.table_name = in_table) then
    return;
  end if;
  if target is null then
    raise exception 'table %.% does not exist', in_schema, in_table using errcode = 'undefined_table';
  end if;
  if not exists (select from pg_index where indrelid = target and indisprimary) then
    raise exception 'table %.% has no primary key', in_schema, in_table using errcode = 'invalid_table_definition';
  end if;
  -- Creating a trigger waits for the writers of the table and stops new ones.
  perform set_config('lock_timeout', '2000', true);
  execute format('create trigger cdc_capture after insert or update or delete on %s for each row execute function cdc.capture()', target);
  execute format('create trigger cdc_truncate before truncate on %s execute function cdc.refuse_truncate()', target);
  -- Writers are still stopped here, so an empty table has nothing to copy.
  execute format('select not exists (select from %s)', target) into empty;
  insert into cdc.tables (schema_name, table_name, snapshot_done) values (in_schema, in_table, empty);
end $$;

create function cdc.detach(in_schema text, in_table text) returns void language plpgsql as $$
declare
  target regclass := to_regclass(format('%I.%I', in_schema, in_table));
begin
  if target is not null then
    perform set_config('lock_timeout', '2000', true);
    execute format('drop trigger if exists cdc_capture on %s', target);
    execute format('drop trigger if exists cdc_truncate on %s', target);
  end if;
  delete from cdc.tables t where t.schema_name = in_schema and t.table_name = in_table;
end $$;

-- Copies the next rows of a table that was not empty when it was attached, as
-- operation 'r'. Returns how many, or null when every table is done.
--
-- Writers are not stopped. Each row is locked before it gets a position, so a
-- change made before the copy has a lower position and one made after it has a
-- higher one: the highest position is always the latest state.
create function cdc.snapshot_chunk(wanted integer) returns integer language plpgsql as $$
declare
  t      cdc.tables;
  target regclass;
  keys   text;      -- x.a, x.b
  prior  text;      -- r.a, r.b
  copied integer;
  last   jsonb;
begin
  select * into t from cdc.tables where not snapshot_done order by schema_name, table_name limit 1 for update;
  if not found then
    return null;
  end if;
  target := format('%I.%I', t.schema_name, t.table_name)::regclass;
  select string_agg(format('x.%I', a.attname), ', ' order by k.ord), string_agg(format('r.%I', a.attname), ', ' order by k.ord)
    into keys, prior
    from pg_index i
    cross join unnest(i.indkey::smallint[]) with ordinality k (attnum, ord)
    join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum
   where i.indrelid = target and i.indisprimary;
  perform pg_current_xact_id();                -- the reader needs the xid to exist before the positions
  execute format($q$
    with chunk as (
      select x as r, row_number() over () as n
        from (select x.* from %1$s x
               where $1 is null or (%2$s) > (select %3$s from jsonb_populate_record(null::%1$s, $1) r)
               order by %2$s limit $2 for share) x
    ), logged as (
      insert into cdc.change_log (schema_name, table_name, op, after)
      select %4$L, %5$L, 'r', to_jsonb(r) from chunk order by n
    )
    select count(*), (array_agg(to_jsonb(r) order by n desc))[1] from chunk $q$, target, keys, prior, t.schema_name, t.table_name)
    into copied, last using t.snapshot_key, wanted;
  update cdc.tables set snapshot_key = coalesce(last, snapshot_key), snapshot_done = copied < wanted
   where schema_name = t.schema_name and table_name = t.table_name;
  return copied;
end $$;
