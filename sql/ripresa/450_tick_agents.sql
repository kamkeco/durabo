-- E22's tick jobs (contract section 8, E22's block 100 to 109; section "Durable AI agents (E22)").
-- A file after the runner (400_tick.sql, 401_tick_run.sql), so a job holds its ripresa.tick_run as
-- that type; its line is in ripresa_v1.tick (490_tick_api.sql).

-- Job 100, stream_watches: deletes the watches (330_streams.sql) whose until has passed. A watch is
-- a hint that names no other row, so a batch touches only the watches it takes: tick_batch_size()
-- of them at most, from the head of stream_watches_until, FOR UPDATE SKIP LOCKED (a watch_stream
-- renewing one holds it; it's passed over and goes in a later tick), then deleted by key. A delete
-- can't raise a row's own error, so the job opens no exception scope, and it isn't in tick_jobs(),
-- whose names each keep a minimum share of scopes from the jobs before them (contract section 8,
-- "Adding a job"): it runs after retention and the metrics job, on one line of ripresa_v1.tick. It
-- reads the index's head first, which is its next due time: idle (nothing expired), that one probe
-- is all it reads, and the oldest due watch otherwise, its lag.
create function ripresa.stream_watches_next_due() returns timestamptz
language sql stable
as $$
  select w.until from ripresa.stream_watches as w order by w.until, w.task_id limit 1
$$;

create function ripresa.tick_stream_watches(p_now timestamptz, p_budget_end timestamptz, p_subxacts int)
returns jsonb
language plpgsql
set plan_cache_mode = force_generic_plan
as $$
declare
  v_run ripresa.tick_run;
  v_next timestamptz;
  v_ids uuid[];
  v_n int;
begin
  v_next := ripresa.stream_watches_next_due();
  if not ripresa.tick_lock(100) then
    return ripresa.tick_skipped(v_next);
  end if;
  v_run := ripresa.tick_start(100, 'stream_watches', p_subxacts, false, p_now, '{"deleted": 0}');
  if v_next is null or v_next > p_now then
    return ripresa.tick_report(v_run, v_next, null);
  end if;
  v_run.oldest := v_next;
  loop
    -- The first batch always runs, so the job gets its share of a tick (490_tick_api.sql).
    if v_run.batches > 0 and clock_timestamp() >= p_budget_end then
      v_run.more := true;
      exit;
    end if;
    v_ids := array(
      select w.task_id from ripresa.stream_watches as w
      where w.until <= p_now
      order by w.until, w.task_id
      limit ripresa.tick_batch_size()
      for update skip locked);
    exit when cardinality(v_ids) = 0;
    delete from ripresa.stream_watches as w
    where w.task_id = any (v_ids) and (select w.until <= p_now);
    get diagnostics v_n = row_count;
    v_run.counts := ripresa.tick_add_counts(v_run.counts, jsonb_build_object('deleted', v_n));
    v_run.batches := v_run.batches + 1;
    exit when cardinality(v_ids) < ripresa.tick_batch_size();
  end loop;
  return ripresa.tick_report(v_run, ripresa.stream_watches_next_due(), null);
end $$;
