-- The export (E11; contract sections "Changing workflow code (E11)", "Versions and drains", and
-- "Operator reads (E19)"; design docs/design/versioning.md, section 2.4): tasks' histories as
-- export format 1's lines, which `ripresa export` writes and `python -m ripresa replay` replays.
-- The observer's read, never the administrator's alone (960_roles.sql): it returns payloads, step
-- values and results. It writes nothing, so it runs on a hot standby too.

-- The filter, checked and written out whole, so a cursor names the selection it continues:
-- {"queue", "task", "version", "which", "task_ids", "before_id", "no_results"}, each null when not
-- given but which (live by default: every state but the final three; finished; all) and no_results
-- (false). task_ids: 1 to 1,000 ids, kept once each, highest first.
create function ripresa.export_filter(p_filter jsonb) returns jsonb
language plpgsql stable
as $$
declare
  v_f jsonb := coalesce(nullif(p_filter, 'null'::jsonb), '{}'::jsonb);
  v_ids jsonb;
begin
  if jsonb_typeof(v_f) <> 'object' then
    perform ripresa.invalid('filter', 'must be an object');
  end if;
  if exists (select 1 from jsonb_object_keys(v_f) as k
             where k not in ('queue', 'task', 'version', 'which', 'task_ids', 'before_id', 'no_results')) then
    perform ripresa.invalid('filter', 'takes only queue, task, version, which, task_ids, before_id and no_results');
  end if;
  if coalesce(jsonb_typeof(v_f -> 'which'), 'null') <> 'null' and coalesce((v_f ->> 'which') not in ('live', 'finished', 'all'), true) then
    perform ripresa.invalid('filter.which', 'must be live, finished or all');
  end if;
  if coalesce(jsonb_typeof(v_f -> 'task_ids'), 'null') <> 'null' then
    if jsonb_typeof(v_f -> 'task_ids') <> 'array' or jsonb_array_length(v_f -> 'task_ids') not between 1 and 1000 then
      perform ripresa.invalid('filter.task_ids', 'must be an array of 1 to 1,000 task ids');
    end if;
    v_ids := (select jsonb_agg(x.id order by x.id desc) from (
      select distinct ripresa.json_uuid('filter.task_ids', e.value) as id from jsonb_array_elements(v_f -> 'task_ids') as e) as x);
  end if;
  return jsonb_build_object(
    'queue', case when coalesce(jsonb_typeof(v_f -> 'queue'), 'null') <> 'null' then ripresa.json_name('filter.queue', v_f -> 'queue') end,
    'task', case when coalesce(jsonb_typeof(v_f -> 'task'), 'null') <> 'null' then ripresa.json_name('filter.task', v_f -> 'task') end,
    'version', case when coalesce(jsonb_typeof(v_f -> 'version'), 'null') <> 'null' then ripresa.json_int('filter.version', v_f -> 'version', 1, 2147483647) end,
    'which', coalesce(v_f ->> 'which', 'live'),
    'task_ids', v_ids,
    'before_id', case when coalesce(jsonb_typeof(v_f -> 'before_id'), 'null') <> 'null' then ripresa.json_uuid('filter.before_id', v_f -> 'before_id') end,
    'no_results', case when coalesce(jsonb_typeof(v_f -> 'no_results'), 'null') <> 'null' then ripresa.json_bool('filter.no_results', v_f -> 'no_results') else false end);
end $$;

-- The selection's next candidate after p_key on p_path, read with one probe, or a few when the live
-- walk moves from one structure to the next. Paths: list (the filter's task_ids below before_id when
-- it is given, as every member of the filter is a condition, highest first, each by id; o_task null
-- for an id that names no task); ids (every task, by id downwards from before_id,
-- newest first); and the live tasks of a (queue, task), through the version inventory's index
-- (versions: by version, state and id), then tasks_ready (ready: by version and claim order), then
-- the running set (running: by id, filtered row by row). done: nothing is left. o_key is the
-- candidate's place on its path, which the cursor keeps; o_read the index entries read.
create function ripresa.export_probe(p_filter jsonb, p_path text, p_key jsonb,
  out o_path text, out o_key jsonb, out o_task ripresa.tasks, out o_read int)
language plpgsql stable
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
declare
  v_q text := p_filter ->> 'queue';
  v_t text := p_filter ->> 'task';
  v_v int := (p_filter ->> 'version')::int;
  v_key jsonb := nullif(p_key, 'null'::jsonb);
  v_id uuid;
  v_nil uuid := '00000000-0000-0000-0000-000000000000';
begin
  o_path := p_path;
  o_read := 0;
  loop
    if o_path = 'list' then
      select (e.value #>> '{}')::uuid into v_id from jsonb_array_elements(p_filter -> 'task_ids') as e
      where (v_key is null or (e.value #>> '{}')::uuid < (v_key ->> 0)::uuid)
        and (p_filter ->> 'before_id' is null or (e.value #>> '{}')::uuid < (p_filter ->> 'before_id')::uuid)
      limit 1;
      if v_id is null then
        o_path := 'done';
        return;
      end if;
      o_key := jsonb_build_array(v_id);
      -- Over both places (E17, P1, Read): a STABLE function's statements share its caller's
      -- snapshot, which sees a moving task in exactly one.
      select t.* into o_task from ripresa.tasks as t where t.id = v_id;
      if o_task.id is null then
        o_task := (ripresa.history_read(v_id)).o_task;
        o_read := o_read + 1;
      end if;
      o_read := o_read + 1;
      return;
    elsif o_path = 'ids' then
      v_id := coalesce((v_key ->> 0)::uuid, (p_filter ->> 'before_id')::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff');
      -- Every task by id over both places (E17): the next id below the key in each place's id
      -- index, the highest of the three, then its row from wherever it is.
      select x.id into v_id from (
        (select t.id from ripresa.tasks as t where t.id < v_id order by t.id desc limit 1)
        union all (select f.id from ripresa.finished as f where f.id < v_id order by f.id desc limit 1)
        union all (select f.id from ripresa.finished_overflow as f where f.id < v_id order by f.id desc limit 1)) as x
      order by x.id desc limit 1;
      o_task := null;
      if v_id is not null then
        select t.* into o_task from ripresa.tasks as t where t.id = v_id;
        if o_task.id is null then
          o_task := (ripresa.history_read(v_id)).o_task;
        end if;
      end if;
      o_read := o_read + 4;
      if o_task.id is null then
        o_path := 'done';
      else
        o_key := jsonb_build_array(o_task.id);
      end if;
      return;
    elsif o_path = 'versions' then
      select t.* into o_task from ripresa.tasks as t
      where t.state in ('scheduled', 'held', 'waiting', 'quarantined') and t.queue = v_q and t.task = v_t
        and (t.queue, t.task, t.handler_version, t.state, t.id)
            > (v_q, v_t, coalesce((v_key ->> 0)::int, v_v, 0), coalesce(v_key ->> 1, ''), coalesce((v_key ->> 2)::uuid, v_nil))
      order by t.queue, t.task, t.handler_version, t.state, t.id limit 1;
      o_read := o_read + 1;
      if o_task.id is not null and (v_v is null or o_task.handler_version = v_v) then
        o_key := jsonb_build_array(o_task.handler_version, o_task.state, o_task.id);
        return;
      end if;
      o_task := null;
      o_path := 'ready';
      v_key := null;
    elsif o_path = 'ready' then
      select t.* into o_task from ripresa.tasks as t
      where t.state = 'ready' and t.queue = v_q and t.task = v_t
        and (t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id)
            > (v_q, v_t, coalesce((v_key ->> 0)::int, v_v, 0), coalesce((v_key ->> 1)::timestamptz, '-infinity'),
               coalesce((v_key ->> 2)::timestamptz, '-infinity'), coalesce((v_key ->> 3)::uuid, v_nil))
      order by t.queue, t.task, t.handler_version, t.claim_rank, t.run_at, t.id limit 1;
      o_read := o_read + 1;
      if o_task.id is not null and (v_v is null or o_task.handler_version = v_v) then
        o_key := jsonb_build_array(o_task.handler_version, ripresa.iso(o_task.claim_rank), ripresa.iso(o_task.run_at), o_task.id);
        return;
      end if;
      o_task := null;
      o_path := 'running';
      v_key := null;
    elsif o_path = 'running' then
      select t.* into o_task from ripresa.tasks as t
      where t.state = 'running' and t.id > coalesce((v_key ->> 0)::uuid, v_nil)
      order by t.id limit 1;
      o_read := o_read + 1;
      if o_task.id is null then
        o_path := 'done';
      else
        o_key := jsonb_build_array(o_task.id);
      end if;
      return;
    else
      o_path := 'done';
      return;
    end if;
  end loop;
end $$;

-- The cursor of a page of this export, checked: {"filter", "path", "key", "task", "txn"}, its filter
-- the call's, written out whole. task is null at a task boundary, or the task in progress:
-- {"id", "part", "after", "attempts", "checkpoints", "wait_results"} (the part to go on with, the
-- last epoch, seq or [seq, idx] written in it, and the lines written so far). Returns it.
create function ripresa.export_cursor(p_after jsonb, p_filter jsonb, p_live boolean) returns jsonb
language plpgsql stable
as $$
declare
  v_task jsonb := p_after -> 'task';
  v_ok boolean;
begin
  begin
    v_ok := jsonb_typeof(p_after) = 'object'
      and (select array_agg(k order by k) from jsonb_object_keys(p_after) as k) = array['filter', 'key', 'path', 'task', 'txn']
      and p_after -> 'filter' = p_filter
      and (p_after ->> 'path') = any (case when p_filter -> 'task_ids' <> 'null'::jsonb then array['list']
                                           when p_live then array['versions', 'ready', 'running'] else array['ids'] end)
      and jsonb_typeof(p_after -> 'key') in ('array', 'null')
      and jsonb_typeof(p_after -> 'txn') in ('string', 'null')
      and (jsonb_typeof(v_task) = 'null'
           or (jsonb_typeof(v_task) = 'object'
               and (select array_agg(k order by k) from jsonb_object_keys(v_task) as k)
                   = array['after', 'attempts', 'checkpoints', 'id', 'part', 'wait_results']
               and (v_task ->> 'id')::uuid is not null
               and (v_task ->> 'part') in ('attempts', 'checkpoints', 'wait_results', 'end')
               and (v_task ->> 'attempts')::int >= 0 and (v_task ->> 'checkpoints')::int >= 0
               and (v_task ->> 'wait_results')::int >= 0));
    if v_ok and p_after ->> 'path' = 'ready' and jsonb_typeof(p_after -> 'key') = 'array' then
      v_ok := (p_after -> 'key' ->> 0)::int >= 1 and (p_after -> 'key' ->> 1)::timestamptz is not null
        and (p_after -> 'key' ->> 2)::timestamptz is not null and (p_after -> 'key' ->> 3)::uuid is not null;
    elsif v_ok and p_after ->> 'path' = 'versions' and jsonb_typeof(p_after -> 'key') = 'array' then
      v_ok := (p_after -> 'key' ->> 0)::int >= 1 and (p_after -> 'key' ->> 1) is not null and (p_after -> 'key' ->> 2)::uuid is not null;
    elsif v_ok and jsonb_typeof(p_after -> 'key') = 'array' then
      v_ok := (p_after -> 'key' ->> 0)::uuid is not null;
    end if;
    if v_ok and jsonb_typeof(v_task) = 'object' and jsonb_typeof(v_task -> 'after') <> 'null' then
      v_ok := case v_task ->> 'part'
        when 'attempts' then (v_task ->> 'after')::bigint is not null
        when 'checkpoints' then (v_task ->> 'after')::int is not null
        when 'wait_results' then (v_task -> 'after' ->> 0)::int is not null and (v_task -> 'after' ->> 1)::int is not null
        else false end;
    end if;
  exception when data_exception then
    v_ok := false;
  end;
  if not coalesce(v_ok, false) then
    perform ripresa.invalid('after', 'must be the cursor of a page of this export (same filter)');
  end if;
  return p_after;
end $$;

-- A page of the export (contract "Changing workflow code (E11)": export_page's row). Up to p_limit
-- (1 to 1,000) tasks' lines, each task's together, in this order: its task line, its attempts by
-- epoch, its checkpoints by seq (patches first, at their negative seqs), its children's rows by seq
-- and index, and its end line with the counts of those three; then one page line, {"type":
-- "page", "next", "scanned", "bytes"}. The reads' rules: plans that keep to indexes, at most
-- cli_scan_rows() (10,000) index entries a call (scanned), and at most 32 MiB of lines (bytes), of
-- which a value takes at most 1 MiB (the value profile), so a call always returns a whole line.
--
-- One snapshot per task (design section 2.4, round 3's B3 and round 4): the function is STABLE, so
-- every line of a call comes from one snapshot, at any level. A task whose lines don't fit what is
-- left of the call is left whole to the next call, which starts with it; only a task that is the
-- call's first goes on across calls, and only in the transaction that read its first page: a
-- REPEATABLE READ or SERIALIZABLE READ ONLY one holding no xid, so it has written nothing (every
-- write assigns the top-level xid, which stays assigned until it ends). Then next names the task,
-- the part, the last epoch, seq or index written, and a token: a random UUID the transaction keeps
-- in its transaction-local setting ripresa.export_txn (made by its first such call, reused by later
-- ones). At READ COMMITTED or read-write next has no token; at REPEATABLE READ or SERIALIZABLE READ
-- ONLY holding an xid the call raises 25000 instead. A call given a cursor inside a task raises 25000
-- before any line unless the cursor has a token and the call runs in the transaction holding it, at
-- REPEATABLE READ or SERIALIZABLE, read-only, holding no xid. So a task's lines that end with its end
-- line were read under one snapshot.
--
-- p_filter: queue, task, version, which (live, finished, all), task_ids (up to 1,000), before_id and
-- no_results (each task's own result left out: null). task_ids are read by id, highest first; the
-- live tasks of a (queue, task) through tasks_versions, tasks_ready and the running set; any other
-- selection walks ids downwards (newest first), filtering row by row within the budget. p_after is
-- the previous page's next; next is null once the selection is done.
create function ripresa_v1.export_page(p_filter jsonb, p_after jsonb default null, p_limit int default 100)
returns setof jsonb
language plpgsql stable security definer
set search_path = pg_catalog, ripresa, pg_temp
set jit = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_sort = off
set enable_incremental_sort = off
as $$
declare
  c_bytes constant bigint := 33554432;
  v_filter jsonb := ripresa.export_filter(p_filter);
  v_after jsonb := nullif(p_after, 'null'::jsonb);
  v_live boolean;
  v_rr boolean := current_setting('transaction_isolation') in ('repeatable read', 'serializable');
  v_ro boolean := current_setting('transaction_read_only') = 'on';
  v_txn text;
  v_left int := ripresa.cli_scan_rows();
  v_bytes bigint := 0;
  v_lines int := 0;
  v_tasks int := 0;
  -- The selection's place: the last candidate taken or passed over.
  v_path text;
  v_key jsonb;
  v_probe record;
  -- The task in progress.
  v_t ripresa.tasks;
  v_tpath text;
  v_tkey jsonb;
  v_part text;
  v_pafter jsonb;
  v_na int;
  v_nc int;
  v_nw int;
  v_buf jsonb[];
  v_bufbytes bigint;
  v_line jsonb;
  v_len bigint;
  v_stop boolean := false;
  r record;
  v_next jsonb;
begin
  perform ripresa.check_int('limit', p_limit, 1, 1000);
  v_live := v_filter -> 'task_ids' = 'null'::jsonb and v_filter ->> 'queue' is not null and v_filter ->> 'task' is not null
    and v_filter ->> 'which' = 'live' and v_filter -> 'before_id' = 'null'::jsonb;
  v_path := case when v_filter -> 'task_ids' <> 'null'::jsonb then 'list' when v_live then 'versions' else 'ids' end;
  if v_after is not null then
    perform ripresa.export_cursor(v_after, v_filter, v_live);
    v_path := v_after ->> 'path';
    v_key := nullif(v_after -> 'key', 'null'::jsonb);
    if v_after -> 'task' <> 'null'::jsonb then
      -- A continuation: only in the transaction that began the task, unchanged since.
      v_txn := nullif(current_setting('ripresa.export_txn', true), '');
      if v_after ->> 'txn' is null or not v_rr or not v_ro or v_txn is distinct from v_after ->> 'txn'
         or pg_current_xact_id_if_assigned() is not null then
        raise exception 'export continues a task only in the transaction that began it'
          using errcode = 'invalid_transaction_state',
            detail = 'A task read across calls goes on only in the REPEATABLE READ or SERIALIZABLE READ ONLY transaction that read its first page, holding no xid, so every line comes from one snapshot.',
            hint = 'Roll back and export the task again from its first line, in a REPEATABLE READ READ ONLY transaction.';
      end if;
      select t.* into v_t from ripresa.tasks as t where t.id = (v_after -> 'task' ->> 'id')::uuid;
      if v_t.id is null then
        v_t := (ripresa.history_read((v_after -> 'task' ->> 'id')::uuid)).o_task;
        v_left := v_left - 1;
      end if;
      v_left := v_left - 1;
      v_tpath := v_path;
      v_tkey := v_key;
      v_part := v_after -> 'task' ->> 'part';
      v_pafter := nullif(v_after -> 'task' -> 'after', 'null'::jsonb);
      v_na := (v_after -> 'task' ->> 'attempts')::int;
      v_nc := (v_after -> 'task' ->> 'checkpoints')::int;
      v_nw := (v_after -> 'task' ->> 'wait_results')::int;
    end if;
  end if;

  loop
    -- The next task, unless one is in progress.
    if v_part is null then
      exit when v_path = 'done' or v_tasks >= p_limit or v_left <= 0;
      select * into v_probe from ripresa.export_probe(v_filter, v_path, v_key);
      v_left := v_left - v_probe.o_read;
      if v_probe.o_path = 'done' then
        v_path := 'done';
        v_key := null;
        exit;
      end if;
      v_t := v_probe.o_task;
      if v_t.id is null
         or (v_filter ->> 'queue' is not null and v_t.queue <> v_filter ->> 'queue')
         or (v_filter ->> 'task' is not null and v_t.task <> v_filter ->> 'task')
         or (v_filter ->> 'version' is not null and v_t.handler_version <> (v_filter ->> 'version')::int)
         or (v_filter ->> 'which' = 'live' and v_t.state in ('succeeded', 'failed', 'cancelled'))
         or (v_filter ->> 'which' = 'finished' and v_t.state not in ('succeeded', 'failed', 'cancelled')) then
        v_path := v_probe.o_path;
        v_key := v_probe.o_key;
        continue;
      end if;
      v_tpath := v_probe.o_path;
      v_tkey := v_probe.o_key;
      v_part := 'task';
      v_pafter := null;
      v_na := 0;
      v_nc := 0;
      v_nw := 0;
    end if;

    -- The task's lines, held until its end line or until the call stops.
    v_buf := '{}';
    v_bufbytes := 0;
    if v_t.id is not null and v_part = 'task' then
      v_line := jsonb_build_object('type', 'task', 'task_id', v_t.id, 'queue', v_t.queue, 'task', v_t.task,
        'version', v_t.handler_version, 'state', v_t.state, 'run', v_t.run, 'epoch', v_t.epoch, 'failures', v_t.failures,
        'payload', v_t.payload, 'headers', v_t.headers, 'enqueued_at', ripresa.iso(v_t.enqueued_at),
        'started_at', ripresa.iso(v_t.started_at), 'finished_at', ripresa.iso(v_t.finished_at),
        'result', case when (v_filter ->> 'no_results')::boolean then null else v_t.result end,
        'error', v_t.error, 'parent_id', v_t.parent_id, 'root_id', v_t.root_id);
      v_len := octet_length(v_line::text);
      if v_lines > 0 and v_bytes + v_len > c_bytes then
        v_stop := true;
      else
        v_buf := v_buf || v_line;
        v_bufbytes := v_bufbytes + v_len;
        v_part := 'attempts';
      end if;
    end if;
    if v_t.id is not null and not v_stop and v_part = 'attempts' then
      -- A finished task's history is in its twins' partitions (E17, P1, Read), read through each
      -- twin's parent as checkpoints() reads them, and in the live tables (what its move left
      -- pending); a live task's only in the live tables (the twin's branch a one-time false filter).
      -- The move takes a member's rows oldest first, so the twin's come before the live ones in the
      -- member's order: the twin's branch, then the live one, each on its own index in that order
      -- (an Append runs its branches in turn), with no sort over both.
      for r in (select a.epoch, a.outcome, a.started_at, a.ended_at, a.error from ripresa.finished_attempts as a
                where v_t.state in ('succeeded', 'failed', 'cancelled')
                  and a.task_id = v_t.id and a.epoch > coalesce((v_pafter #>> '{}')::bigint, -1)
                order by a.task_id, a.epoch limit greatest(v_left, 0) + 1)
               union all
               (select a.epoch, a.outcome, a.started_at, a.ended_at, a.error from ripresa.attempts as a
                where a.task_id = v_t.id and a.epoch > coalesce((v_pafter #>> '{}')::bigint, -1)
                order by a.task_id, a.epoch limit greatest(v_left, 0) + 1) loop
        if v_left <= 0 then v_stop := true; exit; end if;
        v_left := v_left - 1;
        v_line := jsonb_build_object('type', 'attempt', 'task_id', v_t.id, 'epoch', r.epoch, 'outcome', r.outcome,
          'started_at', ripresa.iso(r.started_at), 'ended_at', ripresa.iso(r.ended_at), 'error_type', r.error ->> 'type');
        v_len := octet_length(v_line::text);
        if v_lines + cardinality(v_buf) > 0 and v_bytes + v_bufbytes + v_len > c_bytes then v_stop := true; exit; end if;
        v_buf := v_buf || v_line;
        v_bufbytes := v_bufbytes + v_len;
        v_pafter := to_jsonb(r.epoch);
        v_na := v_na + 1;
      end loop;
      if not v_stop then
        v_part := 'checkpoints';
        v_pafter := null;
      end if;
    end if;
    if v_t.id is not null and not v_stop and v_part = 'checkpoints' then
      for r in (select c.seq, c.kind, c.name, c.value, c.epoch, c.written_by, c.created_at from ripresa.finished_checkpoints as c
                where v_t.state in ('succeeded', 'failed', 'cancelled')
                  and c.task_id = v_t.id and c.seq > coalesce((v_pafter #>> '{}')::int, -2147483648)
                order by c.task_id, c.seq limit greatest(v_left, 0) + 1)
               union all
               (select c.seq, c.kind, c.name, c.value, c.epoch, c.written_by, c.created_at from ripresa.checkpoints as c
                where c.task_id = v_t.id and c.seq > coalesce((v_pafter #>> '{}')::int, -2147483648)
                order by c.task_id, c.seq limit greatest(v_left, 0) + 1) loop
        if v_left <= 0 then v_stop := true; exit; end if;
        v_left := v_left - 1;
        v_line := jsonb_build_object('type', 'checkpoint', 'task_id', v_t.id, 'seq', r.seq, 'kind', r.kind, 'name', r.name,
          'value', r.value, 'epoch', r.epoch, 'written_by', r.written_by, 'created_at', ripresa.iso(r.created_at));
        v_len := octet_length(v_line::text);
        if v_lines + cardinality(v_buf) > 0 and v_bytes + v_bufbytes + v_len > c_bytes then v_stop := true; exit; end if;
        v_buf := v_buf || v_line;
        v_bufbytes := v_bufbytes + v_len;
        v_pafter := to_jsonb(r.seq);
        v_nc := v_nc + 1;
      end loop;
      if not v_stop then
        v_part := 'wait_results';
        v_pafter := null;
      end if;
    end if;
    if v_t.id is not null and not v_stop and v_part = 'wait_results' then
      for r in (select w.seq, w.idx, w.child_id, w.state, w.result, w.error from ripresa.finished_wait_results as w
                where v_t.state in ('succeeded', 'failed', 'cancelled') and w.task_id = v_t.id
                  and (w.task_id, w.seq, w.idx) > (v_t.id, coalesce((v_pafter ->> 0)::int, -2147483648), coalesce((v_pafter ->> 1)::int, -2147483648))
                order by w.task_id, w.seq, w.idx limit greatest(v_left, 0) + 1)
               union all
               (select w.seq, w.idx, w.child_id, w.state, w.result, w.error from ripresa.wait_results as w
                where w.task_id = v_t.id
                  and (w.task_id, w.seq, w.idx) > (v_t.id, coalesce((v_pafter ->> 0)::int, -2147483648), coalesce((v_pafter ->> 1)::int, -2147483648))
                order by w.task_id, w.seq, w.idx limit greatest(v_left, 0) + 1) loop
        if v_left <= 0 then v_stop := true; exit; end if;
        v_left := v_left - 1;
        v_line := jsonb_build_object('type', 'wait_result', 'task_id', v_t.id, 'seq', r.seq, 'idx', r.idx,
          'child_id', r.child_id, 'state', r.state, 'result', r.result, 'error', r.error);
        v_len := octet_length(v_line::text);
        if v_lines + cardinality(v_buf) > 0 and v_bytes + v_bufbytes + v_len > c_bytes then v_stop := true; exit; end if;
        v_buf := v_buf || v_line;
        v_bufbytes := v_bufbytes + v_len;
        v_pafter := jsonb_build_array(r.seq, r.idx);
        v_nw := v_nw + 1;
      end loop;
      if not v_stop then
        v_part := 'end';
        v_pafter := null;
      end if;
    end if;
    if v_t.id is not null and not v_stop and v_part = 'end' then
      v_line := jsonb_build_object('type', 'end', 'task_id', v_t.id, 'attempts', v_na, 'checkpoints', v_nc, 'wait_results', v_nw);
      v_len := octet_length(v_line::text);
      if v_lines + cardinality(v_buf) > 0 and v_bytes + v_bufbytes + v_len > c_bytes then
        v_stop := true;
      else
        v_buf := v_buf || v_line;
        v_bufbytes := v_bufbytes + v_len;
      end if;
    end if;

    if v_stop and v_lines > 0 then
      -- Not the call's first task: left whole to the next call, which starts with it.
      v_part := null;
      exit;
    end if;
    -- Returned: a whole task, or the call's first task as far as it goes.
    return query select x from unnest(v_buf) as x;
    v_lines := v_lines + cardinality(v_buf);
    v_bytes := v_bytes + v_bufbytes;
    v_path := v_tpath;
    v_key := v_tkey;
    exit when v_stop;
    v_tasks := v_tasks + 1;
    v_part := null;
  end loop;

  if v_part is not null then
    -- Stopped inside the call's first task: it goes on only in this transaction, as it is now.
    if v_rr and v_ro then
      if pg_current_xact_id_if_assigned() is not null then
        raise exception 'export gives a task''s continuation only to a transaction that holds no xid'
          using errcode = 'invalid_transaction_state',
            detail = 'This REPEATABLE READ or SERIALIZABLE READ ONLY transaction holds an xid, so it may have written something its later pages would read.',
            hint = 'Export in a REPEATABLE READ READ ONLY transaction that writes and locks nothing.';
      end if;
      v_txn := nullif(current_setting('ripresa.export_txn', true), '');
      if v_txn is null then
        v_txn := gen_random_uuid()::text;
        perform set_config('ripresa.export_txn', v_txn, true);
      end if;
    else
      v_txn := null;
    end if;
    v_next := jsonb_build_object('filter', v_filter, 'path', v_path, 'key', v_key, 'txn', v_txn,
      'task', jsonb_build_object('id', v_t.id, 'part', v_part, 'after', v_pafter,
        'attempts', v_na, 'checkpoints', v_nc, 'wait_results', v_nw));
  elsif v_path <> 'done' then
    v_next := jsonb_build_object('filter', v_filter, 'path', v_path, 'key', v_key, 'task', null, 'txn', null);
  end if;
  return next jsonb_build_object('type', 'page', 'next', v_next, 'scanned', ripresa.cli_scan_rows() - v_left, 'bytes', v_bytes);
end $$;
