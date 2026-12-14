-- Migrations (E17): the migration lock, what a bundle may hold, and adopting an install from before
-- E17. Contract: docs/design/core-contract.md, "Upgrades and history (E17)". ADR 0009.

-- The advisory keys of E17's block (contract section 8), two-key form (ripresa.lock_space(), n),
-- both session level: 70, the migration lock, held by a migration client for its whole run; 71,
-- the maintenance lock, held by the owner's maintenance loop for each pass and by a migration
-- client for its whole run, so maintenance never interleaves with a migration's steps.
create function ripresa.migration_lock_key() returns int
language sql immutable parallel safe
as $$ select 70 $$;

create function ripresa.maintenance_lock_key() returns int
language sql immutable parallel safe
as $$ select 71 $$;

-- How many of keys 70 and 71 this session holds.
create function ripresa.migration_locks_mine() returns int
language sql volatile
set search_path = pg_catalog, pg_temp
as $$
  select count(distinct l.objid)::int from pg_locks as l
  where l.locktype = 'advisory' and l.pid = pg_backend_pid() and l.granted and l.objsubid = 2
    and l.classid = ripresa.lock_space()::oid
    and l.objid in (ripresa.migration_lock_key()::oid, ripresa.maintenance_lock_key()::oid)
$$;

-- Every migrate_* function that changes something starts with the owner check, then this: the
-- session holds both keys, which migrate_lock took, so no two clients ever run steps at once.
create function ripresa.migration_lock_check() returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  if ripresa.migration_locks_mine() < 2 then
    raise exception using errcode = '55000',
      message = 'migrations: this session doesn''t hold the migration lock: call ripresa.migrate_lock() first';
  end if;
end $$;

-- Refuses (42501) while a role other than the owner holds CREATE on ripresa or ripresa_v1, PUBLIC
-- included (review S1: PUBLIC is grantee 0, which has no pg_roles row, so the join is a left
-- join), naming each grant. migration_finish runs it before it changes anything (review R2), and
-- migrate_lock before it takes the lock (review follow-up 1): every step runs as the owner, and a
-- function of such a role that overloads one a statement calls, with a closer argument type,
-- would run as the owner too. A grant made during the run is caught by the finish.
create function ripresa.migration_create_check() returns void
language plpgsql stable
set search_path = pg_catalog, pg_temp
as $$
declare
  v_open text;
begin
  select string_agg(format('schema %s to %s', n.nspname, coalesce(r.rolname::text, 'PUBLIC')), ', '
                    order by n.nspname, coalesce(r.rolname::text, 'PUBLIC')) into v_open
  from pg_namespace as n
  cross join aclexplode(n.nspacl) as a
  left join pg_roles as r on r.oid = a.grantee
  where n.nspname in ('ripresa', 'ripresa_v1') and a.privilege_type = 'CREATE' and a.grantee <> n.nspowner;
  if v_open is not null then
    raise exception using errcode = '42501', message = format(
      'migration: only the owner of Ripresa''s schemas (%s) may create objects in them, but CREATE is granted on %s: '
      'revoke it (configure_grants does), then migrate again', ripresa.migration_owner(), v_open);
  end if;
end $$;

-- Takeover's audit (re-review D2b-1, FD2d). Ending a session is an administrative action, so it
-- is audited before any signal, and in a transaction of its own: PostgreSQL has no autonomous
-- transaction, and a row written in the call that signals would roll back with that call (a
-- client's deadline cancels it) after the session was ended. So migrate_lock(true), finding a
-- holder it may end, first writes a migrate_takeover row naming that holder and answers takeover,
-- without signalling that holder; the row commits with that call (call 2 runs in autocommit). Only the next
-- call signals, and only a holder that a committed row of this session (pid, start and login) names
-- by pid and backend_start, written in the last 60 s: a pid another session reused since has
-- another backend_start and is never signalled.
--
-- The state of this session's newest takeover row for holder (p_pid, p_start) of the last 60 s:
-- null when there is none, committed, or in progress when this very transaction wrote it (a second
-- call in the same transaction cannot signal this holder because its row could still roll back).
create function ripresa.migration_takeover_state(p_pid int, p_login name, p_start timestamptz, p_lock text,
                                                 p_caller_start timestamptz) returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  v_at timestamptz;
  v_xact xid8;
begin
  select a.at, (a.details ->> 'xact')::xid8 into v_at, v_xact
  from ripresa.audit as a
  where a.action = 'migrate_takeover' and a.actor collate "C" = session_user::text
    and a.details ->> 'caller_pid' = pg_backend_pid()::text
    and (a.details ->> 'caller_backend_start')::timestamptz = p_caller_start
    and a.details ->> 'pid' = p_pid::text and a.details ->> 'login' = p_login::text
    and (a.details ->> 'backend_start')::timestamptz is not distinct from p_start
    and a.details ->> 'lock' = p_lock
  order by a.seq desc
  limit 1;
  -- The lookup itself can block. Read the live database clock (or the test clock) afterwards.
  if found and v_at >= ripresa.fence_now() - interval '60 seconds' then
    return pg_xact_status(v_xact);
  end if;
  return null;
end $$;

-- Writes the migrate_takeover row for a holder of the migration (70) or maintenance (71) key,
-- whatever the session's ripresa.migrate_dry_run says: a dry run never takes over (its clients
-- refuse --takeover before they connect), and a takeover is audited always. xact is the writing
-- transaction (pg_current_xact_id), which migration_takeover_state asks pg_xact_status about.
create function ripresa.migration_takeover_audit(p_pid int, p_login name, p_application text, p_start timestamptz,
                                                  p_state text, p_lock text, p_caller_start timestamptz) returns void
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
begin
  perform ripresa.audit('migrate_takeover', null, null, jsonb_build_object(
    'pid', p_pid, 'login', p_login, 'application', p_application, 'backend_start', p_start, 'state', p_state,
    'lock', p_lock, 'caller_pid', pg_backend_pid(), 'caller_backend_start', p_caller_start,
    'xact', pg_current_xact_id()::text));
end $$;

-- Takes keys 70 and 71 for this session, without waiting: acquired, or held with the session
-- that holds one and what to do about it. The client calls it again until it gets the lock or
-- gives up (contract, "The loop"). Any role can take an advisory key, since they need no
-- privilege, so the holder may not be a migrator at all (ADR 0009, "Who may hold the lock").
-- p_takeover ends a holder that is a session of the owner (a stuck client, say) and takes its
-- place: takeover first, which audits it without signalling it (above), then, called again,
-- taken over. It waits for that session at most about 1 s (round 7): a session still there
-- then is answered held, so the client's one deadline decides what happens next (contract, "The
-- loop", call 2). pg_stat_activity names a session by its login role, never the role it set,
-- and only a role with the privileges of that login role may end it (review R1). So a stuck
-- client that logged in as a member of the owner and set its role to the owner is answered
-- held by your login role when this session logged in as that same role (after its takeover
-- row committed, as above): the client itself ends it under its login role (SET ROLE NONE,
-- pg_terminate_backend), sets its role again and calls again. The engine never changes role,
-- and never ends another login role's session.
-- Before any of that it refuses (42501) while a role other than the owner holds CREATE on the
-- schemas, as migration_finish does (review follow-up 1), reading the ACLs as they are when its
-- statement starts: it refuses REPEATABLE READ and SERIALIZABLE first (migration_level_check, 970).
create function ripresa.migrate_lock(p_takeover boolean default false)
returns table (status text, pid int, holder name, application text, since timestamptz, state text, query text, advice text)
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
#variable_conflict use_column
declare
  v_key int;
  v_try int;
  v_took int;
  v_owner name;
  v_lock text;
  v_caller_start timestamptz;
  v_intent text;
  v_until timestamptz;
  v_lingers boolean := false;
  h record;
begin
  perform ripresa.migration_level_check('migrate_lock');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_create_check();
  -- A run starts here: its first committed chunk of a batch step is audited (migrate_done, 973),
  -- and only a dry run's own transaction-local ripresa.migrate_dry_run, set after its BEGIN,
  -- silences the audit of its records (migration_record_audit, 970), whatever the session's
  -- startup options said (a leftover PGOPTIONS or a pooler's options; FD2c).
  perform set_config('ripresa.migrate_batch_audited', '', false);
  perform set_config('ripresa.migrate_dry_run', '', false);
  v_owner := ripresa.migration_owner();
  foreach v_key in array array[ripresa.migration_lock_key(), ripresa.maintenance_lock_key()] loop
    continue when exists (select 1 from pg_locks as l
                          where l.locktype = 'advisory' and l.pid = pg_backend_pid() and l.granted and l.objsubid = 2
                            and l.classid = ripresa.lock_space()::oid and l.objid = v_key::oid);
    for v_try in 1 .. 3 loop
      exit when pg_try_advisory_lock(ripresa.lock_space(), v_key);
      select l.pid, a.usename, a.application_name, a.backend_start, a.state, left(a.query, 200) as query
        into h
      from pg_locks as l left join pg_stat_activity as a on a.pid = l.pid
      where l.locktype = 'advisory' and l.granted and l.objsubid = 2 and l.pid <> pg_backend_pid()
        and l.database = (select d.oid from pg_database as d where d.datname = current_database())
        and l.classid = ripresa.lock_space()::oid and l.objid = v_key::oid
      limit 1;
      continue when not found;
      v_lock := case v_key when 70 then 'migration' else 'maintenance' end;
      -- A holder this call may end (the owner's session) or hand to the client to end (one of
      -- this login role): ended only once a committed takeover row of this session names it.
      -- SET ROLE can hide even our own backend_start. In that case the client recorded it
      -- as the login role before asking for takeover. Never match a missing caller identity.
      if p_takeover and ((h.usename = v_owner and h.backend_start is not null) or h.usename = session_user) then
        select coalesce(a.backend_start, nullif(current_setting('ripresa.migrate_caller_start', true), '')::timestamptz)
          into v_caller_start from pg_stat_activity as a where a.pid = pg_backend_pid();
        if v_caller_start is null then
          raise exception using errcode = '55000',
            message = 'migrate_lock: record this login''s backend_start in ripresa.migrate_caller_start before SET ROLE';
        end if;
        v_intent := ripresa.migration_takeover_state(h.pid, h.usename, h.backend_start, v_lock, v_caller_start);
        -- The previous owner may have unlocked and returned its connection to a pool while
        -- the audit was locked. Prefer taking a free key, even if the session is still alive.
        exit when pg_try_advisory_lock(ripresa.lock_space(), v_key);
        if v_intent is distinct from 'committed' then
          if v_intent is null then
            perform ripresa.migration_takeover_audit(h.pid, h.usename, h.application_name, h.backend_start,
                                                      h.state, v_lock, v_caller_start);
          end if;
          status := 'takeover'; pid := h.pid; holder := h.usename; application := h.application_name;
          since := h.backend_start; state := h.state; query := h.query;
          advice := format(
            'session %s of %s holds Ripresa''s %s lock (advisory key (%s, %s)): its takeover is audited (migrate_takeover), '
            'and the row commits with this call; call migrate_lock(true) again, in a transaction of its own, to end it',
            h.pid, h.usename, v_lock, ripresa.lock_space(), v_key);
          return next;
          return;
        end if;
      end if;
      if p_takeover and h.usename = v_owner and v_try < 3 then
        -- Without a timeout, which would make the server wait for the session up to that long,
        -- whatever the client's deadline: then a look for its pid every 50 ms, for about 1 s. Only
        -- the pid's absence proves the session ended (pg_terminate_backend's answer doesn't), and a
        -- backend leaves pg_stat_activity only after it released its locks (ShutdownPostgres runs
        -- before the hook that clears its entry). pg_stat_clear_snapshot drops the transaction's
        -- cached copy of pg_stat_activity, so each look reads it afresh. Gone: the lock is tried
        -- again, as after any holder. Still there (blocked in a write, or in a program that
        -- ignores the signal): held, saying so. Only the session the audit names is signalled: its
        -- pid, backend_start and ownership of this exact key, read afresh.
        perform pg_stat_clear_snapshot();
        perform pg_terminate_backend(a.pid)
        from pg_stat_activity as a join pg_locks as l on l.pid = a.pid
        where a.pid = h.pid and a.backend_start = h.backend_start and a.usename = v_owner
          and l.locktype = 'advisory' and l.granted and l.objsubid = 2
          and l.database = (select d.oid from pg_database as d where d.datname = current_database())
          and l.classid = ripresa.lock_space()::oid and l.objid = v_key::oid
        limit 1;
        continue when not found;
        v_until := clock_timestamp() + interval '1 second';
        loop
          perform pg_stat_clear_snapshot();
          exit when not exists (select 1 from pg_stat_activity as a where a.pid = h.pid);
          if clock_timestamp() >= v_until then
            v_lingers := true;
            exit;
          end if;
          perform pg_sleep(0.05);
        end loop;
        if not v_lingers then
          v_took := h.pid;
          continue;
        end if;
      end if;
      status := 'held'; pid := h.pid; holder := h.usename; application := h.application_name;
      since := h.backend_start; state := h.state; query := h.query;
      if v_lingers then
        advice := format(
          'session %s of the owner holds Ripresa''s %s lock (advisory key (%s, %s)) and was asked to end (pg_terminate_backend), '
          'but was still there 1 s later, likely blocked in a write or a program that ignores the signal: it ends once that '
          'returns. Ask again, within your deadline, to take over once it is gone',
          h.pid, v_lock, ripresa.lock_space(), v_key);
      elsif h.usename = v_owner then
        advice := format(
          'session %s of the owner holds Ripresa''s %s lock (advisory key (%s, %s)): another migration, a maintenance pass, '
          'or a client that lost its connection. Wait for it, or end it with select pg_terminate_backend(%s), '
          'or take over (the owner may end its own sessions)',
          h.pid, v_lock, ripresa.lock_space(), v_key, h.pid);
      elsif p_takeover and h.usename = session_user then
        status := 'held by your login role';
        advice := format(
          'session %s of %s, the role this session logged in as, holds Ripresa''s %s lock (advisory key (%s, %s)), likely a '
          'migration client that set its role to the owner: take over as %s, which may end its own sessions: SET ROLE NONE, '
          'select pg_terminate_backend(%s), wait until it is gone, set the role to the owner again and call migrate_lock again',
          h.pid, h.usename, v_lock, ripresa.lock_space(), v_key, h.usename, h.pid);
      elsif coalesce(pg_has_role(h.usename, v_owner, 'MEMBER'), false) then
        advice := format(
          'session %s of role %s, a member of the owner, likely a migration client that set its role to the owner, holds '
          'Ripresa''s %s lock (advisory key (%s, %s)). Wait for it, or end it with select pg_terminate_backend(%s): %s itself '
          '(connected without SET ROLE), a superuser or a member of pg_signal_backend can; a client that logs in as %s '
          'takes over on request',
          h.pid, h.usename, v_lock, ripresa.lock_space(), v_key, h.pid, h.usename, h.usename);
      else
        advice := format(
          'session %s of role %s, which isn''t Ripresa''s owner or a member of it, holds Ripresa''s %s lock (advisory key (%s, %s)): '
          'it isn''t a migrator. Its own role, a superuser or a member of pg_signal_backend can end it with '
          'select pg_terminate_backend(%s); find who runs it from its application name and address in pg_stat_activity',
          h.pid, coalesce(h.usename::text, '?'), v_lock, ripresa.lock_space(), v_key, h.pid);
      end if;
      return next;
      return;
    end loop;
    if not exists (select 1 from pg_locks as l
                   where l.locktype = 'advisory' and l.pid = pg_backend_pid() and l.granted and l.objsubid = 2
                     and l.classid = ripresa.lock_space()::oid and l.objid = v_key::oid) then
      status := 'held'; advice := 'the lock changed hands while it was asked for: ask again';
      return next;
      return;
    end if;
  end loop;
  status := case when v_took is null then 'acquired' else 'taken over' end;
  pid := v_took;
  return next;
end $$;

-- Releases keys 70 and 71 if this session holds them. Ending the session releases them too. It
-- answers at every isolation level (round 8): it reads only pg_locks, this session's own rows, which
-- no snapshot hides, and releases only this session's advisory keys, so a finalizer can release the
-- lock whatever level it has set back (contract, "Upgrades and history (E17)", "Every exit cleans up").
create function ripresa.migrate_unlock() returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  v_key oid;
  v_held boolean := false;
begin
  perform ripresa.migration_owner_check();
  -- migrate_lock never takes a key this session holds, so each is held once.
  for v_key in select l.objid from pg_locks as l
               where l.locktype = 'advisory' and l.pid = pg_backend_pid() and l.granted and l.objsubid = 2
                 and l.classid = ripresa.lock_space()::oid
                 and l.objid in (ripresa.migration_lock_key()::oid, ripresa.maintenance_lock_key()::oid) loop
    v_held := pg_advisory_unlock(ripresa.lock_space(), v_key::text::int) or v_held;
  end loop;
  return case when v_held then 'released' else 'not held' end;
end $$;

-- The transaction-control command a statement's first words (lower case, at most four) are, or null.
create function ripresa.migration_tx_command(p_words text[]) returns text
language sql immutable
set search_path = pg_catalog, pg_temp
as $$
  select case
    when p_words[1] = 'begin' then 'BEGIN'
    when p_words[1] = 'start' and p_words[2] = 'transaction' then 'START TRANSACTION'
    when p_words[1] = 'commit' and p_words[2] = 'prepared' then 'COMMIT PREPARED'
    when p_words[1] = 'commit' then 'COMMIT'
    when p_words[1] = 'end' then 'END'
    when p_words[1] = 'abort' then 'ABORT'
    when p_words[1] = 'rollback' and p_words[2] = 'prepared' then 'ROLLBACK PREPARED'
    when p_words[1] = 'rollback' and (p_words[2] = 'to' or (p_words[2] in ('work', 'transaction') and p_words[3] = 'to')) then null
    when p_words[1] = 'rollback' then 'ROLLBACK'
    -- PREPARE TRANSACTION 'id', not a prepared statement named transaction.
    when p_words[1] = 'prepare' and p_words[2] = 'transaction' and p_words[3] is distinct from 'as'
         and p_words[3] is distinct from '(' then 'PREPARE TRANSACTION'
  end
$$;

-- The skeleton of p_sql: the text as the server's lexer (scan.l) reads it with
-- standard_conforming_strings on, which migrate_begin sets for a tx, batch or check step's
-- transaction (review 3, N1) and migrate_next requires for a nontx step's statement and cleanup
-- (Astra's E17 B2). A comment becomes a space (a line comment ends at a newline or a carriage
-- return; block comments nest); a quoted string (an E'' string with its backslash escapes, and the
-- strings that go on from it across whitespace holding a newline, which are read the same way), a
-- quoted identifier or a dollar-quoted body becomes the placeholder word _. A tag is letters,
-- digits after the first, _ and non-ASCII characters, all of which make identifiers too, and a $
-- within an identifier is part of it; every other non-ASCII character becomes x, so the skeleton is
-- ASCII. whole: whether the text ends outside every comment, quote and body; when it doesn't, the
-- skeleton stops at the one left open, and the server refuses the whole text. Its own literals are
-- read with standard_conforming_strings on, whatever the session's setting.
create function ripresa.migration_skeleton(p_sql text, out skeleton text, out whole boolean)
language plpgsql immutable
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
declare
  v_rest text := coalesce(p_sql, '');
  v_out text := '';
  v_run text;
  v_seg text;
  v_tag text;
  -- The token the skeleton ends in, which a run of letters, digits and _ goes on with: '' (none),
  -- 'ident' (an identifier or keyword: begun by a letter, _ or a non-ASCII character, and a $ goes
  -- on with it too) or 'other' (a number or a parameter).
  v_tok text := '';
  v_escape boolean;
  v_econt boolean := false;
  v_i int;
  v_j int;
  v_depth int;
begin
  whole := false;
  -- The skeleton: a comment becomes a space; a string, quoted identifier or dollar-quoted body a
  -- placeholder word. Each turn copies the run up to the next character that may open one, each
  -- non-ASCII character in it as x, an identifier character as the server reads it.
  loop
    v_run := regexp_replace(substring(v_rest from '^[^''"$/-]*'), '[^[:ascii:]]', 'x', 'g');
    v_escape := false;
    if v_run <> '' then
      v_seg := substring(v_run from '[A-Za-z0-9_]*$');
      if v_seg = '' then
        v_tok := '';
      elsif v_seg <> v_run or v_tok = '' then
        -- A token begins: an E that begins one, right before a quote, opens an E'' string.
        v_tok := case when v_seg ~ '^[0-9]' then 'other' else 'ident' end;
        v_escape := v_seg in ('E', 'e');
      end if;
      v_out := v_out || v_run;
      v_rest := substring(v_rest from length(v_run) + 1);
    end if;
    if v_rest = '' then
      whole := true;
      exit;
    end if;
    if v_rest ~~ '--%' then
      v_i := strpos(replace(v_rest, E'\r', E'\n'), E'\n');
      if v_i = 0 then
        -- A line comment that ends the text.
        whole := true;
        exit;
      end if;
      v_rest := substring(v_rest from v_i);
      v_out := v_out || ' ';
      v_tok := '';
    elsif v_rest ~~ '/*%' then
      v_rest := substring(v_rest from 3);
      v_depth := 1;
      while v_depth > 0 loop
        v_i := strpos(v_rest, '/*');
        v_j := strpos(v_rest, '*/');
        exit when v_j = 0;
        if v_i > 0 and v_i < v_j then
          v_depth := v_depth + 1;
          v_rest := substring(v_rest from v_i + 2);
        else
          v_depth := v_depth - 1;
          v_rest := substring(v_rest from v_j + 2);
        end if;
      end loop;
      exit when v_depth > 0;
      v_out := v_out || ' ';
      v_tok := '';
    elsif v_rest ~~ '''%' or v_rest ~~ '"%' then
      v_escape := v_escape or v_econt;
      v_econt := false;
      v_tag := case when v_rest ~~ '"%' then substring(v_rest from '^("(?:[^"]|"")*")')
                    when v_escape then substring(v_rest from '^(''(?:[^''\\]|\\.|'''')*'')')
                    else substring(v_rest from '^(''(?:[^'']|'''')*'')') end;
      exit when v_tag is null;
      v_rest := substring(v_rest from length(v_tag) + 1);
      v_out := v_out || ' _ ';
      v_tok := '';
      if v_escape and v_tag ~~ '''%' then
        -- Whitespace that holds a newline (line comments too), then a quote: the E'' string goes
        -- on, its escapes read still (scan.l's quotecontinue).
        v_run := substring(v_rest from '^((?:[ \t\f]|--[^\n\r]*)*[\n\r](?:[ \t\n\r\f\v]+|--[^\n\r]*[\n\r])*)''');
        if v_run is not null then
          v_rest := substring(v_rest from length(v_run) + 1);
          v_econt := true;
        end if;
      end if;
    elsif v_rest ~~ '$%' then
      -- A dollar quote opens only where no identifier goes on: in a$b$ the $ is part of the name,
      -- and $1 is a parameter.
      v_tag := case when v_tok <> 'ident' then
                 substring(v_rest from '^(\$(?:(?:[A-Za-z_]|[^[:ascii:]])(?:[A-Za-z0-9_]|[^[:ascii:]])*)?\$)') end;
      if v_tag is null then
        v_out := v_out || '$';
        v_rest := substring(v_rest from 2);
        v_tok := case when v_tok = 'ident' then 'ident' else 'other' end;
      else
        v_i := strpos(substring(v_rest from length(v_tag) + 1), v_tag);
        exit when v_i = 0;
        v_rest := substring(v_rest from 2 * length(v_tag) + v_i);
        v_out := v_out || ' _ ';
        v_tok := '';
      end if;
    else
      -- A - or / that opens no comment.
      v_out := v_out || left(v_rest, 1);
      v_rest := substring(v_rest from 2);
      v_tok := '';
    end if;
  end loop;
  skeleton := v_out;
end $$;

-- The first transaction-control command that starts a statement of p_sql, or null (review S2):
-- BEGIN, START TRANSACTION, COMMIT, END, ROLLBACK (but not ROLLBACK TO a savepoint), ABORT, PREPARE
-- TRANSACTION, COMMIT PREPARED or ROLLBACK PREPARED. It reads the text's skeleton
-- (migration_skeleton), and splits it into statements at semicolons outside parentheses and outside
-- the body of a CREATE [OR REPLACE] FUNCTION or PROCEDURE that BEGIN ATOMIC opens and that only an
-- END where one of the body's statements would start closes (CASE ... END, and a column labelled
-- case or end, close nothing). Each statement of such a body is checked too, so a body that ends
-- before this reading ends it hides no command. Only top-level commands matter: one in a DO block or
-- a procedure fails in the step's transaction block ("invalid transaction termination"). Its own
-- literals are read with standard_conforming_strings on, whatever the session's setting.
create function ripresa.migration_tx_control(p_sql text) returns text
language plpgsql immutable
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
declare
  v_out text := (ripresa.migration_skeleton(p_sql)).skeleton;
  v_token text;
  v_prev text := '';
  v_words text[] := '{}';
  v_inner text[] := '{}';
  v_paren int := 0;
  v_body boolean := false;
  v_found text;
begin
  -- The statements: the first words of each, and parentheses, dots and semicolons (a dot is a token,
  -- so the name begin.atomic opens no body).
  foreach v_token in array regexp_split_to_array(lower(regexp_replace(v_out, '([().;])', ' \1 ', 'g')), '[^[:alnum:]_$().;]+') loop
    continue when v_token = '';
    if v_token = ';' and v_paren = 0 then
      -- A statement ends: one of a body's, or one of the text's.
      v_found := ripresa.migration_tx_command(case when v_body then v_inner else v_words end);
      if v_found is not null then
        return v_found;
      end if;
      if v_body then
        v_inner := '{}';
      else
        v_words := '{}';
      end if;
    else
      if v_token = '(' then
        v_paren := v_paren + 1;
      elsif v_token = ')' then
        v_paren := greatest(v_paren - 1, 0);
      elsif v_paren = 0 and v_body and v_token = 'end' and cardinality(v_inner) = 0 then
        -- An END where a statement of the body would start closes the body.
        v_body := false;
      elsif v_paren = 0 and not v_body and v_token = 'atomic' and v_prev = 'begin' and v_words[1] = 'create'
            and (v_words[2] in ('function', 'procedure') or (v_words[2] = 'or' and v_words[3] = 'replace' and v_words[4] in ('function', 'procedure'))) then
        v_body := true;
        v_inner := '{}';
        v_prev := v_token;
        continue;
      end if;
      if v_body and cardinality(v_inner) < 4 then
        v_inner := v_inner || v_token;
      end if;
      if cardinality(v_words) < 4 then
        v_words := v_words || v_token;
      end if;
    end if;
    v_prev := v_token;
  end loop;
  return ripresa.migration_tx_command(case when v_body then v_inner else v_words end);
end $$;

-- Why a nontx step's statement or cleanup isn't one format 1 allows, or null (Astra's E17 B2). Such a
-- text runs outside any transaction and commits on its own, before migrate_done or migrate_cleaned
-- converges the privileges on Ripresa's objects to the role map (migration_converge, 973), so it may
-- only be a command that must run outside a transaction block and can't create or alter a routine, a
-- type or a privilege. Format 1 allows exactly one statement, which is one of
--   CREATE [UNIQUE] INDEX CONCURRENTLY ...
--   DROP INDEX CONCURRENTLY ...
--   REINDEX [(options)] {INDEX | TABLE | SCHEMA | DATABASE} CONCURRENTLY ...
--   ALTER TABLE [IF EXISTS] name DETACH PARTITION name {CONCURRENTLY | FINALIZE}
-- FINALIZE, which completes a DETACH ... CONCURRENTLY that was interrupted, may also run in a
-- transaction; it is allowed as a statement and as a cleanup. A name is a word or up to three joined
-- by dots, a quoted identifier counting as one. The text is read from its skeleton
-- (migration_skeleton): each word in lower case, and every other character but white space, is a
-- token, and a semicolon outside parentheses ends a statement. The first words decide what the
-- server parses: a statement that begins CREATE INDEX CONCURRENTLY is that command and no other,
-- whatever follows, and a semicolon the reading keeps inside parentheses is a syntax error that
-- fails the whole text before any of it runs. Anything else is refused: another command, a text that
-- ends inside a comment or a quote, and one holding more or fewer than one statement. migrate_next
-- hands such a text out only where standard_conforming_strings is on, so the server reads it so too.
create function ripresa.migration_nontx_problem(p_sql text) returns text
language plpgsql immutable
set search_path = pg_catalog, pg_temp
set standard_conforming_strings = on
as $$
declare
  v_skel record;
  v_token text;
  v_tokens text[] := '{}';
  v_first text[];
  v_count int := 0;
  v_paren int := 0;
  v_text text;
  v_name text := '[a-z_][a-z0-9_$]*( \. [a-z_][a-z0-9_$]*){0,2}';
begin
  select * into v_skel from ripresa.migration_skeleton(p_sql) as s;
  if not v_skel.whole then
    return 'it ends inside a comment, a quoted string, a quoted identifier or a dollar-quoted body';
  end if;
  for v_token in
    select m.t[1] from regexp_matches(lower(v_skel.skeleton), '[a-z0-9_$]+|[^a-z0-9_$[:space:]]', 'g') with ordinality as m (t, n)
    order by m.n
  loop
    if v_token = ';' and v_paren = 0 then
      if cardinality(v_tokens) > 0 then
        v_count := v_count + 1;
        v_first := coalesce(v_first, v_tokens);
      end if;
      v_tokens := '{}';
      continue;
    elsif v_token = '(' then
      v_paren := v_paren + 1;
    elsif v_token = ')' then
      v_paren := greatest(v_paren - 1, 0);
    end if;
    v_tokens := v_tokens || v_token;
  end loop;
  if cardinality(v_tokens) > 0 then
    v_count := v_count + 1;
    v_first := coalesce(v_first, v_tokens);
  end if;
  if v_count <> 1 then
    return case v_count when 0 then 'it holds no statement' else format('it holds %s statements', v_count) end;
  end if;
  v_text := array_to_string(v_first, ' ');
  if v_text ~ '^create (unique )?index concurrently( |$)'
     or v_text ~ '^drop index concurrently( |$)'
     or v_text ~ '^reindex (\( [^()]* \) )?(index|table|schema|database) concurrently( |$)'
     or v_text ~ ('^alter table (if exists )?' || v_name || ' detach partition ' || v_name || ' (concurrently|finalize)$') then
    return null;
  end if;
  return format('this one begins %s', upper(array_to_string(v_first[1:2], ' ')));
end $$;

-- What is wrong with a step of a bundle, or null (contract, "The bundle").
create function ripresa.migration_step_problem(p_step jsonb, p_last boolean) returns text
language plpgsql immutable
set search_path = pg_catalog, pg_temp
as $$
declare
  v_kind text := p_step ->> 'kind';
  v_unknown text;
  v_command text;
  v_nontx text := 'a nontx step''s statement and cleanup each commit on their own, before the report that converges '
                  'privileges, so format 1 allows one statement of CREATE [UNIQUE] INDEX CONCURRENTLY, DROP INDEX '
                  'CONCURRENTLY, REINDEX ... CONCURRENTLY, or ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY or FINALIZE';
begin
  if jsonb_typeof(p_step) is distinct from 'object' then
    return 'a step is an object';
  end if;
  select string_agg(k, ', ' order by k) into v_unknown from jsonb_object_keys(p_step) as k
  where k <> all (array['kind', 'statement', 'verify', 'cleanup', 'cleanup_effect', 'cleanup_if', 'message',
                        'locks', 'lock_budget_ms', 'timeout_ms', 'estimate']);
  if v_unknown is not null then
    return format('unknown members %s (bundle format 1)', v_unknown);
  elsif jsonb_typeof(p_step -> 'kind') is distinct from 'string' or v_kind not in ('tx', 'batch', 'check', 'nontx') then
    return 'kind: tx, batch, check or nontx';
  elsif jsonb_typeof(p_step -> 'statement') is distinct from 'string' or btrim(p_step ->> 'statement') = '' then
    return 'statement: SQL text';
  end if;
  -- A tx, batch or check step's statement commits with its report, in the transaction migrate_begin
  -- began (review S2): a command that ends that transaction would commit what ran before it
  -- without the report, or run what follows it outside the step. migrate_begin's backstop fails
  -- an early COMMIT or PREPARE TRANSACTION whatever this misses; a ROLLBACK followed by more
  -- statements only this catches.
  v_command := case when v_kind <> 'nontx' then ripresa.migration_tx_control(p_step ->> 'statement') end;
  if v_command is not null then
    return format('statement: a %s step''s statement commits with its report, in the transaction migrate_begin began, '
                  'so it can''t run %s (a savepoint and ROLLBACK TO it are fine)', v_kind, v_command);
  elsif jsonb_typeof(p_step -> 'locks') is distinct from 'string' or (p_step ->> 'locks') <> all (ripresa.migration_lock_modes()) then
    return 'locks: the strongest lock the step takes on a table the workload uses, as pg_locks names it';
  elsif not ripresa.migration_int_ok(p_step -> 'timeout_ms', 1, 86400000) then
    return 'timeout_ms: an integer from 1 to 86400000';
  elsif not ripresa.migration_int_ok(p_step -> 'lock_budget_ms', 0, 60000)
        or (ripresa.migration_blocks_writes(p_step ->> 'locks') and (p_step ->> 'lock_budget_ms')::int < 1) then
    return 'lock_budget_ms: an integer from 0 to 60000, at least 1 for a lock that blocks writes';
  elsif p_step ? 'verify' and ripresa.migration_condition_problem(p_step -> 'verify') is not null then
    return 'verify: ' || ripresa.migration_condition_problem(p_step -> 'verify');
  elsif p_step ? 'estimate' and ripresa.migration_estimate_problem(p_step -> 'estimate') is not null then
    return ripresa.migration_estimate_problem(p_step -> 'estimate');
  elsif v_kind = 'nontx' and not p_step ? 'verify' then
    return 'a nontx step needs verify: the postcondition that says it is done';
  elsif v_kind = 'nontx' and (jsonb_typeof(p_step -> 'cleanup') is distinct from 'string' or btrim(p_step ->> 'cleanup') = '') then
    return 'a nontx step needs cleanup: the statement that makes an interrupted run safe to resolve';
  elsif v_kind = 'nontx' and (jsonb_typeof(p_step -> 'cleanup_effect') is distinct from 'string'
                              or (p_step ->> 'cleanup_effect') not in ('undoes', 'completes')) then
    return 'a nontx step needs cleanup_effect: undoes (the statement then runs again) or completes';
  elsif v_kind = 'nontx' and p_step ? 'cleanup_if' and ripresa.migration_condition_problem(p_step -> 'cleanup_if') is not null then
    return 'cleanup_if: ' || ripresa.migration_condition_problem(p_step -> 'cleanup_if');
  elsif v_kind = 'nontx' and ripresa.migration_nontx_problem(p_step ->> 'statement') is not null then
    return format('statement: %s; %s', v_nontx, ripresa.migration_nontx_problem(p_step ->> 'statement'));
  elsif v_kind = 'nontx' and ripresa.migration_nontx_problem(p_step ->> 'cleanup') is not null then
    return format('cleanup: %s; %s', v_nontx, ripresa.migration_nontx_problem(p_step ->> 'cleanup'));
  elsif v_kind = 'nontx' and (regexp_match(lower((ripresa.migration_skeleton(p_step ->> 'statement')).skeleton), '[a-z0-9_$]+'))[1] = 'reindex' then
    -- A REINDEX changes nothing a condition reads but an invalid index's validity (REINDEX INDEX
    -- makes it valid; TABLE, SCHEMA and DATABASE skip invalid indexes). Where its indexes are valid,
    -- the step's postcondition holds before it runs, and migrate_next records the step done without
    -- running it, or it holds neither before nor after, and every report fails. As a cleanup it has
    -- a use: REINDEX INDEX completes an index an interrupted CREATE INDEX CONCURRENTLY left invalid.
    -- Every other allowed form changes what its postcondition reads, which so holds only once the
    -- statement ran or its effect was in place already: CREATE INDEX makes relation and index_valid
    -- true, DROP INDEX no_relation and no_index, DETACH ... CONCURRENTLY and FINALIZE detached.
    return 'statement: a REINDEX ... CONCURRENTLY rebuilds indexes that exist, so a postcondition of them holds before it runs '
           'wherever they are valid, and migrate_next would record the step done without running it; format 1 allows it as a '
           'nontx step''s cleanup only';
  elsif v_kind <> 'nontx' and (p_step ? 'cleanup' or p_step ? 'cleanup_effect' or p_step ? 'cleanup_if') then
    return 'cleanup, cleanup_effect and cleanup_if belong to nontx steps';
  elsif p_step ? 'message' and (v_kind <> 'check' or jsonb_typeof(p_step -> 'message') is distinct from 'string') then
    return 'message: a string, on a check step';
  elsif v_kind <> 'tx' and ripresa.migration_blocks_writes(p_step ->> 'locks') then
    -- lock_timeout bounds only the wait for the lock; the workload also waits out the hold, so a
    -- step that blocks writes is a catalog-only change, whose statement, migrate_done and COMMIT
    -- the client sends in one message (review R4). A batch or check needs its row count first.
    return 'locks: a step whose lock blocks writes (ShareLock and stronger) is a tx step, a catalog-only change '
           'whose statement, migrate_done and COMMIT the client sends in one message';
  elsif p_last and (v_kind <> 'tx' or (p_step ->> 'statement') <> 'select ripresa.migration_finish()') then
    return 'the last step of every migration is a tx step running exactly select ripresa.migration_finish()';
  end if;
  return null;
end $$;

-- What is wrong with a migration of a bundle, its checksum aside, or null. p_first: whether it is
-- the bundle's first, the only one that may be a base (adopt, no steps). replaces lists the
-- checksums of the earlier releases of this migration it may replace where one is recorded and
-- can't complete (review R5; migrate_load decides).
create function ripresa.migration_problem(p_migration jsonb, p_first boolean) returns text
language plpgsql immutable
set search_path = pg_catalog, pg_temp
as $$
declare
  v_unknown text;
  v_count int;
  i int;
begin
  select string_agg(k, ', ' order by k) into v_unknown from jsonb_object_keys(p_migration) as k
  where k <> all (array['version', 'name', 'checksum', 'adopt', 'replaces', 'steps']);
  if v_unknown is not null then
    return format('unknown members %s (bundle format 1)', v_unknown);
  elsif jsonb_typeof(p_migration -> 'name') is distinct from 'string' or octet_length(p_migration ->> 'name') not between 1 and 200 then
    return 'name: a string of 1 to 200 bytes';
  elsif jsonb_typeof(p_migration -> 'steps') is distinct from 'array' then
    return 'steps: an array';
  elsif p_migration ? 'replaces'
        and (jsonb_typeof(p_migration -> 'replaces') is distinct from 'array'
             or jsonb_array_length(p_migration -> 'replaces') not between 1 and 100
             or exists (select 1 from jsonb_array_elements(p_migration -> 'replaces') as r
                        where jsonb_typeof(r) is distinct from 'string' or (r #>> '{}') !~ '^[0-9a-f]{64}$')) then
    return 'replaces: the checksums of 1 to 100 earlier releases of this migration, 64 hex digits each';
  elsif p_migration ? 'replaces' and p_migration ? 'adopt' then
    return 'replaces: not on a base, which a database always records applied';
  end if;
  v_count := jsonb_array_length(p_migration -> 'steps');
  if p_migration ? 'adopt' then
    if not p_first or v_count > 0 then
      return 'adopt: only on the bundle''s first migration, a base with no steps';
    elsif jsonb_typeof(p_migration -> 'adopt') is distinct from 'object'
          or exists (select 1 from jsonb_object_keys(p_migration -> 'adopt') as k where k <> all (array['protocol', 'requires']))
          or not ripresa.migration_int_ok(p_migration -> 'adopt' -> 'protocol', 1, 1000)
          or jsonb_typeof(p_migration -> 'adopt' -> 'requires') is distinct from 'array' then
      return 'adopt: {"protocol": the installation''s protocol, "requires": [conditions]}';
    end if;
    return (select 'adopt.requires: ' || ripresa.migration_condition_problem(c.value)
            from jsonb_array_elements(p_migration -> 'adopt' -> 'requires') as c
            where ripresa.migration_condition_problem(c.value) is not null limit 1);
  elsif v_count not between 1 and 1000 then
    return 'steps: 1 to 1000 steps, unless the migration is a base (adopt)';
  end if;
  for i in 0 .. v_count - 1 loop
    if ripresa.migration_step_problem(p_migration -> 'steps' -> i, i = v_count - 1) is not null then
      return format('step %s: %s', i + 1, ripresa.migration_step_problem(p_migration -> 'steps' -> i, i = v_count - 1));
    end if;
  end loop;
  return null;
end $$;

-- Refuses (22023) a bundle that isn't {"format": 1, "migrations": [...]}.
create function ripresa.migration_bundle_check(p_bundle jsonb) returns void
language plpgsql immutable
set search_path = pg_catalog, pg_temp
as $$
begin
  if jsonb_typeof(p_bundle) is distinct from 'object'
     or exists (select 1 from jsonb_object_keys(p_bundle) as k where k <> all (array['format', 'migrations'])) then
    raise exception using errcode = '22023', message = 'migrations: a bundle is {"format": 1, "migrations": [...]}';
  elsif (p_bundle -> 'format') is distinct from '1'::jsonb then
    raise exception using errcode = '22023', message = format(
      'migrations: bundle format %s; this engine reads format 1: migrate with a client of this engine''s release or later',
      coalesce(p_bundle ->> 'format', 'missing'));
  elsif jsonb_typeof(p_bundle -> 'migrations') is distinct from 'array' or jsonb_array_length(p_bundle -> 'migrations') = 0 then
    raise exception using errcode = '22023', message = 'migrations: a bundle''s migrations are a non-empty array';
  end if;
end $$;

-- Refuses (22023) a bundle's migration whose checksum is missing or isn't its content's (a damaged
-- bundle: the checksum is mandatory in format 1, review F11), or whose content isn't format 1's.
-- p_first: whether it is the bundle's first; p_previous: the version before it, or null.
create function ripresa.migration_check(p_migration jsonb, p_first boolean, p_previous int) returns void
language plpgsql immutable
set search_path = pg_catalog, pg_temp
as $$
declare
  v_sum text;
  v_problem text;
begin
  -- A format-1 bundle starts at version 1 (Astra's E17 B3): a base numbered 9 would be adopted as
  -- version 9 with no migration 1 to 8, and a bundle without its base would load on a current
  -- install without its base's checksum being compared. A starting base (a squashed bundle) needs a
  -- later format.
  if jsonb_typeof(p_migration) is distinct from 'object' or not ripresa.migration_int_ok(p_migration -> 'version', 1, 1000000)
     or (p_previous is null and (p_migration ->> 'version')::int <> 1)
     or (p_previous is not null and (p_migration ->> 'version')::int <> p_previous + 1) then
    raise exception using errcode = '22023', message = case
      when p_previous is null then format(
        'migrations: the bundle''s first migration: an object whose version is 1, not %s: a bundle of format 1 holds every '
        'migration from its base, version 1', coalesce(p_migration ->> 'version', 'missing'))
      else format('migrations: the migration after version %s: an object whose version is %s', p_previous, p_previous + 1) end;
  elsif jsonb_typeof(p_migration -> 'checksum') is distinct from 'string' or (p_migration ->> 'checksum') !~ '^[0-9a-f]{64}$' then
    raise exception using errcode = '22023', message = format(
      'migration %s: checksum: the SHA-256 its release computed, 64 hex digits; every migration of format 1 has one',
      p_migration ->> 'version');
  end if;
  v_sum := ripresa.migration_checksum(p_migration);
  if (p_migration ->> 'checksum') <> v_sum then
    raise exception using errcode = '22023', message = format(
      'migration %s: the bundle says checksum %s, its content hashes to %s: the bundle is damaged',
      p_migration ->> 'version', p_migration ->> 'checksum', v_sum);
  end if;
  v_problem := ripresa.migration_problem(p_migration, p_first);
  if v_problem is not null then
    raise exception using errcode = '22023', message = format('migration %s: %s', p_migration ->> 'version', v_problem);
  end if;
end $$;

-- Records an install from before E17 as the bundle's base migration, applied, without running
-- anything: on a database with no migration recorded, whose installation is the one the base
-- describes (review F11): the installation record's protocol, protocol_range()'s maximum and
-- every condition of adopt.requires. Returns adopted; not needed when the bundle's first migration
-- isn't a base, or when the database already records a migration (migrate_load then checks the
-- checksums). It takes the whole bundle, like migrate_load, so a client never parses it.
create function ripresa.migrate_adopt(p_bundle jsonb) returns text
language plpgsql volatile
set search_path = pg_catalog, pg_temp
as $$
declare
  p_migration jsonb := p_bundle -> 'migrations' -> 0;
  v_protocol int;
  v_count int;
  v_max int;
  v_failed jsonb;
begin
  perform ripresa.migration_level_check('migrate_adopt');
  perform ripresa.migration_owner_check();
  perform ripresa.migration_lock_check();
  perform ripresa.migration_bundle_check(p_bundle);
  -- The first migration is checked whatever it is, so a bundle that doesn't start at version 1 is
  -- refused here too, before anything is recorded (Astra's E17 B3).
  perform ripresa.migration_check(p_migration, true, null);
  if not (p_migration ? 'adopt') then
    return 'not needed';
  end if;
  if exists (select 1 from ripresa.migrations) then
    return 'not needed';
  end if;
  select count(*), min(i.protocol) into v_count, v_protocol from ripresa.installation as i;
  v_max := (select r.max from ripresa_v1.protocol_range() as r);
  if v_count <> 1 then
    raise exception using errcode = '55000', message = 'migrate_adopt: no installation record: nothing to adopt';
  elsif v_protocol <> (p_migration -> 'adopt' ->> 'protocol')::int or v_max <> v_protocol then
    raise exception using errcode = '55000', message = format(
      'migrate_adopt: migration %s adopts an install of protocol %s; this one was installed with protocol %s and speaks up to %s',
      p_migration ->> 'version', p_migration -> 'adopt' ->> 'protocol', v_protocol, v_max);
  end if;
  v_failed := (select c.value from jsonb_array_elements(p_migration -> 'adopt' -> 'requires') as c
               where not ripresa.migration_condition_holds(c.value) limit 1);
  if v_failed is not null then
    raise exception using errcode = '55000', message = format(
      'migrate_adopt: this install isn''t the one migration %s describes: %s doesn''t hold', p_migration ->> 'version', v_failed);
  end if;
  insert into ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at, applied_at)
  values ((p_migration ->> 'version')::int, p_migration ->> 'name', p_migration ->> 'checksum', 0, 'adopt',
          clock_timestamp(), clock_timestamp());
  perform ripresa.migration_record_audit('migrate_adopt', jsonb_build_object(
    'version', (p_migration ->> 'version')::int, 'name', p_migration ->> 'name', 'checksum', p_migration ->> 'checksum',
    'protocol', v_protocol));
  return 'adopted';
end $$;
