--
-- PostgreSQL database dump
--

\restrict YT9WfgiIr1ComXNgNfHMghQoPyIyeg99jcgRA861EX83RHwtGv0LunMXUWwKxsb

-- Dumped from database version 16.15
-- Dumped by pg_dump version 16.15

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: pgtask; Type: SCHEMA; Schema: -; Owner: ripresa
--

CREATE SCHEMA pgtask;


ALTER SCHEMA pgtask OWNER TO ripresa;

--
-- Name: admin_cancel_task(uuid, text); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.admin_cancel_task(p_task_id uuid, p_actor text) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    changed boolean;
BEGIN
    IF p_actor IS NULL OR p_actor = '' OR octet_length(p_actor) > 255 THEN
        RAISE EXCEPTION 'invalid administrator actor' USING ERRCODE = '22023';
    END IF;
    SELECT EXISTS(SELECT 1 FROM pgtask.cancel_task(p_task_id)) INTO changed;
    IF changed THEN
        INSERT INTO pgtask.administrator_audit (actor, action, task_id)
        VALUES (p_actor, 'task.cancel', p_task_id);
    END IF;
    RETURN changed;
END;
$$;


ALTER FUNCTION pgtask.admin_cancel_task(p_task_id uuid, p_actor text) OWNER TO ripresa;

--
-- Name: admin_retry_task(uuid, text); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.admin_retry_task(p_task_id uuid, p_actor text) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    task_queue text;
BEGIN
    IF p_actor IS NULL OR p_actor = '' OR octet_length(p_actor) > 255 THEN
        RAISE EXCEPTION 'invalid administrator actor' USING ERRCODE = '22023';
    END IF;
    UPDATE pgtask.tasks
    SET state = 'pending',
        run_at = statement_timestamp(),
        max_attempts = GREATEST(max_attempts, COALESCE(failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1),
        lease_token = NULL,
        lease_owner = NULL,
        lease_expires_at = NULL,
        cancel_requested_at = NULL,
        completed_at = NULL,
        result = NULL,
        error = NULL,
        updated_at = statement_timestamp()
    WHERE id = p_task_id AND state IN ('failed', 'cancelled')
    RETURNING queue_name INTO task_queue;
    IF task_queue IS NULL THEN
        RETURN false;
    END IF;
    INSERT INTO pgtask.administrator_audit (actor, action, task_id)
    VALUES (p_actor, 'task.retry', p_task_id);
    RETURN true;
END;
$$;


ALTER FUNCTION pgtask.admin_retry_task(p_task_id uuid, p_actor text) OWNER TO ripresa;

--
-- Name: admin_set_schedule_paused(uuid, boolean, text); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.admin_set_schedule_paused(p_schedule_id uuid, p_paused boolean, p_actor text) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    changed boolean;
BEGIN
    IF p_actor IS NULL OR p_actor = '' OR octet_length(p_actor) > 255 THEN
        RAISE EXCEPTION 'invalid administrator actor' USING ERRCODE = '22023';
    END IF;
    SELECT EXISTS(SELECT 1 FROM pgtask.set_schedule_paused(p_schedule_id, p_paused)) INTO changed;
    IF changed THEN
        INSERT INTO pgtask.administrator_audit (actor, action, schedule_id)
        VALUES (p_actor, CASE WHEN p_paused THEN 'schedule.pause' ELSE 'schedule.resume' END, p_schedule_id);
    END IF;
    RETURN changed;
END;
$$;


ALTER FUNCTION pgtask.admin_set_schedule_paused(p_schedule_id uuid, p_paused boolean, p_actor text) OWNER TO ripresa;

--
-- Name: cancel_owned_children(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.cancel_owned_children() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    WITH cancelled AS (
        UPDATE pgtask.tasks
        SET state = 'cancelled',
            cancel_requested_at = statement_timestamp(),
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            completed_at = statement_timestamp(),
            updated_at = statement_timestamp(),
            error = jsonb_build_object('type', 'parent_finished', 'parent_task_id', NEW.id, 'parent_state', NEW.state)
        WHERE parent_task_id = NEW.id AND state IN ('pending', 'running', 'waiting')
        RETURNING id, attempt
    )
    UPDATE pgtask.attempts
    SET state = 'cancelled',
        finished_at = statement_timestamp(),
        error = jsonb_build_object('type', 'parent_finished', 'parent_task_id', NEW.id, 'parent_state', NEW.state)
    FROM cancelled
    WHERE attempts.task_id = cancelled.id
        AND attempts.attempt = cancelled.attempt
        AND attempts.state = 'running';
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.cancel_owned_children() OWNER TO ripresa;

--
-- Name: cancel_task(uuid); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.cancel_task(p_task_id uuid) RETURNS TABLE(queue_name text, task_name text)
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH cancelled AS (
        UPDATE pgtask.tasks
        SET state = 'cancelled',
            cancel_requested_at = statement_timestamp(),
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            completed_at = statement_timestamp(),
            updated_at = statement_timestamp(),
            error = jsonb_build_object('type', 'cancelled')
        WHERE id = p_task_id AND state IN ('pending', 'running', 'waiting')
        RETURNING id, queue_name, task_name, attempt
    ),
    cancelled_attempt AS (
        UPDATE pgtask.attempts AS attempts
        SET state = 'cancelled',
            finished_at = statement_timestamp(),
            error = jsonb_build_object('type', 'cancelled')
        FROM cancelled
        WHERE attempts.task_id = cancelled.id
            AND attempts.attempt = cancelled.attempt
            AND attempts.state = 'running'
    )
    SELECT cancelled.queue_name, cancelled.task_name FROM cancelled;
$$;


ALTER FUNCTION pgtask.cancel_task(p_task_id uuid) OWNER TO ripresa;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: tasks; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.tasks (
    id uuid NOT NULL,
    queue_name text NOT NULL,
    task_name text NOT NULL,
    handler_version integer NOT NULL,
    payload jsonb NOT NULL,
    headers jsonb DEFAULT '{}'::jsonb NOT NULL,
    state text DEFAULT 'pending'::text NOT NULL,
    priority smallint DEFAULT 0 NOT NULL,
    run_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    attempt integer DEFAULT 0 NOT NULL,
    max_attempts integer DEFAULT 5 NOT NULL,
    lease_token uuid,
    lease_owner uuid,
    lease_expires_at timestamp with time zone,
    cancel_requested_at timestamp with time zone,
    idempotency_key text,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    updated_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    completed_at timestamp with time zone,
    result jsonb,
    error jsonb,
    schedule_id uuid,
    scheduled_for timestamp with time zone,
    parent_task_id uuid,
    retry_kind text,
    retry_base_delay_milliseconds bigint,
    retry_factor integer,
    retry_max_delay_milliseconds bigint,
    failed_attempts integer DEFAULT 0,
    CONSTRAINT tasks_attempt_check CHECK ((attempt >= 0)),
    CONSTRAINT tasks_check CHECK ((((state = 'running'::text) AND (lease_token IS NOT NULL) AND (lease_owner IS NOT NULL) AND (lease_expires_at IS NOT NULL)) OR (state <> 'running'::text))),
    CONSTRAINT tasks_check1 CHECK (((failed_attempts IS NULL) OR ((failed_attempts >= 0) AND (failed_attempts <= attempt)))),
    CONSTRAINT tasks_error_size_check CHECK (((error IS NULL) OR (octet_length((error)::text) <= 262144))),
    CONSTRAINT tasks_handler_version_check CHECK ((handler_version > 0)),
    CONSTRAINT tasks_headers_check CHECK ((jsonb_typeof(headers) = 'object'::text)),
    CONSTRAINT tasks_headers_size_check CHECK ((octet_length((headers)::text) <= 65536)),
    CONSTRAINT tasks_max_attempts_check CHECK ((max_attempts > 0)),
    CONSTRAINT tasks_parent_check CHECK (((parent_task_id IS NULL) OR (parent_task_id <> id))),
    CONSTRAINT tasks_payload_size_check CHECK ((octet_length((payload)::text) <= 1048576)),
    CONSTRAINT tasks_result_size_check CHECK (((result IS NULL) OR (octet_length((result)::text) <= 1048576))),
    CONSTRAINT tasks_retry_policy_check CHECK ((((retry_kind IS NULL) AND (retry_base_delay_milliseconds IS NULL) AND (retry_factor IS NULL) AND (retry_max_delay_milliseconds IS NULL)) OR ((retry_kind = 'never'::text) AND (retry_base_delay_milliseconds IS NULL) AND (retry_factor IS NULL) AND (retry_max_delay_milliseconds IS NULL)) OR ((retry_kind = 'fixed'::text) AND (retry_base_delay_milliseconds >= 0) AND (retry_factor IS NULL) AND (retry_max_delay_milliseconds IS NULL)) OR ((retry_kind = 'exponential'::text) AND (retry_base_delay_milliseconds >= 0) AND (retry_factor > 0) AND (retry_max_delay_milliseconds >= retry_base_delay_milliseconds)))),
    CONSTRAINT tasks_schedule_occurrence_check CHECK ((((schedule_id IS NULL) AND (scheduled_for IS NULL)) OR ((schedule_id IS NOT NULL) AND (scheduled_for IS NOT NULL)))),
    CONSTRAINT tasks_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'running'::text, 'waiting'::text, 'succeeded'::text, 'failed'::text, 'cancelled'::text])))
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='1000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='1000');


ALTER TABLE pgtask.tasks OWNER TO ripresa;

--
-- Name: claim(text, uuid, text[], integer[], integer, bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.claim(p_queue_name text, p_worker_id uuid, p_task_names text[], p_handler_versions integer[], p_limit integer, p_lease_milliseconds bigint) RETURNS SETOF pgtask.tasks
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH queue_config AS MATERIALIZED (
        SELECT queues.starvation_timeout_seconds
        FROM pgtask.queues
        WHERE queues.name = p_queue_name AND queues.paused_at IS NULL
    ),
    starved AS MATERIALIZED (
        SELECT
            tasks.id,
            handler_policies.retry_kind,
            handler_policies.retry_base_delay_milliseconds,
            handler_policies.retry_factor,
            handler_policies.retry_max_delay_milliseconds,
            0 AS claim_order
        FROM pgtask.tasks
        CROSS JOIN queue_config
        LEFT JOIN pgtask.handler_policies
            ON handler_policies.queue_name = tasks.queue_name
            AND handler_policies.task_name = tasks.task_name
            AND handler_policies.handler_version = tasks.handler_version
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'pending'
            AND tasks.run_at <= statement_timestamp()
                - (queue_config.starvation_timeout_seconds * interval '1 second')
            AND COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) < tasks.max_attempts
            AND EXISTS (
                SELECT 1
                FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
                WHERE handlers.task_name = tasks.task_name
                    AND handlers.handler_version = tasks.handler_version
            )
        ORDER BY tasks.run_at, tasks.id
        FOR NO KEY UPDATE OF tasks SKIP LOCKED
        LIMIT CASE WHEN p_limit > 0 THEN 1 ELSE 0 END
    ),
    priority_candidates AS MATERIALIZED (
        SELECT
            tasks.id,
            handler_policies.retry_kind,
            handler_policies.retry_base_delay_milliseconds,
            handler_policies.retry_factor,
            handler_policies.retry_max_delay_milliseconds,
            1 AS claim_order
        FROM pgtask.tasks
        CROSS JOIN queue_config
        LEFT JOIN pgtask.handler_policies
            ON handler_policies.queue_name = tasks.queue_name
            AND handler_policies.task_name = tasks.task_name
            AND handler_policies.handler_version = tasks.handler_version
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'pending'
            AND tasks.run_at <= statement_timestamp()
            AND COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) < tasks.max_attempts
            AND NOT EXISTS (SELECT 1 FROM starved WHERE starved.id = tasks.id)
            AND EXISTS (
                SELECT 1
                FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
                WHERE handlers.task_name = tasks.task_name
                    AND handlers.handler_version = tasks.handler_version
            )
        ORDER BY tasks.priority DESC, tasks.run_at, tasks.id
        FOR NO KEY UPDATE OF tasks SKIP LOCKED
        LIMIT GREATEST(p_limit - (SELECT count(*)::integer FROM starved), 0)
    ),
    candidates AS MATERIALIZED (
        SELECT * FROM starved
        UNION ALL
        SELECT * FROM priority_candidates
    ),
    claimed AS (
        UPDATE pgtask.tasks AS tasks
        SET state = 'running', failed_attempts = COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))),
            attempt = tasks.attempt + 1,
            lease_token = gen_random_uuid(),
            lease_owner = p_worker_id,
            lease_expires_at = statement_timestamp() + (p_lease_milliseconds * interval '1 millisecond'),
            updated_at = statement_timestamp(),
            retry_kind = COALESCE(tasks.retry_kind, candidates.retry_kind),
            retry_base_delay_milliseconds = COALESCE(
                tasks.retry_base_delay_milliseconds,
                candidates.retry_base_delay_milliseconds
            ),
            retry_factor = COALESCE(tasks.retry_factor, candidates.retry_factor),
            retry_max_delay_milliseconds = COALESCE(
                tasks.retry_max_delay_milliseconds,
                candidates.retry_max_delay_milliseconds
            )
        FROM candidates
        WHERE tasks.id = candidates.id
        RETURNING tasks.*
    ),
    inserted_attempts AS (
        INSERT INTO pgtask.attempts (task_id, attempt, lease_token, worker_id)
        SELECT id, attempt, lease_token, lease_owner
        FROM claimed
    )
    SELECT claimed.*
    FROM claimed
    JOIN candidates ON candidates.id = claimed.id
    ORDER BY candidates.claim_order, claimed.priority DESC, claimed.run_at, claimed.id;
$$;


ALTER FUNCTION pgtask.claim(p_queue_name text, p_worker_id uuid, p_task_names text[], p_handler_versions integer[], p_limit integer, p_lease_milliseconds bigint) OWNER TO ripresa;

--
-- Name: schedules; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.schedules (
    id uuid NOT NULL,
    name text NOT NULL,
    kind text NOT NULL,
    interval_milliseconds bigint,
    cron_expression text,
    misfire_policy text NOT NULL,
    catch_up_limit integer,
    queue_name text NOT NULL,
    task_name text NOT NULL,
    handler_version integer NOT NULL,
    payload jsonb NOT NULL,
    headers jsonb DEFAULT '{}'::jsonb NOT NULL,
    priority smallint DEFAULT 0 NOT NULL,
    max_attempts integer DEFAULT 5 NOT NULL,
    next_run_at timestamp with time zone NOT NULL,
    paused_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    updated_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    CONSTRAINT schedules_catch_up_limit_check CHECK (((catch_up_limit > 0) AND (catch_up_limit <= 65535))),
    CONSTRAINT schedules_check CHECK ((((kind = 'interval'::text) AND (interval_milliseconds IS NOT NULL) AND (cron_expression IS NULL)) OR ((kind = 'cron'::text) AND (interval_milliseconds IS NULL) AND (cron_expression IS NOT NULL)))),
    CONSTRAINT schedules_check1 CHECK ((((misfire_policy = 'catch_up'::text) AND (catch_up_limit IS NOT NULL)) OR ((misfire_policy <> 'catch_up'::text) AND (catch_up_limit IS NULL)))),
    CONSTRAINT schedules_handler_version_check CHECK ((handler_version > 0)),
    CONSTRAINT schedules_headers_check CHECK (((jsonb_typeof(headers) = 'object'::text) AND (octet_length((headers)::text) <= 65536))),
    CONSTRAINT schedules_interval_milliseconds_check CHECK ((interval_milliseconds > 0)),
    CONSTRAINT schedules_kind_check CHECK ((kind = ANY (ARRAY['interval'::text, 'cron'::text]))),
    CONSTRAINT schedules_max_attempts_check CHECK ((max_attempts > 0)),
    CONSTRAINT schedules_misfire_policy_check CHECK ((misfire_policy = ANY (ARRAY['skip'::text, 'latest'::text, 'catch_up'::text]))),
    CONSTRAINT schedules_name_check CHECK (((name <> ''::text) AND (octet_length(name) <= 255) AND (name ~ '^[A-Za-z0-9._:-]+$'::text))),
    CONSTRAINT schedules_payload_check CHECK ((octet_length((payload)::text) <= 1048576)),
    CONSTRAINT schedules_task_name_check CHECK (((task_name <> ''::text) AND (octet_length(task_name) <= 255) AND (task_name ~ '^[A-Za-z0-9._:-]+$'::text)))
);


ALTER TABLE pgtask.schedules OWNER TO ripresa;

--
-- Name: claim_due_schedules(integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.claim_due_schedules(p_limit integer) RETURNS SETOF pgtask.schedules
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT *
    FROM pgtask.schedules
    WHERE paused_at IS NULL AND next_run_at <= statement_timestamp()
    ORDER BY next_run_at, id
    FOR NO KEY UPDATE SKIP LOCKED
    LIMIT p_limit;
$$;


ALTER FUNCTION pgtask.claim_due_schedules(p_limit integer) OWNER TO ripresa;

--
-- Name: checkpoints; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.checkpoints (
    task_id uuid NOT NULL,
    handler_version integer NOT NULL,
    step_name text NOT NULL,
    occurrence integer NOT NULL,
    value jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    CONSTRAINT checkpoints_handler_version_check CHECK ((handler_version > 0)),
    CONSTRAINT checkpoints_occurrence_check CHECK ((occurrence >= 0)),
    CONSTRAINT checkpoints_step_name_check CHECK (((step_name <> ''::text) AND (octet_length(step_name) <= 255) AND (step_name ~ '^[A-Za-z0-9._:-]+$'::text))),
    CONSTRAINT checkpoints_value_check CHECK ((octet_length((value)::text) <= 1048576))
);


ALTER TABLE pgtask.checkpoints OWNER TO ripresa;

--
-- Name: commit_checkpoint(uuid, integer, uuid, text, integer, jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.commit_checkpoint(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_value jsonb) RETURNS SETOF pgtask.checkpoints
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH active AS (
        SELECT id, handler_version
        FROM pgtask.tasks
        WHERE id = p_task_id
            AND state = 'running'
            AND attempt = p_attempt
            AND lease_token = p_lease_token
    )
    INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
    SELECT id, handler_version, p_step_name, p_occurrence, p_value
    FROM active
    ON CONFLICT (task_id, handler_version, step_name, occurrence)
    DO UPDATE SET value = checkpoints.value
    RETURNING checkpoints.*;
$$;


ALTER FUNCTION pgtask.commit_checkpoint(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_value jsonb) OWNER TO ripresa;

--
-- Name: complete_task(uuid, integer, uuid, jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.complete_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_result jsonb) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH completed AS (
        UPDATE pgtask.tasks
        SET state = 'succeeded',
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            completed_at = statement_timestamp(),
            updated_at = statement_timestamp(),
            result = p_result,
            error = NULL
        WHERE id = p_task_id AND state = 'running' AND attempt = p_attempt AND lease_token = p_lease_token
        RETURNING id, attempt
    ),
    completed_attempt AS (
        UPDATE pgtask.attempts AS attempts
        SET state = 'succeeded', finished_at = statement_timestamp(), error = NULL
        FROM completed
        WHERE attempts.task_id = completed.id AND attempts.attempt = completed.attempt
    )
    SELECT EXISTS(SELECT 1 FROM completed);
$$;


ALTER FUNCTION pgtask.complete_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_result jsonb) OWNER TO ripresa;

--
-- Name: complete_tasks(jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.complete_tasks(p_completions jsonb) RETURNS TABLE(request_index bigint, completed boolean)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF p_completions IS NULL OR jsonb_typeof(p_completions) <> 'array' THEN
        RAISE EXCEPTION 'completions must be a JSON array' USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM jsonb_array_elements(p_completions) AS items(completion)
        GROUP BY completion->>'task_id'
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'completions contain duplicate task IDs' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    WITH requested AS (
        SELECT
            items.ordinality - 1 AS request_index,
            (items.completion->>'task_id')::uuid AS task_id,
            (items.completion->>'attempt')::integer AS attempt,
            (items.completion->>'lease_token')::uuid AS lease_token,
            CASE
                WHEN (items.completion->>'has_result')::boolean THEN items.completion->'result'
                ELSE NULL
            END AS result
        FROM jsonb_array_elements(p_completions) WITH ORDINALITY AS items(completion, ordinality)
    ),
    completed_tasks AS (
        UPDATE pgtask.tasks
        SET state = 'succeeded',
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            completed_at = statement_timestamp(),
            updated_at = statement_timestamp(),
            result = requested.result,
            error = NULL
        FROM requested
        WHERE tasks.id = requested.task_id
            AND tasks.state = 'running'
            AND tasks.attempt = requested.attempt
            AND tasks.lease_token = requested.lease_token
        RETURNING requested.request_index, tasks.id, tasks.attempt
    ),
    completed_attempts AS (
        UPDATE pgtask.attempts
        SET state = 'succeeded', finished_at = statement_timestamp(), error = NULL
        FROM completed_tasks
        WHERE attempts.task_id = completed_tasks.id AND attempts.attempt = completed_tasks.attempt
    )
    SELECT requested.request_index, completed_tasks.id IS NOT NULL
    FROM requested
    LEFT JOIN completed_tasks USING (request_index)
    ORDER BY requested.request_index;
END;
$$;


ALTER FUNCTION pgtask.complete_tasks(p_completions jsonb) OWNER TO ripresa;

--
-- Name: configure_grants(regrole, regrole, regrole, regrole, regrole); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.configure_grants(p_owner regrole, p_producer regrole, p_worker regrole, p_observer regrole, p_administrator regrole) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    target regrole;
    readable constant text = 'pgtask.queue_overview, pgtask.task_view, pgtask.attempt_view, pgtask.worker_view, '
        'pgtask.worker_capability_view, pgtask.checkpoint_view, pgtask.schedule_view, '
        'pgtask.schedule_occurrence_view, pgtask.signal_view, pgtask.wait_view, pgtask.result_wait_view, '
        'pgtask.administrator_audit_view, pgtask.handler_policy_view';
BEGIN
    FOREACH target IN ARRAY ARRAY[p_owner, p_producer, p_worker, p_observer, p_administrator]
    LOOP
        EXECUTE format('GRANT USAGE ON SCHEMA pgtask TO %s', target);
        EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.storage_protocol_range() TO %s', target);
    END LOOP;

    EXECUTE format('GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA pgtask TO %s', p_owner);
    EXECUTE format('GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgtask TO %s', p_owner);

    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb) TO %s',
        p_producer
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.enqueue_many(jsonb) TO %s', p_producer);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.emit_signal(uuid, text, integer, jsonb) TO %s', p_producer);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.task_result(uuid) TO %s', p_producer);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.result_channel(uuid) TO %s', p_producer);

    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.claim(text, uuid, text[], integer[], integer, bigint) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.renew_leases(uuid[], integer[], uuid[], bigint) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.release_tasks(uuid[], integer[], uuid[]) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.complete_task(uuid, integer, uuid, jsonb) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.complete_tasks(jsonb) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.fail_task(uuid, integer, uuid, jsonb, bigint) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.fail_tasks(jsonb) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.recover_expired(text, integer) TO %s', p_worker);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.register_worker(uuid, text, text, text[], integer[], text[], bigint[], integer[], bigint[], bigint) TO %s',
        p_worker
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.heartbeat_worker(uuid, bigint, boolean) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.sample_queue_demand(text, bigint) TO %s', p_worker);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.commit_checkpoint(uuid, integer, uuid, text, integer, jsonb) TO %s',
        p_worker
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.get_task(uuid) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.get_checkpoint(uuid, integer, text, integer) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.claim_due_schedules(integer) TO %s', p_worker);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.materialize_schedule(uuid, timestamptz, timestamptz[], timestamptz) TO %s',
        p_worker
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.next_schedule_delay_milliseconds() TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.next_task_delay_milliseconds(text, text[], integer[]) TO %s', p_worker);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.suspend_task(uuid, integer, uuid, text, integer, timestamptz, bigint) TO %s',
        p_worker
    );
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.wait_for_signal(uuid, integer, uuid, text, integer, text, integer, bigint) TO %s',
        p_worker
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.recover_wait_timeouts(integer) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.next_wait_delay_milliseconds() TO %s', p_worker);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.wait_for_result(uuid, integer, uuid, text, integer, uuid, bigint) TO %s',
        p_worker
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.recover_result_wait_timeouts(integer) TO %s', p_worker);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb) TO %s',
        p_worker
    );
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.put_schedule(uuid, text, text, bigint, text, text, integer, text, text, integer, jsonb, jsonb, smallint, integer, timestamptz) TO %s',
        p_worker
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.delete_expired_terminal(text, integer) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.delete_expired_workers(bigint, integer) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.delete_expired_idempotency_keys(text, integer) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.queue_demand(text, text[], integer[]) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.live_worker_count(text) TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.live_worker_count(text) TO %s', p_observer);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.live_worker_count(text) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.storage_protocol_version() TO %s', p_worker);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.ready_channel(text) TO %s', p_worker);

    EXECUTE format('GRANT SELECT ON %s TO %s', readable, p_observer);

    EXECUTE format('GRANT SELECT ON %s TO %s', readable, p_administrator);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.put_queue(text, bigint, bigint, bigint, bigint) TO %s',
        p_administrator
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.set_queue_paused(text, boolean) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.cancel_task(uuid) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.delete_expired_terminal(text, integer) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.delete_expired_workers(bigint, integer) TO %s', p_administrator);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.delete_expired_idempotency_keys(text, integer) TO %s',
        p_administrator
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.get_task(uuid) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.get_checkpoint(uuid, integer, text, integer) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.task_result(uuid) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.result_channel(uuid) TO %s', p_administrator);
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION pgtask.put_schedule(uuid, text, text, bigint, text, text, integer, text, text, integer, jsonb, jsonb, smallint, integer, timestamptz) TO %s',
        p_administrator
    );
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.get_schedule(uuid) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.set_schedule_paused(uuid, boolean) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.delete_schedule(uuid) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.admin_cancel_task(uuid, text) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.admin_retry_task(uuid, text) TO %s', p_administrator);
    EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.admin_set_schedule_paused(uuid, boolean, text) TO %s', p_administrator);
END;
$$;


ALTER FUNCTION pgtask.configure_grants(p_owner regrole, p_producer regrole, p_worker regrole, p_observer regrole, p_administrator regrole) OWNER TO ripresa;

--
-- Name: delete_expired_idempotency_keys(text, integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.delete_expired_idempotency_keys(p_queue_name text, p_limit integer) RETURNS bigint
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH candidates AS (
        SELECT idempotency_keys.ctid AS tuple_id
        FROM pgtask.idempotency_keys
        WHERE idempotency_keys.queue_name = p_queue_name
            AND idempotency_keys.expires_at <= statement_timestamp()
        ORDER BY idempotency_keys.expires_at, idempotency_keys.idempotency_key
        FOR UPDATE SKIP LOCKED
        LIMIT p_limit
    ),
    deleted AS (
        DELETE FROM pgtask.idempotency_keys
        WHERE idempotency_keys.ctid = ANY (ARRAY(SELECT candidates.tuple_id FROM candidates))
        RETURNING idempotency_keys.idempotency_key
    )
    SELECT count(*) FROM deleted;
$$;


ALTER FUNCTION pgtask.delete_expired_idempotency_keys(p_queue_name text, p_limit integer) OWNER TO ripresa;

--
-- Name: delete_expired_terminal(text, integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.delete_expired_terminal(p_queue_name text, p_limit integer) RETURNS bigint
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH candidates AS (
        SELECT tasks.ctid AS tuple_id
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state IN ('succeeded', 'failed', 'cancelled')
            -- A scalar cutoff, not a join filter, so it bounds the index scan: a short final batch
            -- stops at the first unexpired row instead of reading every terminal task in the queue.
            AND tasks.completed_at <= (
                SELECT statement_timestamp() - (queues.terminal_retention_seconds * interval '1 second')
                FROM pgtask.queues
                WHERE queues.name = p_queue_name
            )
            AND NOT EXISTS (
                SELECT 1 FROM pgtask.tasks AS children WHERE children.parent_task_id = tasks.id
            )
        ORDER BY tasks.completed_at, tasks.id
        FOR UPDATE OF tasks SKIP LOCKED
        LIMIT p_limit
    ),
    deleted AS (
        DELETE FROM pgtask.tasks
        WHERE tasks.ctid = ANY (ARRAY(SELECT candidates.tuple_id FROM candidates))
        RETURNING tasks.id
    )
    SELECT count(*) FROM deleted;
$$;


ALTER FUNCTION pgtask.delete_expired_terminal(p_queue_name text, p_limit integer) OWNER TO ripresa;

--
-- Name: delete_expired_workers(bigint, integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.delete_expired_workers(p_grace_milliseconds bigint, p_limit integer) RETURNS bigint
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH candidates AS (
        SELECT workers.ctid AS tuple_id
        FROM pgtask.workers
        WHERE workers.expires_at <= statement_timestamp() - (p_grace_milliseconds * interval '1 millisecond')
        ORDER BY workers.expires_at, workers.id
        FOR UPDATE SKIP LOCKED
        LIMIT p_limit
    ),
    deleted AS (
        DELETE FROM pgtask.workers
        WHERE workers.ctid = ANY (ARRAY(SELECT candidates.tuple_id FROM candidates))
        RETURNING workers.id
    )
    SELECT count(*) FROM deleted;
$$;


ALTER FUNCTION pgtask.delete_expired_workers(p_grace_milliseconds bigint, p_limit integer) OWNER TO ripresa;

--
-- Name: delete_schedule(uuid); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.delete_schedule(p_id uuid) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    deleted boolean;
BEGIN
    WITH removed AS (
        DELETE FROM pgtask.schedules WHERE id = p_id RETURNING id
    )
    SELECT EXISTS(SELECT 1 FROM removed) INTO deleted;
    IF deleted THEN
        PERFORM pg_notify('pgtask_schedule', 'changed');
    END IF;
    RETURN deleted;
END;
$$;


ALTER FUNCTION pgtask.delete_schedule(p_id uuid) OWNER TO ripresa;

--
-- Name: signals; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.signals (
    task_id uuid NOT NULL,
    signal_name text NOT NULL,
    occurrence integer NOT NULL,
    value jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    CONSTRAINT signals_occurrence_check CHECK ((occurrence >= 0)),
    CONSTRAINT signals_signal_name_check CHECK (((signal_name <> ''::text) AND (octet_length(signal_name) <= 255) AND (signal_name ~ '^[A-Za-z0-9._:-]+$'::text))),
    CONSTRAINT signals_value_check CHECK ((octet_length((value)::text) <= 1048576))
);


ALTER TABLE pgtask.signals OWNER TO ripresa;

--
-- Name: emit_signal(uuid, text, integer, jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.emit_signal(p_task_id uuid, p_signal_name text, p_occurrence integer, p_value jsonb) RETURNS SETOF pgtask.signals
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    target pgtask.signals%ROWTYPE;
    queues text[];
    queue_name text;
BEGIN
    INSERT INTO pgtask.signals (task_id, signal_name, occurrence, value)
    VALUES (p_task_id, p_signal_name, p_occurrence, p_value)
    ON CONFLICT (task_id, signal_name, occurrence)
    DO UPDATE SET value = signals.value
    RETURNING * INTO target;

    WITH matching AS (
        SELECT waits.*
        FROM pgtask.waits
        WHERE waits.task_id = p_task_id
            AND waits.signal_name = p_signal_name
            AND waits.signal_occurrence = p_occurrence
            AND waits.resolved_at IS NULL
        FOR UPDATE
    ),
    checkpointed AS (
        INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
        SELECT
            matching.task_id,
            matching.handler_version,
            matching.step_name,
            matching.occurrence,
            jsonb_build_object('outcome', 'signal', 'value', target.value)
        FROM matching
        ON CONFLICT (task_id, handler_version, step_name, occurrence)
        DO UPDATE SET value = checkpoints.value
        RETURNING task_id
    ),
    woken AS (
        UPDATE pgtask.tasks
        SET state = 'pending',
            run_at = statement_timestamp(),
            updated_at = statement_timestamp()
        FROM matching
        WHERE tasks.id = matching.task_id AND tasks.state = 'waiting'
        RETURNING tasks.queue_name
    ),
    resolved AS (
        UPDATE pgtask.waits
        SET resolved_at = statement_timestamp(), outcome = 'signal'
        FROM matching
        WHERE waits.task_id = matching.task_id
            AND waits.handler_version = matching.handler_version
            AND waits.step_name = matching.step_name
            AND waits.occurrence = matching.occurrence
    )
    SELECT array_agg(DISTINCT woken.queue_name) INTO queues FROM woken;

    RETURN NEXT target;
END;
$$;


ALTER FUNCTION pgtask.emit_signal(p_task_id uuid, p_signal_name text, p_occurrence integer, p_value jsonb) OWNER TO ripresa;

--
-- Name: enforce_queue_capacity(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.enforce_queue_capacity() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    maximum bigint;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.state IN ('pending', 'running', 'waiting')
            AND NEW.state IN ('succeeded', 'failed', 'cancelled')
        THEN
            UPDATE pgtask.queues
            SET capacity_outstanding_tasks = GREATEST(capacity_outstanding_tasks - 1, 0)
            WHERE name = NEW.queue_name AND max_outstanding_tasks IS NOT NULL;
            RETURN NEW;
        END IF;
        IF OLD.state IN ('pending', 'running', 'waiting')
            OR NEW.state IN ('succeeded', 'failed', 'cancelled')
        THEN
            RETURN NEW;
        END IF;
    ELSIF NEW.state IN ('succeeded', 'failed', 'cancelled') THEN
        RETURN NEW;
    END IF;

    UPDATE pgtask.queues
    SET capacity_outstanding_tasks = capacity_outstanding_tasks + 1
    WHERE name = NEW.queue_name
        AND max_outstanding_tasks IS NOT NULL
        AND capacity_outstanding_tasks < max_outstanding_tasks
    RETURNING max_outstanding_tasks INTO maximum;

    IF FOUND THEN
        RETURN NEW;
    END IF;

    SELECT queues.max_outstanding_tasks
    INTO maximum
    FROM pgtask.queues
    WHERE queues.name = NEW.queue_name;

    IF maximum IS NOT NULL THEN
        RAISE EXCEPTION 'queue % has reached its capacity of % outstanding tasks', NEW.queue_name, maximum
            USING ERRCODE = 'PT001';
    END IF;
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.enforce_queue_capacity() OWNER TO ripresa;

--
-- Name: enqueue(text, jsonb, text, integer, timestamp with time zone, smallint, integer, text, jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.enqueue(p_task_name text, p_payload jsonb, p_queue_name text DEFAULT 'default'::text, p_handler_version integer DEFAULT 1, p_run_at timestamp with time zone DEFAULT NULL::timestamp with time zone, p_priority smallint DEFAULT 0, p_max_attempts integer DEFAULT 5, p_idempotency_key text DEFAULT NULL::text, p_headers jsonb DEFAULT '{}'::jsonb) RETURNS TABLE(task_id uuid, created boolean)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $_$
DECLARE
    candidate_id uuid := gen_random_uuid();
    reserved_id uuid;
BEGIN
    IF p_task_name IS NULL OR p_task_name = '' OR octet_length(p_task_name) > 255
        OR p_task_name !~ '^[A-Za-z0-9._:-]+$'
    THEN
        RAISE EXCEPTION 'invalid task name' USING ERRCODE = '22023';
    END IF;
    IF p_queue_name IS NULL OR p_queue_name = '' OR octet_length(p_queue_name) > 128
        OR p_queue_name !~ '^[A-Za-z0-9._:-]+$'
    THEN
        RAISE EXCEPTION 'invalid queue name' USING ERRCODE = '22023';
    END IF;
    IF p_handler_version IS NULL OR p_handler_version <= 0 THEN
        RAISE EXCEPTION 'handler version must be positive' USING ERRCODE = '22023';
    END IF;
    IF p_max_attempts IS NULL OR p_max_attempts <= 0 THEN
        RAISE EXCEPTION 'max attempts must be positive' USING ERRCODE = '22023';
    END IF;
    IF p_payload IS NULL THEN
        RAISE EXCEPTION 'payload must not be null' USING ERRCODE = '22023';
    END IF;
    IF p_headers IS NULL OR jsonb_typeof(p_headers) <> 'object' THEN
        RAISE EXCEPTION 'headers must be a JSON object' USING ERRCODE = '22023';
    END IF;

    INSERT INTO pgtask.queues (name)
    VALUES (p_queue_name)
    ON CONFLICT DO NOTHING;

    IF p_idempotency_key IS NOT NULL THEN
        INSERT INTO pgtask.idempotency_keys (queue_name, idempotency_key, task_id)
        VALUES (p_queue_name, p_idempotency_key, candidate_id)
        ON CONFLICT (queue_name, idempotency_key) DO UPDATE
        SET task_id = EXCLUDED.task_id,
            created_at = statement_timestamp(),
            expires_at = NULL
        WHERE idempotency_keys.expires_at IS NOT NULL
            AND idempotency_keys.expires_at <= statement_timestamp()
        RETURNING idempotency_keys.task_id INTO reserved_id;

        IF reserved_id IS NULL THEN
            SELECT idempotency_keys.task_id
            INTO reserved_id
            FROM pgtask.idempotency_keys
            WHERE idempotency_keys.queue_name = p_queue_name
                AND idempotency_keys.idempotency_key = p_idempotency_key;
            RETURN QUERY SELECT reserved_id, false;
            RETURN;
        END IF;
    ELSE
        reserved_id := candidate_id;
    END IF;

    INSERT INTO pgtask.tasks (
        id,
        queue_name,
        task_name,
        handler_version,
        payload,
        headers,
        priority,
        run_at,
        max_attempts,
        idempotency_key
    )
    VALUES (
        reserved_id,
        p_queue_name,
        p_task_name,
        p_handler_version,
        p_payload,
        p_headers,
        p_priority,
        COALESCE(p_run_at, statement_timestamp()),
        p_max_attempts,
        p_idempotency_key
    );

    RETURN QUERY SELECT reserved_id, true;
END;
$_$;


ALTER FUNCTION pgtask.enqueue(p_task_name text, p_payload jsonb, p_queue_name text, p_handler_version integer, p_run_at timestamp with time zone, p_priority smallint, p_max_attempts integer, p_idempotency_key text, p_headers jsonb) OWNER TO ripresa;

--
-- Name: enqueue_many(jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.enqueue_many(p_tasks jsonb) RETURNS TABLE(request_index bigint, task_id uuid, created boolean)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF p_tasks IS NULL OR jsonb_typeof(p_tasks) <> 'array' THEN
        RAISE EXCEPTION 'tasks must be a JSON array' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    SELECT items.ordinality - 1, enqueued.task_id, enqueued.created
    FROM jsonb_array_elements(p_tasks) WITH ORDINALITY AS items(task, ordinality)
    CROSS JOIN LATERAL pgtask.enqueue(
        p_task_name => items.task->>'task_name',
        p_payload => items.task->'payload',
        p_queue_name => COALESCE(items.task->>'queue_name', 'default'),
        p_handler_version => COALESCE((items.task->>'handler_version')::integer, 1),
        p_run_at => (items.task->>'run_at')::timestamptz,
        p_priority => COALESCE((items.task->>'priority')::smallint, 0::smallint),
        p_max_attempts => COALESCE((items.task->>'max_attempts')::integer, 5),
        p_idempotency_key => items.task->>'idempotency_key',
        p_headers => COALESCE(items.task->'headers', '{}'::jsonb)
    ) AS enqueued
    ORDER BY items.ordinality;
END;
$$;


ALTER FUNCTION pgtask.enqueue_many(p_tasks jsonb) OWNER TO ripresa;

--
-- Name: ensure_queue_for_task(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.ensure_queue_for_task() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO pgtask.queues (name)
    VALUES (NEW.queue_name)
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.ensure_queue_for_task() OWNER TO ripresa;

--
-- Name: fail_task(uuid, integer, uuid, jsonb, bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.fail_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_error jsonb, p_retry_milliseconds bigint) RETURNS text
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH failed AS (
        UPDATE pgtask.tasks
        SET state = CASE
                WHEN p_retry_milliseconds IS NOT NULL AND COALESCE(failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1 < max_attempts THEN 'pending'
                ELSE 'failed'
            END,
            run_at = CASE
                WHEN p_retry_milliseconds IS NOT NULL
                    THEN statement_timestamp() + (p_retry_milliseconds * interval '1 millisecond')
                ELSE run_at
            END,
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            completed_at = CASE
                WHEN p_retry_milliseconds IS NOT NULL AND COALESCE(failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1 < max_attempts THEN NULL
                ELSE statement_timestamp()
            END,
            updated_at = statement_timestamp(),
            error = p_error,
            failed_attempts = COALESCE(failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1
        WHERE id = p_task_id AND state = 'running' AND attempt = p_attempt AND lease_token = p_lease_token
        RETURNING id, attempt, state
    ),
    failed_attempt AS (
        UPDATE pgtask.attempts AS attempts
        SET state = 'failed', finished_at = statement_timestamp(), error = p_error
        FROM failed
        WHERE attempts.task_id = failed.id AND attempts.attempt = failed.attempt
    )
    SELECT state FROM failed;
$$;


ALTER FUNCTION pgtask.fail_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_error jsonb, p_retry_milliseconds bigint) OWNER TO ripresa;

--
-- Name: fail_tasks(jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.fail_tasks(p_failures jsonb) RETURNS TABLE(request_index bigint, state text)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF p_failures IS NULL OR jsonb_typeof(p_failures) <> 'array' THEN
        RAISE EXCEPTION 'failures must be a JSON array' USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM jsonb_array_elements(p_failures) AS items(failure)
        GROUP BY failure->>'task_id'
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'failures contain duplicate task IDs' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    WITH requested AS (
        SELECT
            items.ordinality - 1 AS request_index,
            (items.failure->>'task_id')::uuid AS task_id,
            (items.failure->>'attempt')::integer AS attempt,
            (items.failure->>'lease_token')::uuid AS lease_token,
            items.failure->'error' AS error,
            (items.failure->>'retry_milliseconds')::bigint AS retry_milliseconds
        FROM jsonb_array_elements(p_failures) WITH ORDINALITY AS items(failure, ordinality)
    ),
    failed_tasks AS (
        UPDATE pgtask.tasks
        SET state = CASE
                WHEN requested.retry_milliseconds IS NOT NULL
                    AND COALESCE(tasks.failed_attempts, (
                        SELECT count(*)::integer FROM pgtask.attempts AS history
                        WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
                    )) + 1 < tasks.max_attempts THEN 'pending'
                ELSE 'failed'
            END,
            run_at = CASE
                WHEN requested.retry_milliseconds IS NOT NULL
                    THEN statement_timestamp() + (requested.retry_milliseconds * interval '1 millisecond')
                ELSE tasks.run_at
            END,
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            completed_at = CASE
                WHEN requested.retry_milliseconds IS NOT NULL
                    AND COALESCE(tasks.failed_attempts, (
                        SELECT count(*)::integer FROM pgtask.attempts AS history
                        WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
                    )) + 1 < tasks.max_attempts THEN NULL
                ELSE statement_timestamp()
            END,
            updated_at = statement_timestamp(),
            error = requested.error,
            failed_attempts = COALESCE(tasks.failed_attempts, (
                SELECT count(*)::integer FROM pgtask.attempts AS history
                WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
            )) + 1
        FROM requested
        WHERE tasks.id = requested.task_id
            AND tasks.state = 'running'
            AND tasks.attempt = requested.attempt
            AND tasks.lease_token = requested.lease_token
        RETURNING requested.request_index, tasks.id, tasks.attempt, tasks.state, requested.error
    ),
    failed_attempts AS (
        UPDATE pgtask.attempts
        SET state = 'failed', finished_at = statement_timestamp(), error = failed_tasks.error
        FROM failed_tasks
        WHERE attempts.task_id = failed_tasks.id AND attempts.attempt = failed_tasks.attempt
    )
    SELECT requested.request_index, failed_tasks.state
    FROM requested
    LEFT JOIN failed_tasks USING (request_index)
    ORDER BY requested.request_index;
END;
$$;


ALTER FUNCTION pgtask.fail_tasks(p_failures jsonb) OWNER TO ripresa;

--
-- Name: get_checkpoint(uuid, integer, text, integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.get_checkpoint(p_task_id uuid, p_handler_version integer, p_step_name text, p_occurrence integer) RETURNS SETOF pgtask.checkpoints
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT *
    FROM pgtask.checkpoints
    WHERE task_id = p_task_id
        AND handler_version = p_handler_version
        AND step_name = p_step_name
        AND occurrence = p_occurrence;
$$;


ALTER FUNCTION pgtask.get_checkpoint(p_task_id uuid, p_handler_version integer, p_step_name text, p_occurrence integer) OWNER TO ripresa;

--
-- Name: get_schedule(uuid); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.get_schedule(p_id uuid) RETURNS SETOF pgtask.schedules
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT * FROM pgtask.schedules WHERE id = p_id;
$$;


ALTER FUNCTION pgtask.get_schedule(p_id uuid) OWNER TO ripresa;

--
-- Name: get_task(uuid); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.get_task(p_task_id uuid) RETURNS SETOF pgtask.tasks
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT * FROM pgtask.tasks WHERE id = p_task_id;
$$;


ALTER FUNCTION pgtask.get_task(p_task_id uuid) OWNER TO ripresa;

--
-- Name: heartbeat_worker(uuid, bigint, boolean); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.heartbeat_worker(p_worker_id uuid, p_ttl_milliseconds bigint, p_draining boolean) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH updated AS (
        UPDATE pgtask.workers
        SET draining = p_draining,
            heartbeat_at = statement_timestamp(),
            expires_at = statement_timestamp() + (p_ttl_milliseconds * interval '1 millisecond')
        WHERE id = p_worker_id AND p_ttl_milliseconds > 0
        RETURNING id
    )
    SELECT EXISTS(SELECT 1 FROM updated);
$$;


ALTER FUNCTION pgtask.heartbeat_worker(p_worker_id uuid, p_ttl_milliseconds bigint, p_draining boolean) OWNER TO ripresa;

--
-- Name: live_worker_count(text); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.live_worker_count(p_queue_name text) RETURNS bigint
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT count(*)
    FROM pgtask.workers
    WHERE queue_name = p_queue_name AND expires_at > statement_timestamp();
$$;


ALTER FUNCTION pgtask.live_worker_count(p_queue_name text) OWNER TO ripresa;

--
-- Name: manage_idempotency_key(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.manage_idempotency_key() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF NEW.idempotency_key IS NULL THEN
        RETURN NEW;
    END IF;
    IF NEW.state IN ('succeeded', 'failed', 'cancelled')
        AND OLD.state NOT IN ('succeeded', 'failed', 'cancelled')
    THEN
        UPDATE pgtask.idempotency_keys
        SET expires_at = COALESCE(NEW.completed_at, statement_timestamp())
            + (
                SELECT queues.idempotency_retention_seconds * interval '1 second'
                FROM pgtask.queues
                WHERE queues.name = NEW.queue_name
            )
        WHERE queue_name = NEW.queue_name
            AND idempotency_key = NEW.idempotency_key
            AND task_id = NEW.id;
    ELSIF NEW.state NOT IN ('succeeded', 'failed', 'cancelled')
        AND OLD.state IN ('succeeded', 'failed', 'cancelled')
    THEN
        UPDATE pgtask.idempotency_keys
        SET expires_at = NULL
        WHERE queue_name = NEW.queue_name
            AND idempotency_key = NEW.idempotency_key
            AND task_id = NEW.id;
    END IF;
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.manage_idempotency_key() OWNER TO ripresa;

--
-- Name: materialize_schedule(uuid, timestamp with time zone, timestamp with time zone[], timestamp with time zone); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.materialize_schedule(p_id uuid, p_expected_next_run_at timestamp with time zone, p_occurrences timestamp with time zone[], p_next_run_at timestamp with time zone) RETURNS bigint
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    allowed_count integer;
    capacity_outstanding bigint;
    maximum bigint;
    materialized bigint;
    occurrence_count integer := COALESCE(cardinality(p_occurrences), 0);
    target pgtask.schedules%ROWTYPE;
BEGIN
    SELECT schedules.*
    INTO target
    FROM pgtask.schedules
    WHERE schedules.id = p_id
        AND schedules.paused_at IS NULL
        AND schedules.next_run_at = p_expected_next_run_at
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    SELECT queues.max_outstanding_tasks, queues.capacity_outstanding_tasks
    INTO maximum, capacity_outstanding
    FROM pgtask.queues
    WHERE queues.name = target.queue_name
    FOR UPDATE;

    IF maximum IS NULL THEN
        allowed_count = occurrence_count;
    ELSE
        allowed_count = GREATEST(
            LEAST(occurrence_count::bigint, maximum - capacity_outstanding),
            0
        )::integer;
    END IF;

    UPDATE pgtask.schedules
    SET next_run_at = CASE
            WHEN allowed_count < occurrence_count THEN p_occurrences[allowed_count + 1]
            ELSE p_next_run_at
        END,
        updated_at = statement_timestamp()
    WHERE id = p_id;

    WITH inserted AS (
        INSERT INTO pgtask.tasks (
            id, queue_name, task_name, handler_version, payload, headers, priority, run_at,
            max_attempts, schedule_id, scheduled_for
        )
        SELECT
            gen_random_uuid(), target.queue_name, target.task_name, target.handler_version,
            target.payload, target.headers, target.priority, occurrence, target.max_attempts,
            target.id, occurrence
        FROM unnest(p_occurrences[1:allowed_count]) AS occurrence
        ON CONFLICT (schedule_id, scheduled_for) WHERE schedule_id IS NOT NULL DO NOTHING
        RETURNING id
    )
    SELECT count(*) INTO materialized FROM inserted;

    RETURN materialized;
END;
$$;


ALTER FUNCTION pgtask.materialize_schedule(p_id uuid, p_expected_next_run_at timestamp with time zone, p_occurrences timestamp with time zone[], p_next_run_at timestamp with time zone) OWNER TO ripresa;

--
-- Name: next_schedule_delay_milliseconds(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.next_schedule_delay_milliseconds() RETURNS bigint
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT GREATEST(
        0,
        ceil(EXTRACT(epoch FROM (min(next_run_at) - statement_timestamp())) * 1000)::bigint
    )
    FROM pgtask.schedules
    WHERE paused_at IS NULL
    HAVING min(next_run_at) IS NOT NULL;
$$;


ALTER FUNCTION pgtask.next_schedule_delay_milliseconds() OWNER TO ripresa;

--
-- Name: next_task_delay_milliseconds(text, text[], integer[]); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.next_task_delay_milliseconds(p_queue_name text, p_task_names text[], p_handler_versions integer[]) RETURNS bigint
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT GREATEST(
        0,
        ceil(EXTRACT(epoch FROM (min(tasks.run_at) - statement_timestamp())) * 1000)::bigint
    )
    FROM pgtask.tasks
    WHERE tasks.queue_name = p_queue_name
        AND tasks.state = 'pending'
        AND COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) < tasks.max_attempts
        AND EXISTS (
            SELECT 1
            FROM pgtask.queues
            WHERE queues.name = tasks.queue_name AND queues.paused_at IS NULL
        )
        AND EXISTS (
            SELECT 1
            FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
            WHERE handlers.task_name = tasks.task_name
                AND handlers.handler_version = tasks.handler_version
        )
    HAVING min(tasks.run_at) IS NOT NULL;
$$;


ALTER FUNCTION pgtask.next_task_delay_milliseconds(p_queue_name text, p_task_names text[], p_handler_versions integer[]) OWNER TO ripresa;

--
-- Name: next_wait_delay_milliseconds(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.next_wait_delay_milliseconds() RETURNS bigint
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT GREATEST(
        0,
        ceil(EXTRACT(epoch FROM (min(deadlines.timeout_at) - statement_timestamp())) * 1000)::bigint
    )
    FROM (
        SELECT waits.timeout_at
        FROM pgtask.waits
        WHERE waits.resolved_at IS NULL AND waits.timeout_at IS NOT NULL
        UNION ALL
        SELECT result_waits.timeout_at
        FROM pgtask.result_waits
        WHERE result_waits.resolved_at IS NULL AND result_waits.timeout_at IS NOT NULL
    ) AS deadlines
    HAVING min(deadlines.timeout_at) IS NOT NULL;
$$;


ALTER FUNCTION pgtask.next_wait_delay_milliseconds() OWNER TO ripresa;

--
-- Name: notify_ready_shard(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.notify_ready_shard() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF NEW.state = 'pending' AND (
        TG_OP = 'INSERT'
        OR OLD.state IS DISTINCT FROM NEW.state
        OR OLD.run_at IS DISTINCT FROM NEW.run_at
        OR OLD.queue_name IS DISTINCT FROM NEW.queue_name
    ) THEN
        PERFORM pg_notify(pgtask.ready_channel(NEW.queue_name), NEW.queue_name);
    END IF;
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.notify_ready_shard() OWNER TO ripresa;

--
-- Name: notify_result_shard(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.notify_result_shard() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    PERFORM pg_notify(pgtask.result_channel(NEW.id), NEW.id::text);
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.notify_result_shard() OWNER TO ripresa;

--
-- Name: notify_resumed_queue_shard(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.notify_resumed_queue_shard() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF OLD.paused_at IS NOT NULL AND NEW.paused_at IS NULL THEN
        PERFORM pg_notify(pgtask.ready_channel(NEW.name), NEW.name);
    END IF;
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.notify_resumed_queue_shard() OWNER TO ripresa;

--
-- Name: preserve_deleted_idempotency_key(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.preserve_deleted_idempotency_key() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF OLD.idempotency_key IS NOT NULL THEN
        UPDATE pgtask.idempotency_keys
        SET expires_at = COALESCE(
            expires_at,
            statement_timestamp() + (
                SELECT queues.idempotency_retention_seconds * interval '1 second'
                FROM pgtask.queues
                WHERE queues.name = OLD.queue_name
            )
        )
        WHERE queue_name = OLD.queue_name
            AND idempotency_key = OLD.idempotency_key
            AND task_id = OLD.id;
    END IF;
    RETURN OLD;
END;
$$;


ALTER FUNCTION pgtask.preserve_deleted_idempotency_key() OWNER TO ripresa;

--
-- Name: queues; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.queues (
    name text NOT NULL,
    terminal_retention_seconds bigint DEFAULT 604800 NOT NULL,
    paused_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    updated_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    idempotency_retention_seconds bigint DEFAULT 2592000 NOT NULL,
    max_outstanding_tasks bigint,
    starvation_timeout_seconds bigint DEFAULT 300 NOT NULL,
    capacity_outstanding_tasks bigint DEFAULT 0 NOT NULL,
    demand_sampled_at timestamp with time zone,
    demand_live_workers bigint DEFAULT 0 NOT NULL,
    demand_routable_tasks bigint DEFAULT 0 NOT NULL,
    demand_unroutable_tasks bigint DEFAULT 0 NOT NULL,
    CONSTRAINT queues_capacity_outstanding_tasks_check CHECK ((capacity_outstanding_tasks >= 0)),
    CONSTRAINT queues_idempotency_retention_seconds_check CHECK ((idempotency_retention_seconds >= 0)),
    CONSTRAINT queues_max_outstanding_tasks_check CHECK ((max_outstanding_tasks > 0)),
    CONSTRAINT queues_name_check CHECK (((name <> ''::text) AND (octet_length(name) <= 128) AND (name ~ '^[A-Za-z0-9._:-]+$'::text))),
    CONSTRAINT queues_starvation_timeout_seconds_check CHECK ((starvation_timeout_seconds >= 0)),
    CONSTRAINT queues_terminal_retention_seconds_check CHECK ((terminal_retention_seconds >= 0))
);


ALTER TABLE pgtask.queues OWNER TO ripresa;

--
-- Name: put_queue(text, bigint, bigint, bigint, bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.put_queue(p_name text, p_terminal_retention_seconds bigint, p_idempotency_retention_seconds bigint, p_max_outstanding_tasks bigint, p_starvation_timeout_seconds bigint) RETURNS SETOF pgtask.queues
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    current_capacity bigint;
    current_maximum bigint;
    initial_capacity bigint := 0;
    queue_exists boolean;
BEGIN
    SELECT queues.max_outstanding_tasks, queues.capacity_outstanding_tasks
    INTO current_maximum, current_capacity
    FROM pgtask.queues
    WHERE queues.name = p_name
    FOR UPDATE;
    queue_exists := FOUND;

    IF p_max_outstanding_tasks IS NULL THEN
        initial_capacity := 0;
    ELSIF queue_exists AND current_maximum IS NOT NULL THEN
        initial_capacity := current_capacity;
    ELSE
        SELECT count(*)
        INTO initial_capacity
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_name
            AND tasks.state IN ('pending', 'running', 'waiting');
    END IF;

    RETURN QUERY
    INSERT INTO pgtask.queues (
        name,
        terminal_retention_seconds,
        idempotency_retention_seconds,
        max_outstanding_tasks,
        starvation_timeout_seconds,
        capacity_outstanding_tasks
    )
    VALUES (
        p_name,
        p_terminal_retention_seconds,
        p_idempotency_retention_seconds,
        p_max_outstanding_tasks,
        p_starvation_timeout_seconds,
        initial_capacity
    )
    ON CONFLICT (name) DO UPDATE
    SET terminal_retention_seconds = EXCLUDED.terminal_retention_seconds,
        idempotency_retention_seconds = EXCLUDED.idempotency_retention_seconds,
        max_outstanding_tasks = EXCLUDED.max_outstanding_tasks,
        starvation_timeout_seconds = EXCLUDED.starvation_timeout_seconds,
        capacity_outstanding_tasks = EXCLUDED.capacity_outstanding_tasks,
        updated_at = statement_timestamp()
    RETURNING queues.*;
END;
$$;


ALTER FUNCTION pgtask.put_queue(p_name text, p_terminal_retention_seconds bigint, p_idempotency_retention_seconds bigint, p_max_outstanding_tasks bigint, p_starvation_timeout_seconds bigint) OWNER TO ripresa;

--
-- Name: put_schedule(uuid, text, text, bigint, text, text, integer, text, text, integer, jsonb, jsonb, smallint, integer, timestamp with time zone); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.put_schedule(p_id uuid, p_name text, p_kind text, p_interval_milliseconds bigint, p_cron_expression text, p_misfire_policy text, p_catch_up_limit integer, p_queue_name text, p_task_name text, p_handler_version integer, p_payload jsonb, p_headers jsonb, p_priority smallint, p_max_attempts integer, p_next_run_at timestamp with time zone) RETURNS SETOF pgtask.schedules
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    INSERT INTO pgtask.queues (name) VALUES (p_queue_name) ON CONFLICT DO NOTHING;

    RETURN QUERY
    INSERT INTO pgtask.schedules (
        id, name, kind, interval_milliseconds, cron_expression, misfire_policy, catch_up_limit,
        queue_name, task_name, handler_version, payload, headers, priority, max_attempts, next_run_at
    )
    VALUES (
        p_id, p_name, p_kind, p_interval_milliseconds, p_cron_expression, p_misfire_policy, p_catch_up_limit,
        p_queue_name, p_task_name, p_handler_version, p_payload, p_headers, p_priority, p_max_attempts, p_next_run_at
    )
    ON CONFLICT (name) DO UPDATE
    SET kind = EXCLUDED.kind,
        interval_milliseconds = EXCLUDED.interval_milliseconds,
        cron_expression = EXCLUDED.cron_expression,
        misfire_policy = EXCLUDED.misfire_policy,
        catch_up_limit = EXCLUDED.catch_up_limit,
        queue_name = EXCLUDED.queue_name,
        task_name = EXCLUDED.task_name,
        handler_version = EXCLUDED.handler_version,
        payload = EXCLUDED.payload,
        headers = EXCLUDED.headers,
        priority = EXCLUDED.priority,
        max_attempts = EXCLUDED.max_attempts,
        next_run_at = EXCLUDED.next_run_at,
        updated_at = statement_timestamp()
    WHERE (schedules.kind, schedules.interval_milliseconds, schedules.cron_expression,
        schedules.misfire_policy, schedules.catch_up_limit, schedules.queue_name, schedules.task_name,
        schedules.handler_version, schedules.payload, schedules.headers, schedules.priority, schedules.max_attempts)
        IS DISTINCT FROM
        (EXCLUDED.kind, EXCLUDED.interval_milliseconds, EXCLUDED.cron_expression,
        EXCLUDED.misfire_policy, EXCLUDED.catch_up_limit, EXCLUDED.queue_name, EXCLUDED.task_name,
        EXCLUDED.handler_version, EXCLUDED.payload, EXCLUDED.headers, EXCLUDED.priority, EXCLUDED.max_attempts)
    RETURNING schedules.*;

    IF NOT FOUND THEN
        RETURN QUERY SELECT * FROM pgtask.schedules WHERE name = p_name;
    ELSE
        PERFORM pg_notify('pgtask_schedule', 'changed');
    END IF;
END;
$$;


ALTER FUNCTION pgtask.put_schedule(p_id uuid, p_name text, p_kind text, p_interval_milliseconds bigint, p_cron_expression text, p_misfire_policy text, p_catch_up_limit integer, p_queue_name text, p_task_name text, p_handler_version integer, p_payload jsonb, p_headers jsonb, p_priority smallint, p_max_attempts integer, p_next_run_at timestamp with time zone) OWNER TO ripresa;

--
-- Name: queue_demand(text, text[], integer[]); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.queue_demand(p_queue_name text, p_task_names text[], p_handler_versions integer[]) RETURNS TABLE(ready_tasks bigint, capable_tasks bigint, unroutable_tasks bigint)
    LANGUAGE plpgsql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF cardinality(p_task_names) = 0 OR cardinality(p_task_names) <> cardinality(p_handler_versions) THEN
        RAISE EXCEPTION 'worker capabilities must be nonempty and aligned' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    SELECT
        count(tasks.id),
        count(tasks.id) FILTER (
            WHERE EXISTS (
                SELECT 1
                FROM unnest(p_task_names, p_handler_versions) AS capability(task_name, handler_version)
                WHERE capability.task_name = tasks.task_name
                    AND capability.handler_version = tasks.handler_version
            )
        ),
        count(tasks.id) FILTER (
            WHERE NOT EXISTS (
                SELECT 1
                FROM pgtask.workers
                JOIN pgtask.worker_capabilities ON worker_capabilities.worker_id = workers.id
                WHERE workers.queue_name = tasks.queue_name
                    AND workers.draining = false
                    AND workers.expires_at > statement_timestamp()
                    AND worker_capabilities.task_name = tasks.task_name
                    AND worker_capabilities.handler_version = tasks.handler_version
            )
        )
    FROM pgtask.tasks
    JOIN pgtask.queues ON queues.name = tasks.queue_name
    WHERE tasks.queue_name = p_queue_name
        AND tasks.state = 'pending'
        AND tasks.run_at <= statement_timestamp()
        AND queues.paused_at IS NULL;
END;
$$;


ALTER FUNCTION pgtask.queue_demand(p_queue_name text, p_task_names text[], p_handler_versions integer[]) OWNER TO ripresa;

--
-- Name: ready_channel(text); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.ready_channel(p_queue_name text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT format(
        'pgtask_ready_%s',
        lpad(((hashtextextended(p_queue_name, 0) & 63)::integer)::text, 2, '0')
    );
$$;


ALTER FUNCTION pgtask.ready_channel(p_queue_name text) OWNER TO ripresa;

--
-- Name: recover_expired(text, integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.recover_expired(p_queue_name text, p_limit integer) RETURNS bigint
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH expired AS (
        SELECT tasks.id
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'running'
            AND tasks.lease_expires_at <= statement_timestamp()
        ORDER BY tasks.lease_expires_at, tasks.id
        FOR NO KEY UPDATE OF tasks SKIP LOCKED
        LIMIT p_limit
    ),
    recovered AS (
        UPDATE pgtask.tasks AS tasks
        SET state = CASE WHEN COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1 < tasks.max_attempts THEN 'pending' ELSE 'failed' END,
            run_at = CASE WHEN COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1 < tasks.max_attempts THEN statement_timestamp() ELSE tasks.run_at END,
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            completed_at = CASE WHEN COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1 < tasks.max_attempts THEN NULL ELSE statement_timestamp() END,
            updated_at = statement_timestamp(),
            error = jsonb_build_object('type', 'lease_expired'),
            failed_attempts = COALESCE(tasks.failed_attempts, (SELECT count(*)::integer FROM pgtask.attempts AS history WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost'))) + 1
        FROM expired
        WHERE tasks.id = expired.id
        RETURNING tasks.id, tasks.attempt
    ),
    lost_attempts AS (
        UPDATE pgtask.attempts AS attempts
        SET state = 'lost', finished_at = statement_timestamp(), error = jsonb_build_object('type', 'lease_expired')
        FROM recovered
        WHERE attempts.task_id = recovered.id AND attempts.attempt = recovered.attempt
    )
    SELECT count(*) FROM recovered;
$$;


ALTER FUNCTION pgtask.recover_expired(p_queue_name text, p_limit integer) OWNER TO ripresa;

--
-- Name: recover_result_wait_timeouts(integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.recover_result_wait_timeouts(p_limit integer) RETURNS bigint
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    target pgtask.result_waits%ROWTYPE;
    parent_queue text;
    recovered bigint := 0;
BEGIN
    FOR target IN
        SELECT result_waits.*
        FROM pgtask.result_waits
        WHERE result_waits.resolved_at IS NULL
            AND result_waits.timeout_at IS NOT NULL
            AND result_waits.timeout_at <= statement_timestamp()
        ORDER BY result_waits.timeout_at, result_waits.task_id
        FOR UPDATE SKIP LOCKED
        LIMIT p_limit
    LOOP
        parent_queue := NULL;
        INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
        VALUES (
            target.task_id,
            target.handler_version,
            target.step_name,
            target.occurrence,
            jsonb_build_object('state', 'timeout', 'result', NULL, 'error', NULL)
        )
        ON CONFLICT (task_id, handler_version, step_name, occurrence)
        DO UPDATE SET value = checkpoints.value;

        UPDATE pgtask.result_waits
        SET resolved_at = statement_timestamp(), outcome = 'timeout'
        WHERE task_id = target.task_id
            AND handler_version = target.handler_version
            AND step_name = target.step_name
            AND occurrence = target.occurrence;

        UPDATE pgtask.tasks
        SET state = 'pending', run_at = statement_timestamp(), updated_at = statement_timestamp()
        WHERE id = target.task_id AND state = 'waiting'
        RETURNING queue_name INTO parent_queue;

        WITH cancelled AS (
            UPDATE pgtask.tasks
            SET state = 'cancelled',
                cancel_requested_at = statement_timestamp(),
                lease_token = NULL,
                lease_owner = NULL,
                lease_expires_at = NULL,
                completed_at = statement_timestamp(),
                updated_at = statement_timestamp(),
                error = jsonb_build_object('type', 'result_wait_timeout', 'parent_task_id', target.task_id)
            WHERE id = target.result_task_id AND state IN ('pending', 'running', 'waiting')
            RETURNING id, attempt
        )
        UPDATE pgtask.attempts
        SET state = 'cancelled',
            finished_at = statement_timestamp(),
            error = jsonb_build_object('type', 'result_wait_timeout', 'parent_task_id', target.task_id)
        FROM cancelled
        WHERE attempts.task_id = cancelled.id
            AND attempts.attempt = cancelled.attempt
            AND attempts.state = 'running';

        recovered := recovered + 1;
    END LOOP;
    RETURN recovered;
END;
$$;


ALTER FUNCTION pgtask.recover_result_wait_timeouts(p_limit integer) OWNER TO ripresa;

--
-- Name: recover_wait_timeouts(integer); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.recover_wait_timeouts(p_limit integer) RETURNS bigint
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    recovered bigint;
    queues text[];
    queue_name text;
BEGIN
    WITH due AS (
        SELECT waits.*
        FROM pgtask.waits
        WHERE waits.resolved_at IS NULL
            AND waits.timeout_at IS NOT NULL
            AND waits.timeout_at <= statement_timestamp()
        ORDER BY waits.timeout_at, waits.task_id
        FOR UPDATE SKIP LOCKED
        LIMIT p_limit
    ),
    checkpointed AS (
        INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
        SELECT
            due.task_id,
            due.handler_version,
            due.step_name,
            due.occurrence,
            jsonb_build_object('outcome', 'timeout')
        FROM due
        ON CONFLICT (task_id, handler_version, step_name, occurrence)
        DO UPDATE SET value = checkpoints.value
        RETURNING task_id
    ),
    woken AS (
        UPDATE pgtask.tasks
        SET state = 'pending',
            run_at = statement_timestamp(),
            updated_at = statement_timestamp()
        FROM due
        WHERE tasks.id = due.task_id AND tasks.state = 'waiting'
        RETURNING tasks.queue_name
    ),
    resolved AS (
        UPDATE pgtask.waits
        SET resolved_at = statement_timestamp(), outcome = 'timeout'
        FROM due
        WHERE waits.task_id = due.task_id
            AND waits.handler_version = due.handler_version
            AND waits.step_name = due.step_name
            AND waits.occurrence = due.occurrence
        RETURNING waits.task_id
    )
    SELECT count(DISTINCT resolved.task_id), array_agg(DISTINCT woken.queue_name)
    INTO recovered, queues
    FROM resolved
    LEFT JOIN woken ON true;

    RETURN recovered;
END;
$$;


ALTER FUNCTION pgtask.recover_wait_timeouts(p_limit integer) OWNER TO ripresa;

--
-- Name: register_worker(uuid, text, text, text[], integer[], text[], bigint[], integer[], bigint[], bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.register_worker(p_worker_id uuid, p_queue_name text, p_version text, p_task_names text[], p_handler_versions integer[], p_retry_kinds text[], p_retry_base_delay_milliseconds bigint[], p_retry_factors integer[], p_retry_max_delay_milliseconds bigint[], p_ttl_milliseconds bigint) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF cardinality(p_task_names) = 0
        OR cardinality(p_task_names) <> cardinality(p_handler_versions)
        OR cardinality(p_task_names) <> cardinality(p_retry_kinds)
        OR cardinality(p_task_names) <> cardinality(p_retry_base_delay_milliseconds)
        OR cardinality(p_task_names) <> cardinality(p_retry_factors)
        OR cardinality(p_task_names) <> cardinality(p_retry_max_delay_milliseconds)
    THEN
        RAISE EXCEPTION 'worker capabilities and retry policies must be nonempty and aligned'
            USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM unnest(p_task_names, p_handler_versions) AS capabilities(task_name, handler_version)
        GROUP BY capabilities.task_name, capabilities.handler_version
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'worker capabilities must be unique' USING ERRCODE = '22023';
    END IF;
    IF p_ttl_milliseconds <= 0 THEN
        RAISE EXCEPTION 'worker ttl must be positive' USING ERRCODE = '22023';
    END IF;

    INSERT INTO pgtask.queues (name)
    VALUES (p_queue_name)
    ON CONFLICT DO NOTHING;

    INSERT INTO pgtask.workers (id, queue_name, version, expires_at)
    VALUES (
        p_worker_id,
        p_queue_name,
        p_version,
        statement_timestamp() + (p_ttl_milliseconds * interval '1 millisecond')
    )
    ON CONFLICT (id) DO UPDATE
    SET queue_name = EXCLUDED.queue_name,
        version = EXCLUDED.version,
        draining = false,
        heartbeat_at = statement_timestamp(),
        expires_at = EXCLUDED.expires_at;

    DELETE FROM pgtask.worker_capabilities WHERE worker_id = p_worker_id;
    INSERT INTO pgtask.worker_capabilities (worker_id, task_name, handler_version)
    SELECT p_worker_id, capabilities.task_name, capabilities.handler_version
    FROM unnest(p_task_names, p_handler_versions) AS capabilities(task_name, handler_version);

    IF EXISTS (
        SELECT 1
        FROM unnest(
            p_task_names,
            p_handler_versions,
            p_retry_kinds,
            p_retry_base_delay_milliseconds,
            p_retry_factors,
            p_retry_max_delay_milliseconds
        ) AS requested(
            task_name,
            handler_version,
            retry_kind,
            retry_base_delay_milliseconds,
            retry_factor,
            retry_max_delay_milliseconds
        )
        JOIN pgtask.handler_policies
            ON handler_policies.queue_name = p_queue_name
            AND handler_policies.task_name = requested.task_name
            AND handler_policies.handler_version = requested.handler_version
        WHERE ROW(
            handler_policies.retry_kind,
            handler_policies.retry_base_delay_milliseconds,
            handler_policies.retry_factor,
            handler_policies.retry_max_delay_milliseconds
        ) IS DISTINCT FROM ROW(
            requested.retry_kind,
            requested.retry_base_delay_milliseconds,
            requested.retry_factor,
            requested.retry_max_delay_milliseconds
        )
    ) THEN
        RAISE EXCEPTION 'retry policy is immutable for a queue, task name, and handler version'
            USING ERRCODE = '23514';
    END IF;

    INSERT INTO pgtask.handler_policies (
        queue_name,
        task_name,
        handler_version,
        retry_kind,
        retry_base_delay_milliseconds,
        retry_factor,
        retry_max_delay_milliseconds
    )
    SELECT
        p_queue_name,
        requested.task_name,
        requested.handler_version,
        requested.retry_kind,
        requested.retry_base_delay_milliseconds,
        requested.retry_factor,
        requested.retry_max_delay_milliseconds
    FROM unnest(
        p_task_names,
        p_handler_versions,
        p_retry_kinds,
        p_retry_base_delay_milliseconds,
        p_retry_factors,
        p_retry_max_delay_milliseconds
    ) AS requested(
        task_name,
        handler_version,
        retry_kind,
        retry_base_delay_milliseconds,
        retry_factor,
        retry_max_delay_milliseconds
    )
    ON CONFLICT DO NOTHING;
END;
$$;


ALTER FUNCTION pgtask.register_worker(p_worker_id uuid, p_queue_name text, p_version text, p_task_names text[], p_handler_versions integer[], p_retry_kinds text[], p_retry_base_delay_milliseconds bigint[], p_retry_factors integer[], p_retry_max_delay_milliseconds bigint[], p_ttl_milliseconds bigint) OWNER TO ripresa;

--
-- Name: release_tasks(uuid[], integer[], uuid[]); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.release_tasks(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[]) RETURNS SETOF uuid
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH RECURSIVE requested AS MATERIALIZED (
        SELECT *
        FROM unnest(p_task_ids, p_attempts, p_lease_tokens) AS leases(task_id, attempt, lease_token)
    ),
    ancestry AS (
        SELECT tasks.id, tasks.parent_task_id, 0 AS depth
        FROM pgtask.tasks
        WHERE tasks.id = ANY(p_task_ids)
        UNION ALL
        SELECT ancestry.id, parents.parent_task_id, ancestry.depth + 1
        FROM ancestry
        JOIN pgtask.tasks AS parents ON parents.id = ancestry.parent_task_id
    ),
    depths AS (
        SELECT id, max(depth) AS depth
        FROM ancestry
        GROUP BY id
    ),
    locked AS MATERIALIZED (
        SELECT tasks.id
        FROM pgtask.tasks
        JOIN depths ON depths.id = tasks.id
        ORDER BY depths.depth, tasks.id
        FOR NO KEY UPDATE OF tasks
    ),
    released AS (
        UPDATE pgtask.tasks
        SET state = 'pending',
            run_at = statement_timestamp(),
            lease_token = NULL,
            lease_owner = NULL,
            lease_expires_at = NULL,
            updated_at = statement_timestamp()
        FROM requested
        JOIN locked ON locked.id = requested.task_id
        WHERE tasks.id = requested.task_id
            AND tasks.state = 'running'
            AND tasks.attempt = requested.attempt
            AND tasks.lease_token = requested.lease_token
        RETURNING tasks.id, tasks.attempt
    ),
    released_attempts AS (
        UPDATE pgtask.attempts
        SET state = 'released', finished_at = statement_timestamp()
        FROM released
        WHERE attempts.task_id = released.id AND attempts.attempt = released.attempt
    )
    SELECT released.id FROM released;
$$;


ALTER FUNCTION pgtask.release_tasks(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[]) OWNER TO ripresa;

--
-- Name: renew_leases(uuid[], integer[], uuid[], bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.renew_leases(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[], p_lease_milliseconds bigint) RETURNS SETOF uuid
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    WITH RECURSIVE requested AS MATERIALIZED (
        SELECT *
        FROM unnest(p_task_ids, p_attempts, p_lease_tokens) AS leases(task_id, attempt, lease_token)
    ),
    ancestry AS (
        SELECT tasks.id, tasks.parent_task_id, 0 AS depth
        FROM pgtask.tasks
        WHERE tasks.id = ANY(p_task_ids)
        UNION ALL
        SELECT ancestry.id, parents.parent_task_id, ancestry.depth + 1
        FROM ancestry
        JOIN pgtask.tasks AS parents ON parents.id = ancestry.parent_task_id
    ),
    depths AS (
        SELECT id, max(depth) AS depth
        FROM ancestry
        GROUP BY id
    ),
    locked AS MATERIALIZED (
        SELECT tasks.id
        FROM pgtask.tasks
        JOIN depths ON depths.id = tasks.id
        ORDER BY depths.depth, tasks.id
        FOR NO KEY UPDATE OF tasks
    )
    UPDATE pgtask.tasks
    SET lease_expires_at = statement_timestamp() + (p_lease_milliseconds * interval '1 millisecond'),
        updated_at = statement_timestamp()
    FROM requested
    JOIN locked ON locked.id = requested.task_id
    WHERE tasks.id = requested.task_id
        AND tasks.state = 'running'
        AND tasks.attempt = requested.attempt
        AND tasks.lease_token = requested.lease_token
        AND tasks.cancel_requested_at IS NULL
    RETURNING tasks.id;
$$;


ALTER FUNCTION pgtask.renew_leases(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[], p_lease_milliseconds bigint) OWNER TO ripresa;

--
-- Name: resolve_task_result(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.resolve_task_result() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    queues text[];
    queue_name text;
BEGIN
    WITH matching AS (
        SELECT result_waits.*
        FROM pgtask.result_waits
        JOIN pgtask.tasks AS parents ON parents.id = result_waits.task_id
        WHERE result_waits.result_task_id = NEW.id
            AND result_waits.resolved_at IS NULL
            AND parents.state = 'waiting'
        FOR UPDATE OF result_waits
    ),
    checkpointed AS (
        INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
        SELECT
            matching.task_id,
            matching.handler_version,
            matching.step_name,
            matching.occurrence,
            jsonb_build_object('state', NEW.state, 'result', NEW.result, 'error', NEW.error)
        FROM matching
        ON CONFLICT (task_id, handler_version, step_name, occurrence)
        DO UPDATE SET value = checkpoints.value
        RETURNING task_id
    ),
    woken AS (
        UPDATE pgtask.tasks
        SET state = 'pending',
            run_at = statement_timestamp(),
            updated_at = statement_timestamp()
        FROM matching
        WHERE tasks.id = matching.task_id AND tasks.state = 'waiting'
        RETURNING tasks.queue_name
    ),
    resolved AS (
        UPDATE pgtask.result_waits
        SET resolved_at = statement_timestamp(), outcome = NEW.state
        FROM matching
        WHERE result_waits.task_id = matching.task_id
            AND result_waits.handler_version = matching.handler_version
            AND result_waits.step_name = matching.step_name
            AND result_waits.occurrence = matching.occurrence
    )
    SELECT array_agg(DISTINCT woken.queue_name) INTO queues FROM woken;

    UPDATE pgtask.result_waits
    SET resolved_at = statement_timestamp(), outcome = 'cancelled'
    WHERE task_id = NEW.id AND resolved_at IS NULL;

    UPDATE pgtask.waits
    SET resolved_at = statement_timestamp(), outcome = 'cancelled'
    WHERE task_id = NEW.id AND resolved_at IS NULL;

    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.resolve_task_result() OWNER TO ripresa;

--
-- Name: result_channel(uuid); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.result_channel(p_task_id uuid) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT format(
        'pgtask_result_%s',
        lpad(((hashtextextended(p_task_id::text, 0) & 63)::integer)::text, 2, '0')
    );
$$;


ALTER FUNCTION pgtask.result_channel(p_task_id uuid) OWNER TO ripresa;

--
-- Name: sample_queue_demand(text, bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.sample_queue_demand(p_queue_name text, p_sample_interval_milliseconds bigint) RETURNS TABLE(sampled boolean, live_workers bigint, routable_tasks bigint, unroutable_tasks bigint)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    SET lock_timeout TO '100ms'
    AS $$
DECLARE
    sampled_at timestamptz;
BEGIN
    IF p_sample_interval_milliseconds <= 0 THEN
        RAISE EXCEPTION 'sample interval must be positive' USING ERRCODE = '22023';
    END IF;

    sampled := false;
    SELECT
        queues.demand_sampled_at,
        queues.demand_live_workers,
        queues.demand_routable_tasks,
        queues.demand_unroutable_tasks
    INTO sampled_at, live_workers, routable_tasks, unroutable_tasks
    FROM pgtask.queues
    WHERE queues.name = p_queue_name;
    IF NOT FOUND THEN
        live_workers := 0;
        routable_tasks := 0;
        unroutable_tasks := 0;
        RETURN NEXT;
        RETURN;
    END IF;

    IF NOT pg_try_advisory_xact_lock(hashtextextended('pgtask.demand.' || p_queue_name, 0)) THEN
        RETURN NEXT;
        RETURN;
    END IF;

    SELECT
        queues.demand_sampled_at,
        queues.demand_live_workers,
        queues.demand_routable_tasks,
        queues.demand_unroutable_tasks
    INTO sampled_at, live_workers, routable_tasks, unroutable_tasks
    FROM pgtask.queues
    WHERE queues.name = p_queue_name;
    IF sampled_at IS NOT NULL
        AND sampled_at > statement_timestamp()
            - (
                (p_sample_interval_milliseconds - p_sample_interval_milliseconds / 10)
                * interval '1 millisecond'
            )
    THEN
        RETURN NEXT;
        RETURN;
    END IF;

    SELECT count(*)
    INTO live_workers
    FROM pgtask.workers
    WHERE workers.queue_name = p_queue_name
        AND workers.expires_at > statement_timestamp();

    WITH demand AS MATERIALIZED (
        SELECT EXISTS (
                SELECT 1
                FROM pgtask.workers
                JOIN pgtask.worker_capabilities ON worker_capabilities.worker_id = workers.id
                WHERE workers.queue_name = tasks.queue_name
                    AND workers.draining = false
                    AND workers.expires_at > statement_timestamp()
                    AND worker_capabilities.task_name = tasks.task_name
                    AND worker_capabilities.handler_version = tasks.handler_version
            ) AS routable
        FROM pgtask.tasks
        JOIN pgtask.queues ON queues.name = tasks.queue_name
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'pending'
            AND tasks.run_at <= statement_timestamp()
            AND queues.paused_at IS NULL
    )
    SELECT
        count(*) FILTER (WHERE demand.routable),
        count(*) - count(*) FILTER (WHERE demand.routable)
    INTO routable_tasks, unroutable_tasks
    FROM demand;

    BEGIN
        UPDATE pgtask.queues
        SET demand_sampled_at = statement_timestamp(),
            demand_live_workers = live_workers,
            demand_routable_tasks = routable_tasks,
            demand_unroutable_tasks = unroutable_tasks
        WHERE name = p_queue_name;
    EXCEPTION
        WHEN lock_not_available THEN
            SELECT
                queues.demand_live_workers,
                queues.demand_routable_tasks,
                queues.demand_unroutable_tasks
            INTO live_workers, routable_tasks, unroutable_tasks
            FROM pgtask.queues
            WHERE queues.name = p_queue_name;
            RETURN NEXT;
            RETURN;
    END;
    sampled := true;
    RETURN NEXT;
END;
$$;


ALTER FUNCTION pgtask.sample_queue_demand(p_queue_name text, p_sample_interval_milliseconds bigint) OWNER TO ripresa;

--
-- Name: set_queue_paused(text, boolean); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.set_queue_paused(p_name text, p_paused boolean) RETURNS SETOF pgtask.queues
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    RETURN QUERY
    UPDATE pgtask.queues
    SET paused_at = CASE WHEN p_paused THEN COALESCE(paused_at, statement_timestamp()) ELSE NULL END,
        updated_at = statement_timestamp()
    WHERE name = p_name
    RETURNING queues.*;
END;
$$;


ALTER FUNCTION pgtask.set_queue_paused(p_name text, p_paused boolean) OWNER TO ripresa;

--
-- Name: set_schedule_paused(uuid, boolean); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.set_schedule_paused(p_id uuid, p_paused boolean) RETURNS SETOF pgtask.schedules
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    RETURN QUERY
    UPDATE pgtask.schedules
    SET paused_at = CASE WHEN p_paused THEN COALESCE(paused_at, statement_timestamp()) ELSE NULL END,
        updated_at = statement_timestamp()
    WHERE id = p_id
    RETURNING schedules.*;
    IF FOUND THEN
        PERFORM pg_notify('pgtask_schedule', 'changed');
    END IF;
END;
$$;


ALTER FUNCTION pgtask.set_schedule_paused(p_id uuid, p_paused boolean) OWNER TO ripresa;

--
-- Name: snapshot_task_retry_policy(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.snapshot_task_retry_policy() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
BEGIN
    IF NEW.retry_kind IS NULL THEN
        SELECT
            handler_policies.retry_kind,
            handler_policies.retry_base_delay_milliseconds,
            handler_policies.retry_factor,
            handler_policies.retry_max_delay_milliseconds
        INTO
            NEW.retry_kind,
            NEW.retry_base_delay_milliseconds,
            NEW.retry_factor,
            NEW.retry_max_delay_milliseconds
        FROM pgtask.handler_policies
        WHERE handler_policies.queue_name = NEW.queue_name
            AND handler_policies.task_name = NEW.task_name
            AND handler_policies.handler_version = NEW.handler_version;
    END IF;
    RETURN NEW;
END;
$$;


ALTER FUNCTION pgtask.snapshot_task_retry_policy() OWNER TO ripresa;

--
-- Name: spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamp with time zone, smallint, integer, jsonb); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.spawn_task(p_parent_task_id uuid, p_parent_attempt integer, p_parent_lease_token uuid, p_step_name text, p_occurrence integer, p_task_name text, p_payload jsonb, p_queue_name text, p_handler_version integer, p_run_at timestamp with time zone, p_priority smallint, p_max_attempts integer, p_headers jsonb) RETURNS TABLE(task_id uuid, created boolean)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    parent_handler_version integer;
    checkpoint_value jsonb;
    child_task_id uuid;
    child_created boolean;
    existing_parent uuid;
BEGIN
    SELECT tasks.handler_version
    INTO parent_handler_version
    FROM pgtask.tasks
    WHERE tasks.id = p_parent_task_id
        AND tasks.state = 'running'
        AND tasks.attempt = p_parent_attempt
        AND tasks.lease_token = p_parent_lease_token
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT checkpoints.value
    INTO checkpoint_value
    FROM pgtask.checkpoints
    WHERE checkpoints.task_id = p_parent_task_id
        AND checkpoints.handler_version = parent_handler_version
        AND checkpoints.step_name = p_step_name
        AND checkpoints.occurrence = p_occurrence;

    IF FOUND THEN
        child_task_id = (checkpoint_value->>'task_id')::uuid;
        UPDATE pgtask.tasks
        SET parent_task_id = p_parent_task_id
        WHERE id = child_task_id AND parent_task_id IS NULL;
        SELECT parent_task_id INTO existing_parent FROM pgtask.tasks WHERE id = child_task_id;
        IF existing_parent IS DISTINCT FROM p_parent_task_id THEN
            RAISE EXCEPTION 'spawn checkpoint does not reference a child of this task' USING ERRCODE = '23514';
        END IF;
        RETURN QUERY SELECT child_task_id, false;
        RETURN;
    END IF;

    SELECT enqueued.task_id, enqueued.created
    INTO child_task_id, child_created
    FROM pgtask.enqueue(
        p_task_name => p_task_name,
        p_payload => p_payload,
        p_queue_name => p_queue_name,
        p_handler_version => p_handler_version,
        p_run_at => p_run_at,
        p_priority => p_priority,
        p_max_attempts => p_max_attempts,
        p_idempotency_key => format(
            'pgtask:spawn:%s:%s:%s:%s',
            p_parent_task_id,
            parent_handler_version,
            p_step_name,
            p_occurrence
        ),
        p_headers => p_headers
    ) AS enqueued;

    IF EXISTS (
        WITH RECURSIVE ancestors AS (
            SELECT tasks.id, tasks.parent_task_id
            FROM pgtask.tasks
            WHERE tasks.id = p_parent_task_id
            UNION ALL
            SELECT tasks.id, tasks.parent_task_id
            FROM pgtask.tasks
            JOIN ancestors ON tasks.id = ancestors.parent_task_id
        )
        SELECT 1 FROM ancestors WHERE ancestors.id = child_task_id
    ) THEN
        RAISE EXCEPTION 'spawning this task would create an ownership cycle' USING ERRCODE = '23514';
    END IF;

    UPDATE pgtask.tasks
    SET parent_task_id = p_parent_task_id
    WHERE id = child_task_id AND parent_task_id IS NULL;
    SELECT parent_task_id INTO existing_parent FROM pgtask.tasks WHERE id = child_task_id;
    IF existing_parent IS DISTINCT FROM p_parent_task_id THEN
        RAISE EXCEPTION 'spawned task already belongs to another parent' USING ERRCODE = '23514';
    END IF;

    INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
    VALUES (
        p_parent_task_id,
        parent_handler_version,
        p_step_name,
        p_occurrence,
        jsonb_build_object('task_id', child_task_id)
    );
    RETURN QUERY SELECT child_task_id, child_created;
END;
$$;


ALTER FUNCTION pgtask.spawn_task(p_parent_task_id uuid, p_parent_attempt integer, p_parent_lease_token uuid, p_step_name text, p_occurrence integer, p_task_name text, p_payload jsonb, p_queue_name text, p_handler_version integer, p_run_at timestamp with time zone, p_priority smallint, p_max_attempts integer, p_headers jsonb) OWNER TO ripresa;

--
-- Name: storage_protocol_range(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.storage_protocol_range() RETURNS TABLE(minimum integer, maximum integer)
    LANGUAGE sql IMMUTABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT 1, 2;
$$;


ALTER FUNCTION pgtask.storage_protocol_range() OWNER TO ripresa;

--
-- Name: storage_protocol_version(); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.storage_protocol_version() RETURNS integer
    LANGUAGE sql IMMUTABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT 2;
$$;


ALTER FUNCTION pgtask.storage_protocol_version() OWNER TO ripresa;

--
-- Name: suspend_task(uuid, integer, uuid, text, integer, timestamp with time zone, bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.suspend_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_wake_at timestamp with time zone, p_delay_milliseconds bigint) RETURNS timestamp with time zone
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    target_handler_version integer;
    target_queue_name text;
    target_wake_at timestamptz;
BEGIN
    IF (p_wake_at IS NULL) = (p_delay_milliseconds IS NULL) THEN
        RAISE EXCEPTION 'provide exactly one wake time or delay' USING ERRCODE = '22023';
    END IF;
    IF p_delay_milliseconds IS NOT NULL AND p_delay_milliseconds < 0 THEN
        RAISE EXCEPTION 'sleep delay must not be negative' USING ERRCODE = '22023';
    END IF;

    SELECT handler_version, queue_name
    INTO target_handler_version, target_queue_name
    FROM pgtask.tasks
    WHERE id = p_task_id
        AND state = 'running'
        AND attempt = p_attempt
        AND lease_token = p_lease_token
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    target_wake_at = COALESCE(
        p_wake_at,
        statement_timestamp() + (p_delay_milliseconds * interval '1 millisecond')
    );

    INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
    VALUES (
        p_task_id,
        target_handler_version,
        p_step_name,
        p_occurrence,
        jsonb_build_object('wake_at', target_wake_at)
    )
    ON CONFLICT (task_id, handler_version, step_name, occurrence) DO NOTHING;

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    UPDATE pgtask.tasks
    SET state = 'pending',
        run_at = target_wake_at,
        lease_token = NULL,
        lease_owner = NULL,
        lease_expires_at = NULL,
        updated_at = statement_timestamp()
    WHERE id = p_task_id;

    UPDATE pgtask.attempts
    SET state = 'suspended', finished_at = statement_timestamp()
    WHERE task_id = p_task_id AND attempt = p_attempt;

    RETURN target_wake_at;
END;
$$;


ALTER FUNCTION pgtask.suspend_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_wake_at timestamp with time zone, p_delay_milliseconds bigint) OWNER TO ripresa;

--
-- Name: task_result(uuid); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.task_result(p_task_id uuid) RETURNS TABLE(state text, result jsonb, error jsonb, completed_at timestamp with time zone)
    LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
    SELECT tasks.state, tasks.result, tasks.error, tasks.completed_at
    FROM pgtask.tasks
    WHERE tasks.id = p_task_id;
$$;


ALTER FUNCTION pgtask.task_result(p_task_id uuid) OWNER TO ripresa;

--
-- Name: wait_for_result(uuid, integer, uuid, text, integer, uuid, bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.wait_for_result(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_result_task_id uuid, p_timeout_milliseconds bigint) RETURNS TABLE(status text, checkpoint jsonb)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    target_handler_version integer;
    result_state text;
    result_value jsonb;
    result_error jsonb;
    checkpoint_value jsonb;
BEGIN
    IF p_task_id = p_result_task_id THEN
        RAISE EXCEPTION 'a task cannot wait for its own result' USING ERRCODE = '22023';
    END IF;
    IF p_timeout_milliseconds IS NOT NULL AND p_timeout_milliseconds <= 0 THEN
        RAISE EXCEPTION 'result wait timeout must be positive' USING ERRCODE = '22023';
    END IF;

    SELECT handler_version
    INTO target_handler_version
    FROM pgtask.tasks
    WHERE id = p_task_id
        AND state = 'running'
        AND attempt = p_attempt
        AND lease_token = p_lease_token
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT value
    INTO checkpoint_value
    FROM pgtask.checkpoints
    WHERE task_id = p_task_id
        AND handler_version = target_handler_version
        AND step_name = p_step_name
        AND occurrence = p_occurrence;

    IF FOUND THEN
        RETURN QUERY SELECT 'ready'::text, checkpoint_value;
        RETURN;
    END IF;

    SELECT state, result, error
    INTO result_state, result_value, result_error
    FROM pgtask.tasks
    WHERE id = p_result_task_id AND parent_task_id = p_task_id
    FOR NO KEY UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'result task is not a direct child of this task' USING ERRCODE = '22023';
    END IF;

    IF result_state IN ('succeeded', 'failed', 'cancelled') THEN
        checkpoint_value = jsonb_build_object(
            'state', result_state,
            'result', result_value,
            'error', result_error
        );
        INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
        VALUES (p_task_id, target_handler_version, p_step_name, p_occurrence, checkpoint_value)
        ON CONFLICT (task_id, handler_version, step_name, occurrence)
        DO UPDATE SET value = checkpoints.value
        RETURNING value INTO checkpoint_value;
        RETURN QUERY SELECT 'ready'::text, checkpoint_value;
        RETURN;
    END IF;

    INSERT INTO pgtask.result_waits (
        task_id, handler_version, step_name, occurrence, result_task_id, timeout_at
    )
    VALUES (
        p_task_id,
        target_handler_version,
        p_step_name,
        p_occurrence,
        p_result_task_id,
        CASE
            WHEN p_timeout_milliseconds IS NULL THEN NULL
            ELSE statement_timestamp() + (p_timeout_milliseconds * interval '1 millisecond')
        END
    )
    ON CONFLICT (task_id, handler_version, step_name, occurrence) DO UPDATE
    SET result_task_id = EXCLUDED.result_task_id,
        timeout_at = EXCLUDED.timeout_at,
        created_at = EXCLUDED.created_at,
        resolved_at = NULL,
        outcome = NULL;

    UPDATE pgtask.tasks
    SET state = 'waiting',
        lease_token = NULL,
        lease_owner = NULL,
        lease_expires_at = NULL,
        updated_at = statement_timestamp()
    WHERE id = p_task_id;

    UPDATE pgtask.attempts
    SET state = 'suspended', finished_at = statement_timestamp()
    WHERE task_id = p_task_id AND attempt = p_attempt;

    IF p_timeout_milliseconds IS NOT NULL THEN
        PERFORM pg_notify('pgtask_wait', 'changed');
    END IF;
    RETURN QUERY SELECT 'waiting'::text, NULL::jsonb;
END;
$$;


ALTER FUNCTION pgtask.wait_for_result(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_result_task_id uuid, p_timeout_milliseconds bigint) OWNER TO ripresa;

--
-- Name: wait_for_signal(uuid, integer, uuid, text, integer, text, integer, bigint); Type: FUNCTION; Schema: pgtask; Owner: ripresa
--

CREATE FUNCTION pgtask.wait_for_signal(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_signal_name text, p_signal_occurrence integer, p_timeout_milliseconds bigint) RETURNS TABLE(status text, checkpoint jsonb)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'pgtask'
    AS $$
DECLARE
    target_handler_version integer;
    signal_value jsonb;
    checkpoint_value jsonb;
    timeout_at timestamptz;
BEGIN
    IF p_timeout_milliseconds IS NOT NULL AND p_timeout_milliseconds < 0 THEN
        RAISE EXCEPTION 'signal timeout must not be negative' USING ERRCODE = '22023';
    END IF;

    SELECT handler_version
    INTO target_handler_version
    FROM pgtask.tasks
    WHERE id = p_task_id
        AND state = 'running'
        AND attempt = p_attempt
        AND lease_token = p_lease_token
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT value
    INTO checkpoint_value
    FROM pgtask.checkpoints
    WHERE task_id = p_task_id
        AND handler_version = target_handler_version
        AND step_name = p_step_name
        AND occurrence = p_occurrence;

    IF FOUND THEN
        RETURN QUERY SELECT 'ready'::text, checkpoint_value;
        RETURN;
    END IF;

    SELECT value
    INTO signal_value
    FROM pgtask.signals
    WHERE task_id = p_task_id
        AND signal_name = p_signal_name
        AND occurrence = p_signal_occurrence;

    IF FOUND THEN
        INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
        VALUES (
            p_task_id,
            target_handler_version,
            p_step_name,
            p_occurrence,
            jsonb_build_object('outcome', 'signal', 'value', signal_value)
        )
        ON CONFLICT (task_id, handler_version, step_name, occurrence)
        DO UPDATE SET value = checkpoints.value
        RETURNING value INTO checkpoint_value;
        RETURN QUERY SELECT 'ready'::text, checkpoint_value;
        RETURN;
    END IF;

    timeout_at = CASE
        WHEN p_timeout_milliseconds IS NULL THEN NULL
        ELSE statement_timestamp() + (p_timeout_milliseconds * interval '1 millisecond')
    END;

    INSERT INTO pgtask.waits (
        task_id, handler_version, step_name, occurrence, signal_name, signal_occurrence, timeout_at
    )
    VALUES (
        p_task_id, target_handler_version, p_step_name, p_occurrence, p_signal_name, p_signal_occurrence, timeout_at
    )
    ON CONFLICT (task_id, handler_version, step_name, occurrence) DO UPDATE
    SET signal_name = EXCLUDED.signal_name,
        signal_occurrence = EXCLUDED.signal_occurrence,
        timeout_at = EXCLUDED.timeout_at,
        created_at = EXCLUDED.created_at,
        resolved_at = NULL,
        outcome = NULL;

    UPDATE pgtask.tasks
    SET state = 'waiting',
        lease_token = NULL,
        lease_owner = NULL,
        lease_expires_at = NULL,
        updated_at = statement_timestamp()
    WHERE id = p_task_id;

    UPDATE pgtask.attempts
    SET state = 'suspended', finished_at = statement_timestamp()
    WHERE task_id = p_task_id AND attempt = p_attempt;

    PERFORM pg_notify('pgtask_wait', 'changed');
    RETURN QUERY SELECT 'waiting'::text, NULL::jsonb;
END;
$$;


ALTER FUNCTION pgtask.wait_for_signal(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_signal_name text, p_signal_occurrence integer, p_timeout_milliseconds bigint) OWNER TO ripresa;

--
-- Name: administrator_audit; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.administrator_audit (
    id bigint NOT NULL,
    actor text NOT NULL,
    action text NOT NULL,
    task_id uuid,
    schedule_id uuid,
    occurred_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    CONSTRAINT administrator_audit_action_check CHECK ((action = ANY (ARRAY['task.cancel'::text, 'task.retry'::text, 'schedule.pause'::text, 'schedule.resume'::text]))),
    CONSTRAINT administrator_audit_actor_check CHECK (((actor <> ''::text) AND (octet_length(actor) <= 255))),
    CONSTRAINT administrator_audit_check CHECK (((((task_id IS NOT NULL))::integer + ((schedule_id IS NOT NULL))::integer) = 1))
);


ALTER TABLE pgtask.administrator_audit OWNER TO ripresa;

--
-- Name: administrator_audit_id_seq; Type: SEQUENCE; Schema: pgtask; Owner: ripresa
--

ALTER TABLE pgtask.administrator_audit ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME pgtask.administrator_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: administrator_audit_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.administrator_audit_view AS
 SELECT id,
    actor,
    action,
    task_id,
    schedule_id,
    occurred_at
   FROM pgtask.administrator_audit;


ALTER VIEW pgtask.administrator_audit_view OWNER TO ripresa;

--
-- Name: attempts; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.attempts (
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    lease_token uuid NOT NULL,
    worker_id uuid NOT NULL,
    state text DEFAULT 'running'::text NOT NULL,
    started_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    finished_at timestamp with time zone,
    error jsonb,
    CONSTRAINT attempts_attempt_check CHECK ((attempt > 0)),
    CONSTRAINT attempts_error_size_check CHECK (((error IS NULL) OR (octet_length((error)::text) <= 262144))),
    CONSTRAINT attempts_state_check CHECK ((state = ANY (ARRAY['running'::text, 'succeeded'::text, 'failed'::text, 'lost'::text, 'cancelled'::text, 'suspended'::text, 'released'::text])))
);


ALTER TABLE pgtask.attempts OWNER TO ripresa;

--
-- Name: attempt_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.attempt_view WITH (security_barrier='true') AS
 SELECT task_id,
    attempt,
    lease_token,
    worker_id,
    state,
    started_at,
    finished_at,
    error
   FROM pgtask.attempts;


ALTER VIEW pgtask.attempt_view OWNER TO ripresa;

--
-- Name: checkpoint_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.checkpoint_view WITH (security_barrier='true') AS
 SELECT task_id,
    handler_version,
    step_name,
    occurrence,
    value,
    created_at
   FROM pgtask.checkpoints;


ALTER VIEW pgtask.checkpoint_view OWNER TO ripresa;

--
-- Name: handler_policies; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.handler_policies (
    queue_name text NOT NULL,
    task_name text NOT NULL,
    handler_version integer NOT NULL,
    retry_kind text NOT NULL,
    retry_base_delay_milliseconds bigint,
    retry_factor integer,
    retry_max_delay_milliseconds bigint,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    CONSTRAINT handler_policies_check CHECK ((((retry_kind = 'never'::text) AND (retry_base_delay_milliseconds IS NULL) AND (retry_factor IS NULL) AND (retry_max_delay_milliseconds IS NULL)) OR ((retry_kind = 'fixed'::text) AND (retry_base_delay_milliseconds >= 0) AND (retry_factor IS NULL) AND (retry_max_delay_milliseconds IS NULL)) OR ((retry_kind = 'exponential'::text) AND (retry_base_delay_milliseconds >= 0) AND (retry_factor > 0) AND (retry_max_delay_milliseconds >= retry_base_delay_milliseconds)))),
    CONSTRAINT handler_policies_handler_version_check CHECK ((handler_version > 0))
);


ALTER TABLE pgtask.handler_policies OWNER TO ripresa;

--
-- Name: handler_policy_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.handler_policy_view WITH (security_barrier='true') AS
 SELECT queue_name,
    task_name,
    handler_version,
    retry_kind,
    retry_base_delay_milliseconds,
    retry_factor,
    retry_max_delay_milliseconds,
    created_at
   FROM pgtask.handler_policies;


ALTER VIEW pgtask.handler_policy_view OWNER TO ripresa;

--
-- Name: idempotency_keys; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.idempotency_keys (
    queue_name text NOT NULL,
    idempotency_key text NOT NULL,
    task_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    expires_at timestamp with time zone
);


ALTER TABLE pgtask.idempotency_keys OWNER TO ripresa;

--
-- Name: queue_overview; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.queue_overview AS
SELECT
    NULL::text AS name,
    NULL::bigint AS terminal_retention_seconds,
    NULL::timestamp with time zone AS paused_at,
    NULL::timestamp with time zone AS created_at,
    NULL::timestamp with time zone AS updated_at,
    NULL::bigint AS pending_count,
    NULL::bigint AS running_count,
    NULL::bigint AS waiting_count,
    NULL::bigint AS terminal_count,
    NULL::bigint AS ready_count,
    NULL::bigint AS routable_count,
    NULL::bigint AS unroutable_count,
    NULL::bigint AS idempotency_retention_seconds,
    NULL::bigint AS max_outstanding_tasks,
    NULL::bigint AS starvation_timeout_seconds,
    NULL::bigint AS outstanding_count;


ALTER VIEW pgtask.queue_overview OWNER TO ripresa;

--
-- Name: result_waits; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.result_waits (
    task_id uuid NOT NULL,
    handler_version integer NOT NULL,
    step_name text NOT NULL,
    occurrence integer NOT NULL,
    result_task_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    resolved_at timestamp with time zone,
    outcome text,
    timeout_at timestamp with time zone,
    CONSTRAINT result_waits_check CHECK ((task_id <> result_task_id)),
    CONSTRAINT result_waits_handler_version_check CHECK ((handler_version > 0)),
    CONSTRAINT result_waits_occurrence_check CHECK ((occurrence >= 0)),
    CONSTRAINT result_waits_outcome_check CHECK ((outcome = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text, 'timeout'::text]))),
    CONSTRAINT result_waits_step_name_check CHECK (((step_name <> ''::text) AND (octet_length(step_name) <= 255) AND (step_name ~ '^[A-Za-z0-9._:-]+$'::text)))
);


ALTER TABLE pgtask.result_waits OWNER TO ripresa;

--
-- Name: result_wait_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.result_wait_view WITH (security_barrier='true') AS
 SELECT task_id,
    handler_version,
    step_name,
    occurrence,
    result_task_id,
    created_at,
    resolved_at,
    outcome,
    timeout_at
   FROM pgtask.result_waits;


ALTER VIEW pgtask.result_wait_view OWNER TO ripresa;

--
-- Name: schedule_occurrence_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.schedule_occurrence_view WITH (security_barrier='true') AS
 SELECT schedule_id,
    scheduled_for,
    id AS task_id,
    state,
    created_at,
    completed_at
   FROM pgtask.tasks
  WHERE (schedule_id IS NOT NULL);


ALTER VIEW pgtask.schedule_occurrence_view OWNER TO ripresa;

--
-- Name: schedule_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.schedule_view WITH (security_barrier='true') AS
 SELECT id,
    name,
    kind,
    interval_milliseconds,
    cron_expression,
    misfire_policy,
    catch_up_limit,
    queue_name,
    task_name,
    handler_version,
    payload,
    headers,
    priority,
    max_attempts,
    next_run_at,
    paused_at,
    created_at,
    updated_at
   FROM pgtask.schedules;


ALTER VIEW pgtask.schedule_view OWNER TO ripresa;

--
-- Name: signal_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.signal_view WITH (security_barrier='true') AS
 SELECT task_id,
    signal_name,
    occurrence,
    value,
    created_at
   FROM pgtask.signals;


ALTER VIEW pgtask.signal_view OWNER TO ripresa;

--
-- Name: task_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.task_view WITH (security_barrier='true') AS
 SELECT id,
    queue_name,
    task_name,
    handler_version,
    payload,
    headers,
    state,
    priority,
    run_at,
    attempt,
    max_attempts,
    lease_token,
    lease_owner,
    lease_expires_at,
    cancel_requested_at,
    idempotency_key,
    created_at,
    updated_at,
    completed_at,
    result,
    error,
    schedule_id,
    scheduled_for,
    parent_task_id,
    retry_kind,
    retry_base_delay_milliseconds,
    retry_factor,
    retry_max_delay_milliseconds
   FROM pgtask.tasks;


ALTER VIEW pgtask.task_view OWNER TO ripresa;

--
-- Name: waits; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.waits (
    task_id uuid NOT NULL,
    handler_version integer NOT NULL,
    step_name text NOT NULL,
    occurrence integer NOT NULL,
    signal_name text NOT NULL,
    signal_occurrence integer NOT NULL,
    timeout_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    resolved_at timestamp with time zone,
    outcome text,
    CONSTRAINT waits_handler_version_check CHECK ((handler_version > 0)),
    CONSTRAINT waits_occurrence_check CHECK ((occurrence >= 0)),
    CONSTRAINT waits_outcome_check CHECK ((outcome = ANY (ARRAY['signal'::text, 'timeout'::text, 'cancelled'::text]))),
    CONSTRAINT waits_signal_name_check CHECK (((signal_name <> ''::text) AND (octet_length(signal_name) <= 255) AND (signal_name ~ '^[A-Za-z0-9._:-]+$'::text))),
    CONSTRAINT waits_signal_occurrence_check CHECK ((signal_occurrence >= 0)),
    CONSTRAINT waits_step_name_check CHECK (((step_name <> ''::text) AND (octet_length(step_name) <= 255) AND (step_name ~ '^[A-Za-z0-9._:-]+$'::text)))
);


ALTER TABLE pgtask.waits OWNER TO ripresa;

--
-- Name: wait_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.wait_view WITH (security_barrier='true') AS
 SELECT task_id,
    handler_version,
    step_name,
    occurrence,
    signal_name,
    signal_occurrence,
    timeout_at,
    created_at,
    resolved_at,
    outcome
   FROM pgtask.waits;


ALTER VIEW pgtask.wait_view OWNER TO ripresa;

--
-- Name: worker_capabilities; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.worker_capabilities (
    worker_id uuid NOT NULL,
    task_name text NOT NULL,
    handler_version integer NOT NULL,
    CONSTRAINT worker_capabilities_handler_version_check CHECK ((handler_version > 0))
);


ALTER TABLE pgtask.worker_capabilities OWNER TO ripresa;

--
-- Name: worker_capability_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.worker_capability_view WITH (security_barrier='true') AS
 SELECT worker_id,
    task_name,
    handler_version
   FROM pgtask.worker_capabilities;


ALTER VIEW pgtask.worker_capability_view OWNER TO ripresa;

--
-- Name: workers; Type: TABLE; Schema: pgtask; Owner: ripresa
--

CREATE TABLE pgtask.workers (
    id uuid NOT NULL,
    queue_name text NOT NULL,
    version text NOT NULL,
    draining boolean DEFAULT false NOT NULL,
    started_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    heartbeat_at timestamp with time zone DEFAULT statement_timestamp() NOT NULL,
    expires_at timestamp with time zone NOT NULL
);


ALTER TABLE pgtask.workers OWNER TO ripresa;

--
-- Name: worker_view; Type: VIEW; Schema: pgtask; Owner: ripresa
--

CREATE VIEW pgtask.worker_view WITH (security_barrier='true') AS
 SELECT id,
    queue_name,
    version,
    draining,
    started_at,
    heartbeat_at,
    expires_at,
    (expires_at > statement_timestamp()) AS live
   FROM pgtask.workers;


ALTER VIEW pgtask.worker_view OWNER TO ripresa;

--
-- Name: administrator_audit administrator_audit_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.administrator_audit
    ADD CONSTRAINT administrator_audit_pkey PRIMARY KEY (id);


--
-- Name: attempts attempts_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.attempts
    ADD CONSTRAINT attempts_pkey PRIMARY KEY (task_id, attempt);


--
-- Name: checkpoints checkpoints_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.checkpoints
    ADD CONSTRAINT checkpoints_pkey PRIMARY KEY (task_id, handler_version, step_name, occurrence);


--
-- Name: handler_policies handler_policies_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.handler_policies
    ADD CONSTRAINT handler_policies_pkey PRIMARY KEY (queue_name, task_name, handler_version);


--
-- Name: idempotency_keys idempotency_keys_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.idempotency_keys
    ADD CONSTRAINT idempotency_keys_pkey PRIMARY KEY (queue_name, idempotency_key);


--
-- Name: queues queues_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.queues
    ADD CONSTRAINT queues_pkey PRIMARY KEY (name);


--
-- Name: result_waits result_waits_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.result_waits
    ADD CONSTRAINT result_waits_pkey PRIMARY KEY (task_id, handler_version, step_name, occurrence);


--
-- Name: schedules schedules_name_key; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.schedules
    ADD CONSTRAINT schedules_name_key UNIQUE (name);


--
-- Name: schedules schedules_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.schedules
    ADD CONSTRAINT schedules_pkey PRIMARY KEY (id);


--
-- Name: signals signals_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.signals
    ADD CONSTRAINT signals_pkey PRIMARY KEY (task_id, signal_name, occurrence);


--
-- Name: tasks tasks_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.tasks
    ADD CONSTRAINT tasks_pkey PRIMARY KEY (id);


--
-- Name: waits waits_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.waits
    ADD CONSTRAINT waits_pkey PRIMARY KEY (task_id, handler_version, step_name, occurrence);


--
-- Name: worker_capabilities worker_capabilities_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.worker_capabilities
    ADD CONSTRAINT worker_capabilities_pkey PRIMARY KEY (worker_id, task_name, handler_version);


--
-- Name: workers workers_pkey; Type: CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.workers
    ADD CONSTRAINT workers_pkey PRIMARY KEY (id);


--
-- Name: administrator_audit_schedule_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX administrator_audit_schedule_idx ON pgtask.administrator_audit USING btree (schedule_id, occurred_at DESC) WHERE (schedule_id IS NOT NULL);


--
-- Name: administrator_audit_task_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX administrator_audit_task_idx ON pgtask.administrator_audit USING btree (task_id, occurred_at DESC) WHERE (task_id IS NOT NULL);


--
-- Name: idempotency_keys_expiry_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX idempotency_keys_expiry_idx ON pgtask.idempotency_keys USING btree (queue_name, expires_at, idempotency_key) WHERE (expires_at IS NOT NULL);


--
-- Name: result_waits_active_task_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE UNIQUE INDEX result_waits_active_task_idx ON pgtask.result_waits USING btree (task_id) WHERE (resolved_at IS NULL);


--
-- Name: result_waits_result_task_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX result_waits_result_task_idx ON pgtask.result_waits USING btree (result_task_id);


--
-- Name: result_waits_target_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX result_waits_target_idx ON pgtask.result_waits USING btree (result_task_id, task_id) WHERE (resolved_at IS NULL);


--
-- Name: result_waits_timeout_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX result_waits_timeout_idx ON pgtask.result_waits USING btree (timeout_at, task_id) WHERE ((resolved_at IS NULL) AND (timeout_at IS NOT NULL));


--
-- Name: schedules_due_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX schedules_due_idx ON pgtask.schedules USING btree (next_run_at, id) WHERE (paused_at IS NULL);


--
-- Name: tasks_claim_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX tasks_claim_idx ON pgtask.tasks USING btree (queue_name, priority DESC, run_at, id) WHERE (state = 'pending'::text);


--
-- Name: tasks_expired_lease_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX tasks_expired_lease_idx ON pgtask.tasks USING btree (queue_name, lease_expires_at, id) WHERE (state = 'running'::text);


--
-- Name: tasks_oldest_ready_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX tasks_oldest_ready_idx ON pgtask.tasks USING btree (queue_name, run_at, id) WHERE (state = 'pending'::text);


--
-- Name: tasks_outstanding_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX tasks_outstanding_idx ON pgtask.tasks USING btree (queue_name, id) WHERE (state = ANY (ARRAY['pending'::text, 'running'::text, 'waiting'::text]));


--
-- Name: tasks_parent_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX tasks_parent_idx ON pgtask.tasks USING btree (parent_task_id, id) WHERE (parent_task_id IS NOT NULL);


--
-- Name: tasks_pending_capability_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX tasks_pending_capability_idx ON pgtask.tasks USING btree (queue_name, task_name, handler_version, priority DESC, run_at, id) WHERE (state = 'pending'::text);


--
-- Name: tasks_schedule_occurrence_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE UNIQUE INDEX tasks_schedule_occurrence_idx ON pgtask.tasks USING btree (schedule_id, scheduled_for) WHERE (schedule_id IS NOT NULL);


--
-- Name: tasks_terminal_retention_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX tasks_terminal_retention_idx ON pgtask.tasks USING btree (queue_name, completed_at, id) WHERE (state = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text]));


--
-- Name: waits_active_task_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE UNIQUE INDEX waits_active_task_idx ON pgtask.waits USING btree (task_id) WHERE (resolved_at IS NULL);


--
-- Name: waits_timeout_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX waits_timeout_idx ON pgtask.waits USING btree (timeout_at, task_id) WHERE ((resolved_at IS NULL) AND (timeout_at IS NOT NULL));


--
-- Name: workers_expiry_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX workers_expiry_idx ON pgtask.workers USING btree (expires_at, id);


--
-- Name: workers_queue_expiry_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX workers_queue_expiry_idx ON pgtask.workers USING btree (queue_name, expires_at);


--
-- Name: workers_started_idx; Type: INDEX; Schema: pgtask; Owner: ripresa
--

CREATE INDEX workers_started_idx ON pgtask.workers USING btree (started_at DESC, id DESC);


--
-- Name: queue_overview _RETURN; Type: RULE; Schema: pgtask; Owner: ripresa
--

CREATE OR REPLACE VIEW pgtask.queue_overview WITH (security_barrier='true') AS
 SELECT queues.name,
    queues.terminal_retention_seconds,
    queues.paused_at,
    queues.created_at,
    queues.updated_at,
    count(tasks.id) FILTER (WHERE (tasks.state = 'pending'::text)) AS pending_count,
    count(tasks.id) FILTER (WHERE (tasks.state = 'running'::text)) AS running_count,
    count(tasks.id) FILTER (WHERE (tasks.state = 'waiting'::text)) AS waiting_count,
    count(tasks.id) FILTER (WHERE (tasks.state = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text]))) AS terminal_count,
    count(tasks.id) FILTER (WHERE ((tasks.state = 'pending'::text) AND (tasks.run_at <= statement_timestamp()) AND (queues.paused_at IS NULL))) AS ready_count,
    count(tasks.id) FILTER (WHERE ((tasks.state = 'pending'::text) AND (tasks.run_at <= statement_timestamp()) AND (queues.paused_at IS NULL) AND (EXISTS ( SELECT 1
           FROM (pgtask.workers
             JOIN pgtask.worker_capabilities ON ((worker_capabilities.worker_id = workers.id)))
          WHERE ((workers.queue_name = tasks.queue_name) AND (workers.draining = false) AND (workers.expires_at > statement_timestamp()) AND (worker_capabilities.task_name = tasks.task_name) AND (worker_capabilities.handler_version = tasks.handler_version)))))) AS routable_count,
    count(tasks.id) FILTER (WHERE ((tasks.state = 'pending'::text) AND (tasks.run_at <= statement_timestamp()) AND (queues.paused_at IS NULL) AND (NOT (EXISTS ( SELECT 1
           FROM (pgtask.workers
             JOIN pgtask.worker_capabilities ON ((worker_capabilities.worker_id = workers.id)))
          WHERE ((workers.queue_name = tasks.queue_name) AND (workers.draining = false) AND (workers.expires_at > statement_timestamp()) AND (worker_capabilities.task_name = tasks.task_name) AND (worker_capabilities.handler_version = tasks.handler_version))))))) AS unroutable_count,
    queues.idempotency_retention_seconds,
    queues.max_outstanding_tasks,
    queues.starvation_timeout_seconds,
    count(tasks.id) FILTER (WHERE (tasks.state = ANY (ARRAY['pending'::text, 'running'::text, 'waiting'::text]))) AS outstanding_count
   FROM (pgtask.queues
     LEFT JOIN pgtask.tasks ON ((tasks.queue_name = queues.name)))
  GROUP BY queues.name;


--
-- Name: queues queues_notify_resumed_shard; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER queues_notify_resumed_shard AFTER UPDATE OF paused_at ON pgtask.queues FOR EACH ROW EXECUTE FUNCTION pgtask.notify_resumed_queue_shard();


--
-- Name: tasks tasks_cancel_owned_children; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_cancel_owned_children AFTER UPDATE OF state ON pgtask.tasks FOR EACH ROW WHEN (((old.state <> ALL (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])) AND (new.state = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])))) EXECUTE FUNCTION pgtask.cancel_owned_children();


--
-- Name: tasks tasks_manage_idempotency_key; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_manage_idempotency_key AFTER UPDATE OF state ON pgtask.tasks FOR EACH ROW EXECUTE FUNCTION pgtask.manage_idempotency_key();


--
-- Name: tasks tasks_notify_ready_shard; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_notify_ready_shard AFTER INSERT OR UPDATE OF state, run_at, queue_name ON pgtask.tasks FOR EACH ROW EXECUTE FUNCTION pgtask.notify_ready_shard();


--
-- Name: tasks tasks_notify_result_shard; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_notify_result_shard AFTER UPDATE OF state ON pgtask.tasks FOR EACH ROW WHEN (((old.state <> ALL (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])) AND (new.state = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])))) EXECUTE FUNCTION pgtask.notify_result_shard();


--
-- Name: tasks tasks_preserve_deleted_idempotency_key; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_preserve_deleted_idempotency_key AFTER DELETE ON pgtask.tasks FOR EACH ROW EXECUTE FUNCTION pgtask.preserve_deleted_idempotency_key();


--
-- Name: tasks tasks_queue_capacity; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_queue_capacity BEFORE INSERT OR UPDATE OF state ON pgtask.tasks FOR EACH ROW EXECUTE FUNCTION pgtask.enforce_queue_capacity();


--
-- Name: tasks tasks_resolve_result; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_resolve_result AFTER UPDATE OF state ON pgtask.tasks FOR EACH ROW WHEN (((old.state <> ALL (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])) AND (new.state = ANY (ARRAY['succeeded'::text, 'failed'::text, 'cancelled'::text])))) EXECUTE FUNCTION pgtask.resolve_task_result();


--
-- Name: tasks tasks_snapshot_retry_policy; Type: TRIGGER; Schema: pgtask; Owner: ripresa
--

CREATE TRIGGER tasks_snapshot_retry_policy BEFORE INSERT ON pgtask.tasks FOR EACH ROW EXECUTE FUNCTION pgtask.snapshot_task_retry_policy();


--
-- Name: attempts attempts_task_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.attempts
    ADD CONSTRAINT attempts_task_id_fkey FOREIGN KEY (task_id) REFERENCES pgtask.tasks(id) ON DELETE CASCADE;


--
-- Name: checkpoints checkpoints_task_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.checkpoints
    ADD CONSTRAINT checkpoints_task_id_fkey FOREIGN KEY (task_id) REFERENCES pgtask.tasks(id) ON DELETE CASCADE;


--
-- Name: handler_policies handler_policies_queue_name_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.handler_policies
    ADD CONSTRAINT handler_policies_queue_name_fkey FOREIGN KEY (queue_name) REFERENCES pgtask.queues(name) ON DELETE CASCADE;


--
-- Name: idempotency_keys idempotency_keys_queue_name_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.idempotency_keys
    ADD CONSTRAINT idempotency_keys_queue_name_fkey FOREIGN KEY (queue_name) REFERENCES pgtask.queues(name) ON DELETE CASCADE;


--
-- Name: result_waits result_waits_result_task_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.result_waits
    ADD CONSTRAINT result_waits_result_task_id_fkey FOREIGN KEY (result_task_id) REFERENCES pgtask.tasks(id) ON DELETE CASCADE;


--
-- Name: result_waits result_waits_task_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.result_waits
    ADD CONSTRAINT result_waits_task_id_fkey FOREIGN KEY (task_id) REFERENCES pgtask.tasks(id) ON DELETE CASCADE;


--
-- Name: schedules schedules_queue_name_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.schedules
    ADD CONSTRAINT schedules_queue_name_fkey FOREIGN KEY (queue_name) REFERENCES pgtask.queues(name);


--
-- Name: signals signals_task_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.signals
    ADD CONSTRAINT signals_task_id_fkey FOREIGN KEY (task_id) REFERENCES pgtask.tasks(id) ON DELETE CASCADE;


--
-- Name: tasks tasks_parent_task_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.tasks
    ADD CONSTRAINT tasks_parent_task_id_fkey FOREIGN KEY (parent_task_id) REFERENCES pgtask.tasks(id) ON DELETE SET NULL;


--
-- Name: tasks tasks_queue_name_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.tasks
    ADD CONSTRAINT tasks_queue_name_fkey FOREIGN KEY (queue_name) REFERENCES pgtask.queues(name);


--
-- Name: waits waits_task_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.waits
    ADD CONSTRAINT waits_task_id_fkey FOREIGN KEY (task_id) REFERENCES pgtask.tasks(id) ON DELETE CASCADE;


--
-- Name: worker_capabilities worker_capabilities_worker_id_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.worker_capabilities
    ADD CONSTRAINT worker_capabilities_worker_id_fkey FOREIGN KEY (worker_id) REFERENCES pgtask.workers(id) ON DELETE CASCADE;


--
-- Name: workers workers_queue_name_fkey; Type: FK CONSTRAINT; Schema: pgtask; Owner: ripresa
--

ALTER TABLE ONLY pgtask.workers
    ADD CONSTRAINT workers_queue_name_fkey FOREIGN KEY (queue_name) REFERENCES pgtask.queues(name);


--
-- Name: FUNCTION admin_cancel_task(p_task_id uuid, p_actor text); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.admin_cancel_task(p_task_id uuid, p_actor text) FROM PUBLIC;


--
-- Name: FUNCTION admin_retry_task(p_task_id uuid, p_actor text); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.admin_retry_task(p_task_id uuid, p_actor text) FROM PUBLIC;


--
-- Name: FUNCTION admin_set_schedule_paused(p_schedule_id uuid, p_paused boolean, p_actor text); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.admin_set_schedule_paused(p_schedule_id uuid, p_paused boolean, p_actor text) FROM PUBLIC;


--
-- Name: FUNCTION cancel_owned_children(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.cancel_owned_children() FROM PUBLIC;


--
-- Name: FUNCTION cancel_task(p_task_id uuid); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.cancel_task(p_task_id uuid) FROM PUBLIC;


--
-- Name: FUNCTION claim(p_queue_name text, p_worker_id uuid, p_task_names text[], p_handler_versions integer[], p_limit integer, p_lease_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.claim(p_queue_name text, p_worker_id uuid, p_task_names text[], p_handler_versions integer[], p_limit integer, p_lease_milliseconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION claim_due_schedules(p_limit integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.claim_due_schedules(p_limit integer) FROM PUBLIC;


--
-- Name: FUNCTION commit_checkpoint(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_value jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.commit_checkpoint(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_value jsonb) FROM PUBLIC;


--
-- Name: FUNCTION complete_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_result jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.complete_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_result jsonb) FROM PUBLIC;


--
-- Name: FUNCTION complete_tasks(p_completions jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.complete_tasks(p_completions jsonb) FROM PUBLIC;


--
-- Name: FUNCTION configure_grants(p_owner regrole, p_producer regrole, p_worker regrole, p_observer regrole, p_administrator regrole); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.configure_grants(p_owner regrole, p_producer regrole, p_worker regrole, p_observer regrole, p_administrator regrole) FROM PUBLIC;


--
-- Name: FUNCTION delete_expired_idempotency_keys(p_queue_name text, p_limit integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.delete_expired_idempotency_keys(p_queue_name text, p_limit integer) FROM PUBLIC;


--
-- Name: FUNCTION delete_expired_terminal(p_queue_name text, p_limit integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.delete_expired_terminal(p_queue_name text, p_limit integer) FROM PUBLIC;


--
-- Name: FUNCTION delete_expired_workers(p_grace_milliseconds bigint, p_limit integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.delete_expired_workers(p_grace_milliseconds bigint, p_limit integer) FROM PUBLIC;


--
-- Name: FUNCTION delete_schedule(p_id uuid); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.delete_schedule(p_id uuid) FROM PUBLIC;


--
-- Name: FUNCTION emit_signal(p_task_id uuid, p_signal_name text, p_occurrence integer, p_value jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.emit_signal(p_task_id uuid, p_signal_name text, p_occurrence integer, p_value jsonb) FROM PUBLIC;


--
-- Name: FUNCTION enforce_queue_capacity(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.enforce_queue_capacity() FROM PUBLIC;


--
-- Name: FUNCTION enqueue(p_task_name text, p_payload jsonb, p_queue_name text, p_handler_version integer, p_run_at timestamp with time zone, p_priority smallint, p_max_attempts integer, p_idempotency_key text, p_headers jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.enqueue(p_task_name text, p_payload jsonb, p_queue_name text, p_handler_version integer, p_run_at timestamp with time zone, p_priority smallint, p_max_attempts integer, p_idempotency_key text, p_headers jsonb) FROM PUBLIC;


--
-- Name: FUNCTION enqueue_many(p_tasks jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.enqueue_many(p_tasks jsonb) FROM PUBLIC;


--
-- Name: FUNCTION ensure_queue_for_task(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.ensure_queue_for_task() FROM PUBLIC;


--
-- Name: FUNCTION fail_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_error jsonb, p_retry_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.fail_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_error jsonb, p_retry_milliseconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION fail_tasks(p_failures jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.fail_tasks(p_failures jsonb) FROM PUBLIC;


--
-- Name: FUNCTION get_checkpoint(p_task_id uuid, p_handler_version integer, p_step_name text, p_occurrence integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.get_checkpoint(p_task_id uuid, p_handler_version integer, p_step_name text, p_occurrence integer) FROM PUBLIC;


--
-- Name: FUNCTION get_schedule(p_id uuid); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.get_schedule(p_id uuid) FROM PUBLIC;


--
-- Name: FUNCTION get_task(p_task_id uuid); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.get_task(p_task_id uuid) FROM PUBLIC;


--
-- Name: FUNCTION heartbeat_worker(p_worker_id uuid, p_ttl_milliseconds bigint, p_draining boolean); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.heartbeat_worker(p_worker_id uuid, p_ttl_milliseconds bigint, p_draining boolean) FROM PUBLIC;


--
-- Name: FUNCTION live_worker_count(p_queue_name text); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.live_worker_count(p_queue_name text) FROM PUBLIC;


--
-- Name: FUNCTION manage_idempotency_key(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.manage_idempotency_key() FROM PUBLIC;


--
-- Name: FUNCTION materialize_schedule(p_id uuid, p_expected_next_run_at timestamp with time zone, p_occurrences timestamp with time zone[], p_next_run_at timestamp with time zone); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.materialize_schedule(p_id uuid, p_expected_next_run_at timestamp with time zone, p_occurrences timestamp with time zone[], p_next_run_at timestamp with time zone) FROM PUBLIC;


--
-- Name: FUNCTION next_schedule_delay_milliseconds(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.next_schedule_delay_milliseconds() FROM PUBLIC;


--
-- Name: FUNCTION next_task_delay_milliseconds(p_queue_name text, p_task_names text[], p_handler_versions integer[]); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.next_task_delay_milliseconds(p_queue_name text, p_task_names text[], p_handler_versions integer[]) FROM PUBLIC;


--
-- Name: FUNCTION next_wait_delay_milliseconds(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.next_wait_delay_milliseconds() FROM PUBLIC;


--
-- Name: FUNCTION notify_ready_shard(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.notify_ready_shard() FROM PUBLIC;


--
-- Name: FUNCTION notify_result_shard(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.notify_result_shard() FROM PUBLIC;


--
-- Name: FUNCTION notify_resumed_queue_shard(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.notify_resumed_queue_shard() FROM PUBLIC;


--
-- Name: FUNCTION preserve_deleted_idempotency_key(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.preserve_deleted_idempotency_key() FROM PUBLIC;


--
-- Name: FUNCTION put_queue(p_name text, p_terminal_retention_seconds bigint, p_idempotency_retention_seconds bigint, p_max_outstanding_tasks bigint, p_starvation_timeout_seconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.put_queue(p_name text, p_terminal_retention_seconds bigint, p_idempotency_retention_seconds bigint, p_max_outstanding_tasks bigint, p_starvation_timeout_seconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION put_schedule(p_id uuid, p_name text, p_kind text, p_interval_milliseconds bigint, p_cron_expression text, p_misfire_policy text, p_catch_up_limit integer, p_queue_name text, p_task_name text, p_handler_version integer, p_payload jsonb, p_headers jsonb, p_priority smallint, p_max_attempts integer, p_next_run_at timestamp with time zone); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.put_schedule(p_id uuid, p_name text, p_kind text, p_interval_milliseconds bigint, p_cron_expression text, p_misfire_policy text, p_catch_up_limit integer, p_queue_name text, p_task_name text, p_handler_version integer, p_payload jsonb, p_headers jsonb, p_priority smallint, p_max_attempts integer, p_next_run_at timestamp with time zone) FROM PUBLIC;


--
-- Name: FUNCTION queue_demand(p_queue_name text, p_task_names text[], p_handler_versions integer[]); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.queue_demand(p_queue_name text, p_task_names text[], p_handler_versions integer[]) FROM PUBLIC;


--
-- Name: FUNCTION ready_channel(p_queue_name text); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.ready_channel(p_queue_name text) FROM PUBLIC;


--
-- Name: FUNCTION recover_expired(p_queue_name text, p_limit integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.recover_expired(p_queue_name text, p_limit integer) FROM PUBLIC;


--
-- Name: FUNCTION recover_result_wait_timeouts(p_limit integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.recover_result_wait_timeouts(p_limit integer) FROM PUBLIC;


--
-- Name: FUNCTION recover_wait_timeouts(p_limit integer); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.recover_wait_timeouts(p_limit integer) FROM PUBLIC;


--
-- Name: FUNCTION register_worker(p_worker_id uuid, p_queue_name text, p_version text, p_task_names text[], p_handler_versions integer[], p_retry_kinds text[], p_retry_base_delay_milliseconds bigint[], p_retry_factors integer[], p_retry_max_delay_milliseconds bigint[], p_ttl_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.register_worker(p_worker_id uuid, p_queue_name text, p_version text, p_task_names text[], p_handler_versions integer[], p_retry_kinds text[], p_retry_base_delay_milliseconds bigint[], p_retry_factors integer[], p_retry_max_delay_milliseconds bigint[], p_ttl_milliseconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION release_tasks(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[]); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.release_tasks(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[]) FROM PUBLIC;


--
-- Name: FUNCTION renew_leases(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[], p_lease_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.renew_leases(p_task_ids uuid[], p_attempts integer[], p_lease_tokens uuid[], p_lease_milliseconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION resolve_task_result(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.resolve_task_result() FROM PUBLIC;


--
-- Name: FUNCTION result_channel(p_task_id uuid); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.result_channel(p_task_id uuid) FROM PUBLIC;


--
-- Name: FUNCTION sample_queue_demand(p_queue_name text, p_sample_interval_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.sample_queue_demand(p_queue_name text, p_sample_interval_milliseconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION set_queue_paused(p_name text, p_paused boolean); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.set_queue_paused(p_name text, p_paused boolean) FROM PUBLIC;


--
-- Name: FUNCTION set_schedule_paused(p_id uuid, p_paused boolean); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.set_schedule_paused(p_id uuid, p_paused boolean) FROM PUBLIC;


--
-- Name: FUNCTION snapshot_task_retry_policy(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.snapshot_task_retry_policy() FROM PUBLIC;


--
-- Name: FUNCTION spawn_task(p_parent_task_id uuid, p_parent_attempt integer, p_parent_lease_token uuid, p_step_name text, p_occurrence integer, p_task_name text, p_payload jsonb, p_queue_name text, p_handler_version integer, p_run_at timestamp with time zone, p_priority smallint, p_max_attempts integer, p_headers jsonb); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.spawn_task(p_parent_task_id uuid, p_parent_attempt integer, p_parent_lease_token uuid, p_step_name text, p_occurrence integer, p_task_name text, p_payload jsonb, p_queue_name text, p_handler_version integer, p_run_at timestamp with time zone, p_priority smallint, p_max_attempts integer, p_headers jsonb) FROM PUBLIC;


--
-- Name: FUNCTION storage_protocol_range(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.storage_protocol_range() FROM PUBLIC;


--
-- Name: FUNCTION storage_protocol_version(); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.storage_protocol_version() FROM PUBLIC;


--
-- Name: FUNCTION suspend_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_wake_at timestamp with time zone, p_delay_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.suspend_task(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_wake_at timestamp with time zone, p_delay_milliseconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION task_result(p_task_id uuid); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.task_result(p_task_id uuid) FROM PUBLIC;


--
-- Name: FUNCTION wait_for_result(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_result_task_id uuid, p_timeout_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.wait_for_result(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_result_task_id uuid, p_timeout_milliseconds bigint) FROM PUBLIC;


--
-- Name: FUNCTION wait_for_signal(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_signal_name text, p_signal_occurrence integer, p_timeout_milliseconds bigint); Type: ACL; Schema: pgtask; Owner: ripresa
--

REVOKE ALL ON FUNCTION pgtask.wait_for_signal(p_task_id uuid, p_attempt integer, p_lease_token uuid, p_step_name text, p_occurrence integer, p_signal_name text, p_signal_occurrence integer, p_timeout_milliseconds bigint) FROM PUBLIC;


--
-- PostgreSQL database dump complete
--

\unrestrict YT9WfgiIr1ComXNgNfHMghQoPyIyeg99jcgRA861EX83RHwtGv0LunMXUWwKxsb

