\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '500ms';
SET LOCAL statement_timeout = '2s';
SET LOCAL search_path = pg_catalog;
CREATE TABLE public.walshadow_heartbeat (
    id smallint PRIMARY KEY CHECK (id = 1),
    ts timestamptz NOT NULL
);
INSERT INTO public.walshadow_heartbeat VALUES (1, clock_timestamp());
REVOKE ALL ON public.walshadow_heartbeat FROM PUBLIC, walshadow_heartbeat_writer, :"replication_role";
GRANT CONNECT ON DATABASE :"DBNAME" TO walshadow_heartbeat_writer;
GRANT USAGE ON SCHEMA public TO walshadow_heartbeat_writer, :"replication_role";
GRANT SELECT (id), UPDATE (ts) ON public.walshadow_heartbeat TO walshadow_heartbeat_writer;
GRANT SELECT ON public.walshadow_heartbeat TO :"replication_role";
COMMIT;
