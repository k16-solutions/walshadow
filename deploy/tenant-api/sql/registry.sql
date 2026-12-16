\set ON_ERROR_STOP on
\if :{?registry_schema}
\else
\set registry_schema walshadow
\endif
BEGIN;
GRANT USAGE ON SCHEMA :"registry_schema" TO :"writer";
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE :"registry_schema".tenant TO :"writer";
COMMIT;
