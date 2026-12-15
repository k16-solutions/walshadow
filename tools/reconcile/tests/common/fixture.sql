CREATE ROLE reader LOGIN PASSWORD 'PASSWORD_HERE';
CREATE TABLE public.airbyte_heartbeat(id bigint PRIMARY KEY, text varchar(40));
INSERT INTO public.airbyte_heartbeat VALUES
    (9223372036854775807, 'synthetic-row-never-print'), (-7, NULL), (0, '');
CREATE TABLE public.no_key (i int);
CREATE TABLE public.inherited (LIKE public.airbyte_heartbeat INCLUDING ALL);
INSERT INTO public.inherited SELECT * FROM public.airbyte_heartbeat;
CREATE TABLE public.child () INHERITS (public.inherited);
INSERT INTO public.child VALUES (4, 'child only');
CREATE TABLE public.partitioned (id bigint PRIMARY KEY, text varchar(40)) PARTITION BY RANGE (id);
CREATE TABLE public.leaf PARTITION OF public.partitioned DEFAULT;
INSERT INTO public.leaf VALUES (1, 'partition only');
CREATE TABLE public.unsupported (id jsonb PRIMARY KEY);
CREATE TABLE public.wide (id int PRIMARY KEY, data text);
INSERT INTO public.wide VALUES (1, repeat('x', 1048577));
CREATE DOMAIN price AS numeric(38, 5);
CREATE TABLE public.types (
    id integer, part character(3), flag boolean, balance price, raw numeric, payload bytea,
    f4 real, f8 double precision, d date, t time, ts timestamp, tz timestamptz, z timetz,
    net inet, info jsonb, labels text[], "Quote""Here" text, big numeric(40, 1), ch "char",
    PRIMARY KEY (part, id, raw) INCLUDE (flag)
);
INSERT INTO public.types VALUES
    (-12, 'a', true, 123456789012345678901234567890.00001, 1.2300, '\x0012abff',
     0.1, 1.0000000000000002, '2000-02-29', '03:04:05.1', '1990-01-01 23:59:59.000001',
     '2020-01-01 02:30:00+02:30', '04:00:00.5-07', '192.0.2.1', '{"b":1,"a":true}',
     ARRAY['x,y','p'], 'a|b', 123456789012345678901234567890123456789.0, 'A');
GRANT SELECT ON ALL TABLES IN SCHEMA public TO reader;
