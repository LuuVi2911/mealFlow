-- Connect as the Order database owner. Supply distinct local archive credentials.
\getenv archive_user ORDER_ARCHIVE_DB_USER
\getenv archive_password ORDER_ARCHIVE_DB_PASSWORD
SELECT current_database() AS database
\gset
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION', :'archive_user', :'archive_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname=:'archive_user')
\gexec
GRANT CONNECT ON DATABASE :"database" TO :"archive_user";
GRANT USAGE ON SCHEMA public TO :"archive_user";
GRANT SELECT, INSERT ON public.event_archive, public.archive_logical_events, public.archive_conflicts TO :"archive_user";
