-- Creates a login for the website and one for the data refresh, each with only the access it needs.
-- Run once as the database owner, after the first refresh has made its tables.
--
-- The logins can't be used until they get a password, which never goes in this file.
-- Afterwards, use the refresh login for refreshes by hand too. Tables that the owner builds
-- belong to the owner, and the refresh login can't replace them. A new column or table in
-- create_raw_tables.sql has to be added by the owner.
--
-- To undo this, go back to the owner's address everywhere, then run:
--   REASSIGN OWNED BY eagleview_refresh TO CURRENT_USER;
--   GRANT eagleview_site TO CURRENT_USER;
--   DROP OWNED BY eagleview_refresh, eagleview_site;
--   DROP ROLE eagleview_refresh, eagleview_site;
BEGIN;

-- stop instead of making the live site wait behind a long lock
SET LOCAL lock_timeout = '5s';

CREATE ROLE eagleview_site LOGIN;
CREATE ROLE eagleview_refresh LOGIN;

-- the website can read the tables behind its pages and change nothing. From the log it gets
-- what /data_status needs, which leaves out the error messages
GRANT SELECT ON areas, occupations, jobs, rpp TO eagleview_site;
GRANT SELECT (source, release, status, started_at, duration_seconds, details)
	ON pipeline_runs TO eagleview_site;

-- a slow request gives its connection back instead of holding it
ALTER ROLE eagleview_site SET statement_timeout = '10s';

-- the refresh replaces the rows in the site's tables and writes its log, but can't change or
-- drop the tables, or make new ones beside them
GRANT SELECT, INSERT, DELETE ON areas, occupations, jobs, rpp TO eagleview_refresh;
GRANT SELECT, INSERT, UPDATE ON pipeline_runs TO eagleview_refresh;

-- the owner has to belong to the login before it can give it any tables
GRANT eagleview_refresh TO CURRENT_USER;

-- the refresh owns the schemas it works in, because dbt rebuilds tables on every run and only
-- an owner can do that
ALTER SCHEMA raw OWNER TO eagleview_refresh;
ALTER SCHEMA site_next OWNER TO eagleview_refresh;
DO $$
DECLARE
	item RECORD;
BEGIN
	-- views are included, and ALTER TABLE works on them too
	FOR item IN
		SELECT table_schema, table_name
		FROM information_schema.tables
		WHERE table_schema IN ('raw', 'site_next')
	LOOP
		EXECUTE format(
			'ALTER TABLE %I.%I OWNER TO eagleview_refresh', item.table_schema, item.table_name
		);
	END LOOP;
END $$;

COMMIT;
