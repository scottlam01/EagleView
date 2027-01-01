-- create raw tables --
-- The BLS and BEA files as they were published. Every value is text, because BLS
-- prints symbols such as * and # in number columns. The site doesn't read these.
-- Safe to run again: it keeps tables that already exist, and only adds a missing column.

CREATE SCHEMA IF NOT EXISTS raw;

-- one row per metro and occupation group, for each BLS release
CREATE TABLE IF NOT EXISTS raw.bls_wages (
	release TEXT NOT NULL,	-- month of the estimates, such as 2023-05
	area TEXT,
	area_title TEXT,
	area_type TEXT,
	prim_state TEXT,
	naics TEXT,
	naics_title TEXT,
	i_group TEXT,
	own_code TEXT,
	occ_code TEXT,
	occ_title TEXT,
	o_group TEXT,
	tot_emp TEXT,
	emp_prse TEXT,
	jobs_1000 TEXT,
	loc_quotient TEXT,
	pct_total TEXT,
	pct_rpt TEXT,
	h_mean TEXT,
	a_mean TEXT,
	mean_prse TEXT,
	h_pct10 TEXT,
	h_pct25 TEXT,
	h_median TEXT,
	h_pct75 TEXT,
	h_pct90 TEXT,
	a_pct10 TEXT,
	a_pct25 TEXT,
	a_median TEXT,
	a_pct75 TEXT,
	a_pct90 TEXT,
	annual TEXT,
	hourly TEXT,

	PRIMARY KEY (release, area, occ_code)
);

-- one row per area, price line and year. BEA revises earlier years in each release,
-- so the same year can have different values in two releases
CREATE TABLE IF NOT EXISTS raw.bea_prices (
	release DATE NOT NULL,	-- the "Last updated" date in the file
	geo_fips TEXT,
	geo_name TEXT,
	line_code INT,
	description TEXT,
	year INT,
	value TEXT,

	PRIMARY KEY (release, geo_fips, line_code, year)
);

-- what each occupation does, from the Standard Occupational Classification.
-- The BLS wage file doesn't include it
CREATE TABLE IF NOT EXISTS raw.occupation_definitions (
	release TEXT NOT NULL,	-- year of the classification, such as 2018
	occ_code TEXT,
	definition TEXT,

	PRIMARY KEY (release, occ_code)
);

-- one row per attempt to load a file, update the site or run a whole refresh,
-- including the ones that failed
CREATE TABLE IF NOT EXISTS pipeline_runs (
	run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	source TEXT NOT NULL,	-- the raw table being loaded, site when the site's tables are replaced, or refresh
	release TEXT,			-- empty for refresh, and when a run failed before its release was read
	started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	duration_seconds FLOAT,
	status TEXT NOT NULL DEFAULT 'running'
		CHECK (status IN ('running', 'succeeded', 'failed')),
	rows_read INT,
	rows_replaced INT,		-- rows of the same release that were there before
	rows_loaded INT,
	error TEXT,
	details JSONB			-- for site runs: price release, row counts and missing values, old and new
);

-- a table made before details existed doesn't get it from the command above
ALTER TABLE pipeline_runs ADD COLUMN IF NOT EXISTS details JSONB;
