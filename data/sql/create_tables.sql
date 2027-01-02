-- Creates the four tables the website reads. The refresh fills them.

-- one row per metro. jobs points at this table, so it has to exist first
CREATE TABLE areas (
	cbsa_code BIGINT PRIMARY KEY,
	area_title TEXT,
	prim_state TEXT
);
-- one row per occupation. jobs points at this one too
CREATE TABLE occupations (
	occ_code TEXT PRIMARY KEY,
	occ_title TEXT,
	definition TEXT
);
-- one row per occupation in each metro, with how many people work in it and what they earn.
-- h_ is hourly pay, a_ is yearly pay, and pct25 is the wage that 25% of workers earn less than.
-- An empty value means BLS hid it
CREATE TABLE jobs (
	cbsa_code BIGINT,
	occ_code TEXT,
	tot_emp FLOAT,
	jobs_1000 FLOAT,
	loc_quotient FLOAT,
	h_mean FLOAT,
	a_mean FLOAT,
	h_pct10 FLOAT,
	h_pct25 FLOAT,
	h_median FLOAT,
	h_pct75 FLOAT,
	h_pct90 FLOAT,
	a_pct10 FLOAT,
	a_pct25 FLOAT,
	a_median FLOAT,
	a_pct75 FLOAT,
	a_pct90 FLOAT,

	-- occ_code comes first because the dashboard loads every metro for one occupation
	PRIMARY KEY (occ_code, cbsa_code),
	FOREIGN KEY (cbsa_code)
		REFERENCES areas(cbsa_code),
	FOREIGN KEY (occ_code) 
		REFERENCES occupations(occ_code)
);
-- one row per metro with its price levels, where 100 is the U.S. average.
-- This doesn't point at areas, because BEA and BLS don't cover exactly the same metros
CREATE TABLE rpp (
	cbsa_code BIGINT PRIMARY KEY,
	rpp_all FLOAT,
	rpp_housing FLOAT
);

