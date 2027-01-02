-- Adds the keys from create_tables.sql to tables that were loaded without them.
-- Run once. If any key fails, none of them are added.
BEGIN;

-- stop instead of making the live site wait behind a long lock
SET LOCAL lock_timeout = '5s';

-- each metro and occupation can only be listed once
ALTER TABLE areas ADD PRIMARY KEY (cbsa_code);
ALTER TABLE occupations ADD PRIMARY KEY (occ_code);
ALTER TABLE rpp ADD PRIMARY KEY (cbsa_code);

-- the same goes for an occupation in a metro, and both have to exist in the other tables
ALTER TABLE jobs
	ADD PRIMARY KEY (occ_code, cbsa_code),
	ADD FOREIGN KEY (cbsa_code) REFERENCES areas(cbsa_code),
	ADD FOREIGN KEY (occ_code) REFERENCES occupations(occ_code);

COMMIT;
