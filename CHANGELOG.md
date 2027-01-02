# Changelog

What changed in EagleView, newest first. The layout follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- A loader keeps the BLS and BEA files in raw database tables and logs every run in `pipeline_runs`. Loading a file twice no longer adds its rows twice.
- A refresh checks new data before the site gets it. If a check fails, the site keeps its data and an alert goes out.
- dbt models build the site's tables from the raw ones and test them. They replace the preprocessing notebook.
- The dashboard shows which wages and prices it uses, and when the data was last updated.
- The refresh can run every month on AWS Lambda. It keeps each BLS and BEA file in S3, and the AWS setup is in `infra/aws.yml`.
- `create_logins.sql` makes two limited database logins: one that only reads for the website, and one for the refresh.
- `add_keys.sql` adds the primary and foreign keys that the live tables were missing.
- The home page has a moving sky, a light and dark mode, and a button to pause the clouds.

### Changed

- The site uses May 2025 wages and 2025 prices. Boston, Cleveland, Providence and other metros now have a cost score.
- Searches and dashboards load faster, because the API reuses its database connections.
- The home page has the new EagleView logo and a larger search box with labels and a button in each box to clear it. It fits on phones.

### Fixed

- A slow search suggestion no longer reopens the list after you pick, leave the box or type something else.
- Dashboard and methodology links open directly, and still work after a refresh.
- Dashboards load for occupations where no metro has a wage. The salary and opportunity scores show as unavailable.
- The rankings table updates when you search for another occupation from the dashboard.
- The dashboard says when a metro and occupation have no data, or when the request fails, and links back to search.
- The dashboard explains why a salary and its scores are missing when BLS did not publish the wage.
- The methodology page shows the salary and cost formulas the scores actually use. The scores have not changed.
- `create_tables.sql` creates the occupation definition column that the dashboard reads.
- The BEA link on the methodology page goes to the BEA data.
- Changing the text after picking a suggestion no longer searches for the earlier pick. The site asks you to pick again.

## [1.0.0] - 2026-12-29

The first numbered version. It covers everything on the live site so far.

### Added

- Search for an occupation and a U.S. metro area. Typing a full state name lists the metros in that state.
- A dashboard with wages, employment and cost of living for the metro you picked.
- Demand, salary and cost scores, combined into one opportunity score, with a percentile against the other metros for that occupation.
- Rankings for each score, and a chart of salary against demand that you can filter by state.
- A methodology page that explains the formulas and data sources.
- Notebooks that clean the BLS wage data and BEA cost-of-living data, and a script that loads them into PostgreSQL.

### Security

- Updated backend and frontend packages with known vulnerabilities.
