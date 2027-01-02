<div align="center">
<h1>EagleView</h1>
<p><a href="https://github.com/scottlam01/EagleView/releases/latest"><img src="https://img.shields.io/github/v/release/scottlam01/EagleView" alt="Latest release"></a> <a href="https://github.com/scottlam01/EagleView/actions/workflows/ci.yml"><img src="https://github.com/scottlam01/EagleView/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI status"></a></p>
<p>EagleView is a full-stack career intelligence platform for comparing career opportunities across U.S. metropolitan areas.  It uses occupation data from BLS and cost data from BEA to create general scores for different geographical regions called CBSAs.  </p>

<a href="https://eagleview-career.vercel.app">EagleView<br>
  <img src="docs/dashboard.PNG" alt="EagleView Dashboard" width="900">
</a>

</div>

# Motivation
While looking at different careers I was wondering *which areas would be the most optimal for a specific occupation*.  I came across the fact that working a job in one area will vary drastically in salary, cost, and employment so I wanted to show that through this job intelligence platform.  EagleView combines these factors in a single opportunity score allowing for **different geographical regions to be ranked ultimately leading to an informed career decision**.

# Features
- Search occupations and metropolitan areas
- Interactive dashboard with data visualizations
- View salary and wage statistics
- Rank metropolitan areas by opportunity
- Analyze employment demand
- Compare cost of living

# Tech Stack
<table>
  <tr>
    <td><strong>Frontend</strong></td>
    <td>React, TypeScript, Vite, Mantine, Plotly</td>
  </tr>
  <tr>
    <td><strong>Database</strong></td>
    <td>PostgreSQL, Neon</td>
  </tr>
  <tr>
    <td><strong>Data Processing</strong></td>
    <td>dbt, Pandas</td>
  </tr>
  <tr>
    <td><strong>Backend</strong></td>
    <td>Python, FastAPI</td>
  </tr>
  <tr>
    <td><strong>Deployment</strong></td>
    <td>Vercel, Render</td>
  </tr>
</table>

# How It Works
1. User selects an occupation and metropolitan area
2. EagleView retrieves employment, wage, and cost-of-living data
3. Data is normalized and used to calculate component scores
4. Scores are combined into an overall Opportunity Score
5. Results are displayed through the dashboard and rankings

# Data Sourcing
- RPP data from [bea.gov](https://www.bea.gov/data/prices-inflation/regional-price-parities-state-and-metro-area)
- Occupation and Wage statistics from [bls.gov](https://www.bls.gov/oes/tables.htm)

# Scoring Methodology
<h3 align="center">Opportunity Score</h3>

<table align="center" border="0">
  <tr>
    <td align="center">
      <strong>Demand Score</strong><br>
      40%
    </td>
    <td align="center">+</td>
    <td align="center">
      <strong>Salary Score</strong><br>
      40%
    </td>
    <td align="center">+</td>
    <td align="center">
      <strong>Cost Score</strong><br>
      20%
    </td>
    <td align="center">→</td>
    <td align="center">
      <strong>Opportunity Score</strong>
    </td>
  </tr>
</table>

<p align="center">
  <code>(Demand × 0.40) + (Salary × 0.40) + (Cost × 0.20)</code>
</p>

### Score Components

<table align="center" border="0">
  <tr>
    <td width="33%" align="center">
      <strong>Demand Score</strong><br><br>
      Employment opportunity based on total employment, jobs per 1,000 workers, and location quotient.
    </td>
    <td width="33%" align="center">
      <strong>Salary Score</strong><br><br>
      Wage potential based on 25th percentile, median, and 75th percentile wages.
    </td>
    <td width="33%" align="center">
      <strong>Cost Score</strong><br><br>
      Affordability based on overall and housing Regional Price Parities (RPP).
    </td>
  </tr>
</table>

# Engineering Highlights
- Integrated two government datasets with different structures to work together.
- Designed PostgreSQL tables around CBSA identifiers.
- Built a a REST API with FastAPI to serve occupation, metropolitan area, and dashboard data.
- Developed a scoring system that normalizes multiple labor-market metrics.
- Implemented missing-data handling to prevent incomplete regional data from producing invalid scores.
  
# Building the Data
The BLS and BEA files go into raw tables as they were published. [dbt](https://docs.getdbt.com) then turns them into the four tables the site uses and tests the result. The site gets the new tables only if every check passes.

```mermaid
flowchart LR
  A[BLS wages<br/>BEA prices] -->|pipeline.load_raw| B[(raw)]
  B -->|dbt staging| C[Numbers, with hidden<br/>values left empty]
  C -->|dbt site| D[(areas, occupations,<br/>jobs, rpp)]
  D --> E{Tests and checks pass?}
  E -->|yes| F[(Tables the site reads)]
  E -->|no| G[Keep the old data<br/>and send an alert]
```

1. From the [BLS tables page](https://www.bls.gov/oes/tables.htm), download the "Metropolitan and nonmetropolitan area" file, such as `oesm25ma.zip` for May 2025. Put it in `data/raw/` without unzipping it.
2. Save the occupation definitions as `data/raw/occupation_definitions.csv`, with the columns `occ_code` and `definition`. Most come from the [Standard Occupational Classification](https://www.bls.gov/soc/2018/).
3. Put the address of a Postgres database in `backend/db_info.env` as `DB_URL`.
4. From the repo root, set up an environment. It is separate from the one for the tests, because dbt needs an older version of one package:

```
python -m venv .venv-data
.venv-data\Scripts\activate
pip install -r data/requirements.txt
```

5. If the database is empty, create the site's tables with `data/sql/create_tables.sql`.
6. From `data/`, run the refresh. It uses the newest BLS file in `data/raw/` and downloads the BEA file by itself:

```
python -m pipeline.refresh
```

The steps can also run one at a time with `pipeline.load_raw` and `pipeline.build_models`. Loading a release again replaces its rows, and a load that fails leaves the earlier rows in place.

## What stops a refresh
| Check | Fails when |
| --- | --- |
| Keys | A metro and occupation appear twice, or a job row has no matching metro or occupation |
| Values | A wage or count is 0 or less, a lower wage percentile is above a higher one, or a number column has unknown text |
| Completeness | A table has over 5% fewer rows than the site has now, or a column's share of missing values rises by over 5 points |

The models build in a schema called `site_next`, and the site's tables are replaced in one transaction. A refresh that fails before that point leaves the site as it was. Only one refresh can run at a time, and a second one stops with an error.

`pipeline_runs` logs each refresh, and each file load and site update within it:

| `source` | What the row holds |
| --- | --- |
| `refresh` | Whether the whole refresh worked, and the error if it didn't. This covers a missing BLS file, a failed dbt test, late data and a second refresh |
| A raw table, such as `raw.bls_wages` | The file's release and row counts, and any error |
| `site` | The releases, row counts and missing values, old and new, and any error |

For connection errors, the log keeps only the type, because the full message can name the database's host and user. A refresh that can't reach the database, or has no valid `DB_URL`, can't be logged. If the connection drops partway, or the computer shuts down, a row can stay as `running`.

A refresh also reports when the data is late: BLS wages by the end of June, and BEA prices by the end of the January after next. It still publishes, because older data is correct, and then logs the refresh as failed so the alert goes out.

With `SENTRY_DSN` set, Sentry sends an alert when a refresh fails, and when a monthly run never starts.

BLS hides some values (`*`, `**` and `#`). They stay empty and never become 0, and any other text stops the build. BEA revises earlier years, so a newer download can give slightly different 2025 prices from the ones on the site. BEA has no prices for the 6 metros in Puerto Rico, so they have no cost score.

### Limited logins
[`data/sql/create_logins.sql`](data/sql/create_logins.sql) makes two database logins, so neither the website nor the refresh needs the owner's:

| Login | What it can do |
| --- | --- |
| `eagleview_site` | Read the site's tables and the log of runs, without the error messages |
| `eagleview_refresh` | Replace the rows in the site's tables, write the log, and rebuild the `raw` and `site_next` schemas |

Run the file once as the owner, after the first refresh, and then give each login a password. From then on, use the refresh login for refreshes by hand too. The file also has the steps to undo it.

## The scheduled refresh
Once it is set up, AWS Lambda runs the same refresh at noon UTC on the first of every month. It reads the BLS file and the occupation definitions from an S3 bucket, downloads the BEA file, and saves that one in the bucket too. Files are kept by source and release, and the bucket refuses an upload that would replace one. The end of a BEA file's name comes from its contents, so a corrected file with the same date is kept as well:

```
bls/2025-05/oesm25ma.zip
bea/2026-12-10/MARPP-1a2b3c4d.zip
definitions/2018/occupation_definitions.csv
```

A run that fails isn't repeated, because the same file would fail the same check. Sentry sends an alert for a run that fails or never starts. Lambda's log shows where a run failed and `pipeline_runs` has the reason, but dbt's own messages are left out, because they can name the database.

### Once a year: add the BLS file
BLS refuses downloads by script, so this step is by hand. When the alert says that BLS wages are due, download the new file as in step 1 above. Then upload it under its release, with your bucket's name:

```
aws s3 cp oesm26ma.zip s3://BUCKET/bls/2026-05/oesm26ma.zip --no-overwrite --region us-east-2
```

The bucket requires `--no-overwrite`, so an upload from the AWS website is refused.

### Setting it up
[`infra/aws.yml`](infra/aws.yml) describes everything on AWS, and [`data/Dockerfile`](data/Dockerfile) the image that Lambda runs. Lambda needs the image before the function can be created, so the template is deployed twice. These steps need the [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) 2.33 or newer. If you sign in with a named profile, add `--profile` and its name to each command.

1. Create a role that lets CloudFormation build the rest. Without it, AWS may refuse step 2, depending on how you sign in. The role works only for a stack called `eagleview`, and covers only what the template creates, apart from the budget permission, which covers every budget in your account. The first command shows your account number. Put it in place of `ACCOUNT_ID` in [`setup-role-trust.json`](infra/setup-role-trust.json) and [`setup-role-permissions.json`](infra/setup-role-permissions.json), but don't commit that change. Then create the role:

```
aws sts get-caller-identity --query Account --output text
aws iam create-role --role-name eagleview-setup --assume-role-policy-document file://infra/setup-role-trust.json
aws iam put-role-policy --role-name eagleview-setup --policy-name setup --policy-document file://infra/setup-role-permissions.json
```

2. Create the bucket, the image repository, the budget alert and the access for GitHub. AWS emails you when a month's costs get close to $5. The email doesn't stop anything, so set a spend limit too if you want one. If this step fails, delete the `eagleview` stack before you try again. Use your account number here too:

```
aws cloudformation deploy --template-file infra/aws.yml --stack-name eagleview --region us-east-2 --capabilities CAPABILITY_IAM --role-arn arn:aws:iam::ACCOUNT_ID:role/eagleview-setup --parameter-overrides AlertEmail=YOUR_EMAIL
aws cloudformation describe-stacks --stack-name eagleview --region us-east-2 --query "Stacks[0].Outputs"
```

3. In AWS Systems Manager, open Parameter Store in the Ohio region. Add `/eagleview/DB_URL` and `/eagleview/SENTRY_DSN` with the type SecureString and the Standard tier. They stay out of the template and the repo. Use the address of a copy of the database, with the `eagleview_refresh` login, until the run in step 7 works.
4. Upload the newest BLS file as shown above, and the definitions to `definitions/2018/occupation_definitions.csv` in the same way.
5. In the GitHub repository's settings, add an Actions variable called `AWS_DEPLOY_ROLE` with the `DeployRoleArn` from step 2. Then run the "Deploy refresh" workflow on `main`. Until the variable exists, that workflow is skipped.
6. Create the function and its schedule, now that there is an image:

```
aws cloudformation deploy --template-file infra/aws.yml --stack-name eagleview --region us-east-2 --capabilities CAPABILITY_IAM --role-arn arn:aws:iam::ACCOUNT_ID:role/eagleview-setup --parameter-overrides ImageExists=yes
```

7. Start one run, and check `pipeline_runs` and Sentry after a few minutes:

```
aws lambda invoke --function-name eagleview-refresh --invocation-type Event --region us-east-2 response.json
```

After that, a merge to `main` that changes the pipeline updates the function by itself. A change to `infra/aws.yml` needs the command in step 6 again. If you add a resource to the template, the role may need permission for it first.

# Running the Tests
The tests cover the scoring math, every API route and the data pipeline. The API tests use a stand-in for the database, so no connection is needed. The loader and dbt tests need an empty Postgres on your computer, because they delete its tables. They are skipped unless `TEST_DB_URL` points to one, and the dbt tests also need the environment from [Building the Data](#building-the-data), with `pytest` and `moto[s3,ssm,server]` added. moto is a stand-in for AWS. GitHub Actions runs all of them on every pull request, along with the linters and the frontend build. From the repo root, with Python 3.14:

```
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements-dev.txt
pytest
```

On macOS or Linux, activate with `source .venv/bin/activate`.

# Error Tracking
The API and the frontend send their errors to [Sentry](https://sentry.io) when these variables are set. Without them, nothing is sent.

| Variable | Where | Value |
| --- | --- | --- |
| `SENTRY_DSN` | Render | The DSN of the FastAPI project in Sentry |
| `SENTRY_ENVIRONMENT` | Render | Optional. Defaults to `production` |
| `VITE_SENTRY_DSN` | Vercel | The DSN of the React project in Sentry |

Reports leave out visitor details, and the API removes its database address, user and password first.

# Versions
Each version has a [release page](https://github.com/scottlam01/EagleView/releases), and the full list is in the [changelog](CHANGELOG.md).

To release a new version:
1. Write what changed under "Unreleased" in `CHANGELOG.md`.
2. Run `npm run release` in `frontend/`. It picks the next number from the commits since the last version: `feat` raises the middle number, `fix` raises the last one, and `feat!` raises the first.
3. Commit the result as `chore(release): v1.1.0`, with your number. When it reaches `main`, GitHub Actions builds the frontend and publishes the release.

# Future Improvements
- Add additional career factors, such as industry growth and projected employment.
- Add historical trends to show how employment, wages, and opportunity scores change over time.
