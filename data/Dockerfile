# The image that Lambda runs for the monthly refresh. Build it from data/, on Linux or in CI:
#   docker build --provenance=false -t eagleview-refresh .
FROM public.ecr.aws/lambda/python:3.14

COPY requirements.txt .
# Install the packages, then delete a 270 MB program that comes with dbt and isn't used here.
# Both happen in one step, because a file deleted in a later step still adds to the image's size
RUN pip install --no-cache-dir -r requirements.txt \
  && rm -f /var/lang/bin/dbt-core-experimental-parser

# Copy only what the job runs
COPY sql ./sql
COPY dbt_project ./dbt_project
COPY pipeline ./pipeline

# Lambda calls this function for each run
CMD ["pipeline.scheduled.handler"]
