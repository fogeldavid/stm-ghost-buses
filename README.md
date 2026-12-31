# STM ghost buses

A streaming data pipeline that measures how many scheduled Montreal bus trips never show up. It saves the STM's live bus feeds every minute, compares them with the published schedule, and gives every trip a label.

**Status:** collecting live data since December 22, 2026. The first report will follow after about four weeks of data.

## What it measures

| Label | Meaning |
|---|---|
| Ran | A bus was seen on the trip |
| Cancelled | The STM marked the trip as cancelled, and had not put it back on the schedule by its start time |
| Ghost | No bus was seen, and the trip was still on the schedule |
| Unknown | No bus was seen, but the live feed was down for at least half of the trip, so nobody can say |

A normal weekday has about 17,000 scheduled bus trips. The report will rank routes by ghost rate and compare hours of the day, weekdays and weekends.

## How it works

```
STM live feeds ──(every minute)──> AWS Lambda ──> S3
STM schedule ──────(daily)───────> AWS Lambda ──> S3
                                                   │
                                      (daily copy, AWS Lambda)
                                                   ▼
                        Databricks: bronze ──> silver ──> gold ──> report
```

**Collection.** Two small AWS Lambda functions save the live feeds and any new version of the schedule. Terraform defines all the AWS resources, including email alerts when a step fails.

**Processing.** A daily Lambda copies new files to Databricks and starts the pipeline, and another checks that it finished. Spark reads only the files it has not seen before and stores them in Delta tables. The bronze tables hold the decoded data, silver holds the cleaned data, and gold holds one label per trip.

**Quality checks.** Bad rows go to a separate table with the reason. The pipeline also measures how many live trips match the schedule each day, and the report leaves out days below 99%. After each run, a separate check fails the job and sends an email if files are old, missing or unreadable, or if too few trips match.

## What was hard

- A missing bus and a missing file look the same. The pipeline tracks gaps in the feed. If a gap hides at least half of a trip and no bus is seen, the trip is labelled "unknown" instead of ghost.
- Sometimes the feed freezes and repeats old data. On the first night it froze for 15 minutes. The pipeline checks the STM's own timestamps, so it counts that as a gap too.
- The schedule changes during the year. Each day is compared with the version that was published at the time.
- Late-night trips run past midnight, and the schedule writes 1:10 am as 25:10. Tests cover this, holidays and clock changes.

## Getting started

You need Python 3.11 or newer and Java 21.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

The tests run the whole pipeline locally and need no accounts or keys. To collect real data, follow [docs/SETUP.md](docs/SETUP.md).

## Repository structure

```
lambdas/          collection and the copy to Databricks
infra/            AWS resources in Terraform
src/ghostbuses/   decoding, cleaning, labels and report
databricks/       notebooks that run and check the pipeline, and its dashboard
databricks.yml    the Databricks job and dashboard
scripts/          one-time check of the live feeds
tests/            unit tests and a full local run
```

## Limitations

- A bus with a broken tracker looks like a ghost.
- A trip that starts but does not finish counts as "ran". In the first eight full days, about 0.5% of those trips were last seen before the halfway stop.
- A bus that reports its trip but never leaves the first stop also counts as "ran". About 0.3% of those trips moved less than 200 metres. Some may be frozen trackers.

Data comes from the [Société de transport de Montréal](https://www.stm.info/en/about/developers) under the [CC BY 4.0 licence](https://creativecommons.org/licenses/by/4.0/). This project cleans, combines and labels it. The project is not affiliated with or endorsed by the STM.
