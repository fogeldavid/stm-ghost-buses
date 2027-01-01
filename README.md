# STM ghost buses

A data pipeline that measures how many scheduled Montreal bus trips never show up. It saves the STM's live bus feeds every minute. Once a day, it compares them with the published schedule and gives every trip a label.

**Status:** collecting live data since December 22, 2026. The data so far covers the holidays, so the first report is planned for February 2027, after several normal weeks.

<img src="docs/images/dashboard.png" width="100%" alt="Pipeline health dashboard for December 31, 2026. Files collected, feed downtime, match rate and ghost rate are all within their limits. A chart shows the daily ghost rate since December 23, with December 30 in red at 6.3%.">

## What it measures

| Label | Meaning |
|---|---|
| Ran | A bus was seen on the trip |
| Cancelled | No bus was seen, and the STM cancelled the trip |
| Cancelled late | A cancelled trip that the STM only cancelled after it was due to start. Included in the cancelled total |
| Ghost | No bus was seen, and the trip was still on the schedule |
| Unknown | No bus was seen for a trip, but the live feed was down for at least half of the trip |

A normal weekday has about 17,000 scheduled bus trips. The report will rank routes by ghost rate and compare hours of the day, weekdays and weekends.

## How it works

<img src="docs/images/architecture.svg" width="100%" alt="Architecture diagram. AWS Lambda saves the STM feeds and schedule to S3. A daily Lambda copies them to Databricks, which cleans the data, labels each trip, checks the result and updates a dashboard. A last Lambda checks the run, and AWS sends an email if a step fails.">

**Collection:** Two small AWS Lambda functions save the live feeds and any new version of the schedule. Terraform defines all the AWS resources, including the email alerts.

**Processing:** A daily Lambda copies new files to Databricks and starts the pipeline. Spark reads only the files it has not seen before and stores them in Delta tables. Bronze tables hold the decoded data, silver holds the cleaned data, and gold holds one label per trip.

**Quality checks:** Bad rows go to a separate table with the reason. After each run, a data check fails the job and sends an email if files are old, missing or unreadable, or if fewer than 99% of live trips match the schedule. Two hours after the copy, another Lambda confirms that the run and the data check succeeded.

## Monitoring

A Databricks dashboard shows if the last full day can be trusted. The main numbers have limits and turn red when they go past them. The daily table makes it easy to spot a bad day.

<img src="docs/images/dashboard_table.png" width="100%" alt="Table with one row per day from December 23 to 31, 2026: scheduled trips, trips per label, ghost rate, match rate, files collected and downtime.">

## What was hard

- **A missing bus and a missing file look the same.** The pipeline tracks gaps in the feed. If a gap hides at least half of a trip and no bus is seen, the trip is "unknown" instead of a ghost.
- **The feed can freeze and repeat old data.** On the first night it froze for 15 minutes. The pipeline checks the STM's own timestamps, so it counts that as a gap too.
- **A cancelled trip can come back.** The STM sometimes cancels a trip and then puts it back on the schedule. The pipeline uses the status at the start time, so those trips can still count as ghosts.
- **A job that never starts sends no error.** The Databricks timer stopped without a warning in December 2026. AWS now starts the job, and a separate check sends an email if it did not finish.
- **Bus schedules are awkward.** They change during the year, and 1:10 am is written as 25:10. Each day is compared with the version published at the time, and tests cover late nights, holidays and clock changes.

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
docs/             setup guide and images
scripts/          one-time check of the live feeds
tests/            unit tests and a full local run
```

## Limitations

- A bus with a broken tracker looks like a ghost.
- A trip that starts but does not finish counts as "ran". In the first eight full days, about 0.5% of those trips were last seen before the halfway stop.
- A bus that reports its trip but never leaves the first stop also counts as "ran". About 0.3% of those trips moved less than 200 metres. Some may be frozen trackers.

Data comes from the [Société de transport de Montréal](https://www.stm.info/en/about/developers) under the [CC BY 4.0 licence](https://creativecommons.org/licenses/by/4.0/). This project cleans, combines and labels it. The project is not affiliated with or endorsed by the STM.
