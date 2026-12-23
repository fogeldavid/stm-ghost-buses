# Setup

Do the steps in order. Raw data only exists from the day step 3 is done, so the first three matter most.

## 1. STM key

1. Create an account on the STM developer portal and subscribe to GTFS-realtime v2.
2. Copy `.env.example` to `.env` and paste the key after `STM_API_KEY=`.
3. Note the daily request limit shown in the portal. The collector makes 2,880 requests a day (2 feeds, every minute). If the limit is lower, set `collector_schedule` to `rate(2 minutes)` in step 3.
4. Run `python scripts/check_feeds.py`. It prints counts, the trip status values STM uses, and the projected storage size.

Before moving on, look at two lines of that output. "Without a trip id" should be a small share of vehicles. "Trip status" shows how STM marks cancelled trips. The pipeline expects `CANCELED`.

## 2. AWS account

1. Create the account, then an IAM user for daily work.
2. In Billing, create a $5 monthly budget with an email alert.
3. Install the tools with `brew install awscli` and `brew install hashicorp/tap/terraform`, then run `aws configure`.

## 3. Start collecting

Store the STM key in AWS. Terraform does not do this because it would write the key into its state file.

```bash
aws ssm put-parameter --region us-east-2 --type SecureString \
  --name /stm-ghost-buses/stm-api-key \
  --value "$(grep '^STM_API_KEY=' .env | cut -d= -f2-)"
```

Create `infra/terraform.tfvars` (git ignores it) with one line, `alert_email = "you@example.com"`. Then:

```bash
cd infra
terraform init
terraform plan     # read what it will create
terraform apply
```

Confirm the email from AWS, or failure alerts will not reach you. Then save the first schedule now instead of waiting for tomorrow morning:

```bash
aws lambda invoke --region us-east-2 --cli-read-timeout 600 \
  --function-name stm-ghost-buses-schedule /dev/stdout
```

After a few minutes, check that files are arriving. `terraform output bucket` prints the bucket name.

```bash
aws s3 ls s3://BUCKET/raw/ --recursive | tail
```

## 4. Databricks

AWS projects created through the new sign-up refuse requests from outside accounts, and this cannot be turned off. Databricks therefore cannot read the bucket directly. A daily Lambda copies new files into a Databricks volume instead.

1. Create a Databricks Free Edition account, run `brew install databricks/tap/databricks`, then `databricks auth login`.
2. Create the schema and volumes:

   ```bash
   databricks schemas create stm workspace
   databricks volumes create workspace stm data MANAGED
   databricks volumes create workspace stm checkpoints MANAGED
   ```

3. Create a service principal (a robot account) for the copy job. Give it `USE CATALOG` on `workspace`, `USE SCHEMA` on `workspace.stm`, and `READ VOLUME` and `WRITE VOLUME` on `workspace.stm.data`. Nothing else.
4. Create an OAuth secret for it and store the login in AWS as `/stm-ghost-buses/databricks-login`, an encrypted SSM parameter holding `{"client_id": "...", "client_secret": "..."}`. The secret expires after two years.
5. Add `databricks_host = "https://YOUR-WORKSPACE"` to `infra/terraform.tfvars` and run `terraform apply` again.
6. Run `databricks bundle deploy`. This creates the daily pipeline job, set for 6:30 am Montreal time.

To run everything by hand:

```bash
aws lambda invoke --region us-east-2 --cli-read-timeout 900 \
  --function-name stm-ghost-buses-databricks-copy /dev/stdout
databricks bundle run pipeline
```

The job looks at the last 3 days. After a longer break, pass the first missing date with `--params start_date=2026-12-22`.

Arrival predictions are off by default. They are by far the largest table and v1 does not use them. The raw copies stay in Databricks, so they can be loaded later by setting `predictions` to `yes`.

## 5. Check the labels before trusting them

After the first full day:

```sql
-- Should be close to 1. Days under 0.95 are left out of the report.
SELECT * FROM workspace.stm.gold_match_rate ORDER BY feed_date;

-- Collection gaps. Two rows per feed mark the time before the first and after the last file.
SELECT * FROM workspace.stm.silver_feed_outages ORDER BY outage_start;

-- Why rows were rejected.
SELECT feed, reasons, count(*) FROM workspace.stm.silver_quarantine GROUP BY ALL;

-- 20 trips to check by hand, 10 of them ghosts.
(SELECT * FROM workspace.stm.gold_trip_status WHERE label = 'ghost' ORDER BY rand() LIMIT 10)
UNION ALL
(SELECT * FROM workspace.stm.gold_trip_status WHERE label != 'ghost' ORDER BY rand() LIMIT 10);
```

For each ghost, search `bronze_vehicle_positions` for its `trip_id`. There should be no sighting between 10 minutes before the start and 30 minutes after the end.

## Stopping

`terraform destroy` in `infra/` stops collection. It refuses to delete a bucket that still has files, so the data stays until you empty the bucket.
