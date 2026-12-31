# siteusagereceiver

AWS Lambda that moves Hong Kong site usage records from Aliyun SLS
(`hk-usage`) into a private S3 prefix. Monitor imports that prefix on its own.
It is a separate Go module and a separate deployment: it is never built into
the Monitor image (`.dockerignore` does not admit this directory) and Monitor's
`go.mod` does not carry its SDKs.

| | Monitor | Receiver |
|---|---|---|
| Artifact | Docker image | Lambda zip (`bootstrap`, arm64) |
| Runs on | Monitor host | AWS Lambda |
| Tags | `v1.x.y` | `siteusage-receiver-v0.x.y` |
| Shared | `internal/siteusage` validation, dedupe and archive rules | same |

## Data flow and guarantees

Per page: pull one SLS log group, validate every record (smoke is counted and
dropped), write the batch create-only to
`site-usage/v1/site=aliyun-hk/batch=<sha256>.json`, read it back and compare
the digest, then advance the DynamoDB cursor with a conditional update. Any
failure leaves the cursor in place and the next run pulls the same page; a
replay finds the identical object. An invalid record stops the shard rather
than being skipped; the error alarm fires after three failed runs.

## Channel lists

A record of kind `channels` is the site's complete channel list: ID, name,
status and upstream host name, never a full address or key. It is stored
create-only under `site-usage/v1/site=aliyun-hk/channels/at=<time>-<sha256>.json`
before the cursor moves; the existing role already covers that prefix. A list
that fails validation is counted (`channel_lists_dropped`) and dropped, because
it carries no usage and the next one replaces it.

Deploy this version before the collector starts sending lists
(`HK_USAGE_CHANNELS=1`): an older receiver stops at the unknown record. For the
same reason, going back to an older receiver needs the collector switched off
first and every list already received.

## Actions

The scheduled event (no `action`) receives. Two manual actions:

```json
{"action": "probe", "shard_id": 0, "from": <unix>, "expect_source_log_id": <id>}
{"action": "seed",  "shard_id": 0, "from": <unix within the last 7 days>}
```

`probe` writes nothing and returns counts only (usage, smoke, invalid, and
whether the expected record was seen, with its field count). `seed` sets the
first cursor of a shard once and refuses to replace an existing one. Nothing
starts from a time the receiver chose itself.

## Deploy

Environment values (bucket, secret, SLS project, alarm topic) live in the
private environment repository, not here. With an identity allowed to create
the stack:

1. First deployment without code: `aws cloudformation deploy` with
   `deploy/template.yaml` and `CodeKey` empty. This creates the bucket, the
   cursor table, the receiver role and the Monitor reader policy.
2. `deploy/build.sh <dir>`, then upload the zip to
   `s3://<bucket>/releases/siteusage-receiver/` and record its SHA-256.
3. Redeploy with `CodeKey` set and `ScheduleState=DISABLED`.
4. Invoke `probe`, then `seed`, then one manual receive twice (the second
   must be idle or append only new pages).
5. After reconciliation with the Hong Kong side, redeploy with
   `ScheduleState=ENABLED`.

Upgrade: build, upload a new key, redeploy with the new `CodeKey`. Roll back:
redeploy with the previous key. Pause: `ScheduleState=DISABLED`; the cursor
stays where it is. The bucket and the table are retained if the stack is
deleted.

Batches still under investigation must be copied to `hold/` before
`ArchiveRetentionDays` (default 90) expires them.

## Test

```sh
go test -race ./...
golangci-lint run --config ../../.golangci.yml ./...
```

## Name lists

A record of kind `names` holds the ID and name of the users and of the tokens that
have usage, nothing else about them. It is stored the same way under
`site-usage/v1/site=aliyun-hk/names/at=<time>-<sha256>.json`; an unusable one is
counted as `name_lists_dropped` and never blocks usage.

## Hour checks

A record of kind `hours` holds the source totals of one closed hour and the price
ratios of its records. It is stored under
`site-usage/v1/site=aliyun-hk/hours/at=<time>-<sha256>.json`; an unusable one is
counted as `hour_checks_dropped` and never blocks usage. Deploy this version
before the collector sends them (`HK_USAGE_HOURS=1`), and switch that off before
going back to an older one.

## Balances and log details

Records of kind `accounts` (balance and lifetime consumption per user and token, no
key) and `details` (timing, text and customer-visible billing data of single logs)
are stored under `accounts/at=…` and `details/at=…` of the same site prefix. A
`details` record that carries `admin_info` or channel data is refused. Unusable ones
are counted as `account_lists_dropped` and `log_details_dropped`. The same order
applies to `HK_USAGE_ACCOUNTS=1` and `HK_USAGE_DETAILS=1`.
