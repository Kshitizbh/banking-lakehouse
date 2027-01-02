# Interview questions and answers

Every question asked so far while building this project, with a short answer in simple words.
Practise saying each answer out loud in 30 to 60 seconds.

---

## Project setup (Stage 0)

**Q1. Why is `.env` ignored by Git, but `.env.example` is committed?**
`.env` holds real secrets like passwords and access keys, so it must never go to GitHub. `.env.example` has the same setting names with empty or dummy values. It is a template that shows other people which settings they need to fill in.

**Q2. What is the difference between `pyproject.toml` and `uv.lock`?**
`pyproject.toml` says what the project needs (for example "boto3"). `uv.lock` records the exact version of every package, including the packages those packages need. The lock file makes the install identical on every machine.

**Q3. Why does the project use Postgres if the data ends up in object storage anyway?**
Postgres plays the bank's live system (customers and accounts are created and changed there every day). The data team only reads from it. The landing bucket holds *our copy* of what we extracted. So it is one source and one copy, not a duplicate. It also lets me practise incremental extraction with an `updated_at` watermark.

---

## File-drop ingestion (Stage 1)

**Q4. What should the ingestion script do to the data in a file?**
Nothing. Landing keeps every file exactly as received. Cleaning happens later in Silver. If my cleaning code has a bug, I can always re-run it from the untouched original.

**Q5. Should `ingestion_date` be the date in the file name or the date the script ran?**
The date the script ran, because it records when the data *arrived*. The business date stays in the file name and becomes a column later. The script takes the date **once** at the start, so a run that crosses midnight does not split files across two dates.

**Q6. How does the script avoid uploading the same file twice?**
It cannot use the ingestion date, because tomorrow's run would build a new path and upload everything again. It identifies the file by its **content** (SHA-256 fingerprint) and keeps a record of fingerprints already ingested. A nice side effect: any file not yet in the record gets picked up on the next run, so backfill comes for free.

**Q7. What is a manifest and why use it?**
It is the sender's packing slip: a list of every file sent, with its size and SHA-256. Before trusting a file, the script checks it is listed and that its size and fingerprint match. A mismatch means the file was cut off or corrupted during transfer.

**Q8. Where do you keep the record of ingested files?**
For now, as a small marker object per file in the bucket itself (`_ingested/<sha256>.json`). It lives next to the data and the check is just "does this key exist?". Later it moves to a Postgres audit table.

**Q9. What does `"127.0.0.1:12535:12535"` mean in Docker Compose?**
`127.0.0.1` = only my own laptop can connect. The first `12535` = the port on my laptop. The second `12535` = the port inside the container where SeaweedFS listens. Without `127.0.0.1`, any device on the network could reach it.

**Q10. What happens to your bucket after `docker compose down` if there is no volume?**
`down` deletes the containers. Without a volume, the files live inside the container, so every bucket and uploaded file is gone. With a named volume the data survives. Careful: `docker compose down -v` deletes volumes too.

**Q11. Why do you read files in chunks to compute the hash?**
Reading 1 MB at a time keeps memory use the same no matter how big the file is, so a 50 GB file can be hashed on a small machine without running out of memory.
*(Do not claim parallel processing or fault tolerance: this code does neither.)*

**Q12. Why does the script upload the file first and write the marker second?**
If it wrote the marker first and then crashed, the next run would find the marker and skip the file: **silent data loss**. With file first, the worst case is that the file uploads again (a duplicate), which is visible and fixable in Silver. This is called **at-least-once** delivery.

**Q13. Why are the markers stored under `_ingested/` with an underscore?**
Spark, Hive and Trino ignore files and folders that start with `_` or `.`. The underscore keeps metadata from ever being read as data.

**Q14. What do you log, and what do you never log?**
Start of run (run_id, date, settings without secrets), one line per decision (uploaded / skipped / rejected **with the reason**), errors with the traceback, and a summary with counts and duration. Never passwords or keys, and never row contents of bank data (names, account numbers), because that is personal data under UK GDPR.
Example: `ERROR run_id=a1b2 event=file_rejected file=settlement_2026-01-05.csv reason=sha256_mismatch`

**Q15. What is the difference between logs, metrics and audit records?**
Logs explain *what happened step by step* (for debugging, kept days or weeks). Metrics answer *how many and how fast* (for trends). Audit records prove *exactly which data moved and when* (kept for years, required in banking). A log line can get lost; an audit record must not.

**Q16. Why do you test with fake data instead of your real files?**
Tests with tiny fake files are fast, have a known right answer, can create edge cases on demand (like a corrupted file), and can never pollute the real bucket. The same functions run in the real job, so passing tests give confidence the real run works.

**Q17. What is wrong with a test whose expected value was copied from the code's output?**
It only proves the code agrees with itself. If the code is wrong, the test is wrong in the same way and still passes. Write the expected value from the **requirement**, not from what the code prints.

**Q18. Can a test pass for the wrong reason?**
Yes. My "wrong hash" test passed even though the file was rejected for a different reason (`not_in_manifest`). I fixed it by also checking the log says `reason=sha256_mismatch` (pytest `caplog`).

**Q19. Walk me through what happens to one CSV file from the source folder to the landing bucket.**
First the cheap checks: is the file listed in the manifest, and does its size match? Then the script computes the SHA-256 and compares it with the manifest, so corrupted files are rejected. Next it looks for a marker with that hash; if one exists, it skips the file. Otherwise it uploads the file unchanged to `source=…/ingestion_date=…/` and writes the marker **last**, so a crash never causes silent data loss.

**Q20. Why name markers by SHA-256 instead of file name or date?**
The hash tracks the file's **content**, not its name. If the sender re-sends the same data under a new name, the hash is the same, so it is skipped. If they send a corrected file with the same name, the hash changes, so it is treated as new data.

**Q21. Why does your script return exit code `1` when a file is rejected?**
Orchestrators like Airflow use exit codes: `0` = success, non-zero = failure. A failed task triggers an alert and, because the next tasks depend on it, stops bad data reaching reports. Note: the valid files are still landed; the failure means "investigate the rejected ones".

---

## Streaming (Stage 2 planning)

**Q22. What is the difference between a good event and a malformed one?**
There are two kinds of bad. A **syntax error**: the line is not valid JSON at all (`{this is not valid json}`). A **content error**: valid JSON, but wrong values or missing fields (`transaction_id` is null, `amount` is text). The second kind needs a schema to catch. Also, empty is not always invalid: a deposit has no merchant, so an empty merchant code is correct.

**Q23. Should the producer remove malformed events before sending them?**
No. The producer pretends to be the bank's payment system, which sends whatever it sends. Dropping bad records at ingestion destroys evidence. They must reach the pipeline so it can catch them, count them as a data-quality metric and route them to a dead-letter queue (DLQ).

**Q24. Why is the message key `account_id` and not `transaction_id`?**
Messages with the same key always go to the same partition, so they stay in order. Fraud rules look at one account over time ("5 failed payments on one account in 2 minutes"), so all events for an account must arrive in order. `transaction_id` is unique per event, so it would scatter an account's events across partitions.

**Q25. What key do you use for a line that cannot be parsed?**
`None` (no key), because the producer cannot read an `account_id` from it. Kafka then spreads keyless messages across partitions, which is fine: invalid events go to the DLQ and do not need ordering.

**Q26. Why does Redpanda need two listeners (9092 and 19092)?**
When a client connects, the broker replies with the address to use from then on (the *advertised* address). Containers and my laptop need different addresses:
- `internal :9092` → advertises `redpanda:9092`, the Docker service name, for other containers (Spark, Airflow).
- `external :19092` → advertises `localhost:19092`, for Python scripts running on my laptop.
With only one listener, one side gets an address it can't reach. The classic symptom: the first connection works, then the client times out because it can't resolve `redpanda` from the laptop.

**Q27. After you consume a message, is it removed from the topic?**
No. A Kafka/Redpanda topic is an append-only log. Messages stay until the retention period ends (7 days by default here), whether or not anyone has read them. Each message has an **offset**, its position number in the partition (0, 1, 2…). A consumer group remembers ("commits") the next offset it will read, so:
- many consumers can read the same data independently, at their own pace;
- a consumer can **replay** old events by resetting its offset.
(Kafka is a buffer, not a database: after retention the data is deleted, so streams must also be written to durable storage like Bronze.)

**Q28. With 3 partitions and key `ACC123`, where do all of `ACC123`'s messages go, and why does that matter for fraud rules?**
All to the **same partition**, because Kafka picks the partition as `hash(key) % number_of_partitions` (murmur2 hash), which always gives the same result for the same key. Order is only guaranteed **within** a partition, so:
- a rule like "5 failed payments on one account within 2 minutes" sees that account's events in the right order;
- they're handled by the same consumer task, which holds that account's state.
That's why the key is `account_id`, not `transaction_id` (unique per event, so it would scatter one account across partitions). Caveat: adding partitions later changes `hash % N`, so keys move. Choose the partition count carefully up front.

**Q29. Malformed lines have no timestamp. Where do they go if you replay events in time order?**
One idea is to give each malformed line the timestamp of the valid line before it ("neighbour inheritance") and then sort. The problem: it invents a timeline. If a bug produced a burst of bad events during an outage, spreading them across the day hides when the failure really happened.
My design: replay day by day; within a day sort the good events by `event_ts`; insert the malformed lines at **random positions with a fixed random seed**, so every replay is identical and testable; pace the replay by **message rate**, not timestamp gaps.
Before choosing, I **profiled the data**: 6,750 events/day, ~50% out of order versus the previous line (a shuffled file, not real arrival order), 259 events from other days (kept as genuine late arrivals for watermark testing) and 70 duplicate IDs (kept for Silver's dedupe). The lesson: profile the data before designing.

**Q30. Duplicates: if they turn out to be exact copies, which layer should remove them (producer, Bronze or Silver), and why?**
The Silver layer should remove exact duplicates because Bronze is meant to be an immutable, raw audit log of everything that arrived, while Silver is where data cleaning, validation, and deduplication happen.<br>
Here is why each layer handles duplicates that way:<br>
- **Why not the Producer?** The producer mimics a real-world upstream payment system, where network retries naturally create duplicate events (at-least-once delivery). Filtering at the producer masks real system behavior and prevents your pipeline from proving it can handle duplicates safely.<br>
- **Why not Bronze?** Bronze follows the "landing never cleans" rule. It captures an exact, unedited copy of raw incoming data—including duplicates—so you have a complete audit trail to debug upstream retry bugs or replay data if your deduplication logic ever has a bug.<br>
- **Why Silver?** Silver is the cleansed and conformed layer. Using a unique identifier (like transaction_id or a row hash) alongside Spark's dropDuplicates() or a SQL MERGE / ROW_NUMBER() window function, Silver guarantees that downstream analytics and fraud reports count every valid transaction exactly once.

**Q31. Which layer removes duplicate events, and why do duplicates happen?**
Silver. Bronze keeps exactly what arrived, and the producer simulates the source, which really does send duplicates. They happen because of at-least-once delivery: a producer retries after a timeout even though the first send had succeeded. Silver keeps one row per event_id.

**Q32. What are the two kinds of "late data"?**
- Late in event time: an event arrives a few minutes after newer ones because of network delays. Spark's watermark handles this.
- Late by business date: a transaction from Jan 1 whose event is emitted on Jan 3 (delayed posting). Its event_ts is current, so streaming doesn't drop it, but the Jan 1 daily totals in Gold must be recalculated. In my data ~4% of events are 1–2 days late this way; I proved it by matching the date inside transaction_id to the file date.

**Q33. Why does the producer send the original `raw` line instead of `json.dumps(record)`?**
`json.dumps` rewrites the data: it changes spacing, and numbers can change too (`20.60` becomes `20.6`). Audits and hash checks downstream need the exact bytes the source sent, so the producer forwards the original line untouched. It's the same principle as the landing layer never cleaning files.

**Q34. How do you know a unit test is actually useful?**
Make it fail on purpose. Temporarily break the code (for example, use `raw = json.dumps(record)` instead of `raw = line`) and check that the test fails; then put the code back. A test that can't fail tests nothing. In my case, the "keep the original line" test only became meaningful once its input had odd spacing, because the wrong code would change it and the right code wouldn't.

**Q35. Why use a fixed random seed in a data replay tool? What would go wrong without one?** every run is different, so a test can pass once and fail the next time, you can't reproduce a bug someone reports, and you can't compare two runs fairly. With a seed, "random" becomes the same random, every time.

**Q36. Why does message_key() return None instead of raising an error?**  One bad record must not stop the whole stream. Bad data is expected, so it's passed on for the pipeline to quarantine (DLQ). But system failures (e.g. Redpanda down) should stop the producer loudly: handle expected data problems, fail fast on system problems.

**Q37. If 2% of events can arrive up to 5 minutes late, why must Spark's watermark be at least 5 minutes? What happens to those events if the watermark is shorter, say 1 minute?** <br>
 Watermark = latest event time seen − threshold. Spark keeps window state open until the watermark passes; events older than the watermark are dropped. With a 1-minute watermark, events 1–5 minutes late are lost. Trade-off: a longer watermark means more state in memory and later final results, so size it to the real lateness. Late-by-business-date events (1–2 days) aren't affected, because their event_ts is current.

**Q38. What is producer idempotence, and what does it not solve?** <br>
In general, idempotent means doing something twice gives the same result as doing it once. My project uses it in two places:<br>
- Idempotent pipeline (Stage 1): rerunning the file ingestion skips files already landed (SHA-256 markers), so there are no duplicates.
- Idempotent producer (Stage 2, enable.idempotence=True): each message gets a producer ID and a sequence number. If a send times out and the producer retries, the broker sees it already has that sequence number and ignores the repeat. So network retries can't create duplicates in the topic.<br>
What it doesn't solve: duplicates that are real separate sends, like the 70 exact-copy events per day in my source data. To the broker they're new messages, so they reach the topic, and Silver removes them by event_id. It also doesn't fix bad data or logic bugs upstream.

**Q39. Your replay run exited with `1` even though it had already sent everything. What happened, and how does this connect to "file first, marker second"?**
- **What happened:** the producer delivered all 202,501 messages, and every delivery was confirmed. Then, on the very last line, which logs the summary, it crashed with `NameError: name 'ogger' is not defined` (a typo for `logger`). So the work succeeded but the success was never reported: the script exited with `1`, which looked like a failure. I fixed the typo and ran it again, which sent all 202,501 messages a second time, and the topic held 405,002. Both independent checks (Redpanda's high-watermarks and a consumer reading everything back) caught it.
- **Connection to Stage 1:** it's the same "do the work, then record it" pattern. Sending the messages is the work (like uploading the file); a successful exit is the record that it's done (like writing the marker). A crash between the two means the next attempt repeats the work, causing duplicates. That's the safe side (at-least-once): nothing is lost, and duplicates can be removed. If success were recorded before the work, a crash would cause silent data loss.
- **Lesson:** never trust the exit code alone. Verify the result in the target system.

**Q40. Why didn't `enable.idempotence=True` prevent those duplicates?**
Idempotence only works within a single producer session, not across separate runs. With it on, the producer gets a unique Producer ID (PID) and numbers every message it sends (0, 1, 2…). If a network blip makes it retry message #5 during the same run, Redpanda sees the same (PID, sequence number) pair and drops the repeat. But running the script again creates a brand-new producer with a new PID, starting again from sequence 0, so Redpanda treats all 202,501 messages as new events.

**Q41. How could you make the replay safe to rerun?**
- **Pre-flight check in `main()`:** before sending anything, read the topic's high-watermarks with the Kafka admin/consumer API. If the topic isn't empty, log `event=replay_skipped reason=topic_not_empty` and stop, unless a `--force` flag is passed.
- **Downstream deduplication (Silver):** even if duplicates reach the raw topic and land in Bronze, Silver removes them by deduplicating on `event_id`, so fraud rules and Gold tables never double-count. It's `event_id`, not `transaction_id`, because one transaction can legitimately produce several events (for example created, then settled), each with its own `event_id`.

## Database extraction (Stage 3)

**Q42. Which tables do you extract fully and which incrementally, and why?**
Rule: small tables that rarely change → full; big tables that change → incremental.

| Table | Rows | Changes? | Extract | Why |
|---|---|---|---|---|
| transaction_types | 6 | almost never | full | copying 6 rows is cheaper than working out what changed |
| merchant_categories | 8 | almost never | full | same |
| branches | 40 | rarely | full | same |
| customers | 5,000 | addresses, risk bands, status | incremental | a real bank has millions of rows and only a few change per day |
| accounts | 8,000 | status, closures | incremental | same |

Transactions don't come through this door at all: they arrive as daily files and as Kafka events.

**Q43. Where do you store the watermark, and what happens if it's lost?**
In the landing bucket, next to the data, e.g. `landing/_state/core_customers.json`, for the same reason as the Stage 1 markers.
- **Lost or deleted:** the script thinks it has never run and extracts everything again. That gives duplicates but no data loss: the safe side, and Silver dedupes.
- **Saved too early** (before the data is written), then a crash: the next run starts after rows that never landed, and they're lost forever.

So: **write the data first, then the watermark.** It's the same pattern as the file-then-marker order in Stage 1 and the producer's exit code in Stage 2. It's the core idea of reliable pipelines.

**Q44. What's the classic trap with `WHERE updated_at > watermark`, and how do you avoid it?**
In Postgres, `now()` is the time a change *started*, not the time it was saved (committed). So a row can be stamped before the watermark but only become visible after the extract:

```
10:00:00.0  A clerk starts editing customer X → updated_at = 10:00:00 (not saved yet, invisible)
10:00:01.0  The extract runs; the newest row it can SEE is 10:00:00 → watermark = 10:00:00
10:00:02.0  The clerk's change is saved. Customer X: updated_at = 10:00:00
--- next run ---
WHERE updated_at > '10:00:00' → customer X is not > 10:00:00 → skipped forever
```

**Fix: a lookback (overlap) window.** Each run re-reads a little extra, e.g. `WHERE updated_at > watermark - 5 minutes`. Some rows get extracted twice, but a duplicate is safe (Silver dedupes), while a missed change is silent data loss. At-least-once again.

**Q45. Why put an index on `updated_at` for incremental extracts?**
Incremental extracts filter on `WHERE updated_at > watermark`. With an index, Postgres jumps straight to the recently changed rows (index scan). Without it, every extract scans the whole table (sequential scan). With millions of rows that's slow and puts heavy load on the live production database.

**Q46. Why set `updated_at` with a database trigger instead of trusting the application?**
The database is the single source of truth; applications are fallible. A new service, an emergency manual SQL fix or one forgotten code path could change a row without updating the timestamp, and the incremental pipeline would silently miss it forever. A `BEFORE UPDATE` trigger stamps every change at the storage layer, whoever made it.
Limit: a trigger can't help with **deleted** rows: there's no row left to carry a timestamp, so watermark extracts never see deletes. Solutions: soft deletes (an `is_active` flag) or change data capture (CDC).

**Q47. Why didn't the Postgres container create the `bank_admin` user, and how did you prove it?**
Postgres only runs its setup scripts (`/docker-entrypoint-initdb.d`) when its data volume is completely empty. Docker reused an old `banking-lakehouse_postgres_data` volume from an earlier attempt (same Compose project name), so Postgres skipped initialization and never created `bank_admin` or the tables. Proof: the logs had zero "running /docker-entrypoint-initdb.d/" lines even though `.env`, the container's environment and the SQL files were all correct. After removing only that Postgres volume (not `down -v`, which would also delete the other services' data) and restarting, the logs showed both scripts running and COPY 40/8/6/5000/8000.

**Q48. Why never build SQL with an f-string?** <br> SQL injection: text gets mixed into the command, so `"branches; DROP TABLE customers"` would run a second command. Table/column names → `sql.Identifier`; values → parameters (`%s`), sent separately from the SQL so they can never run as code.

**Q49. Why store the watermark as ISO text with the timezone?** <br>Postgres stores updated_at as TIMESTAMPTZ, so the watermark must carry its timezone too. If I saved a plain 2026-12-17 16:00 written in Nepal time (UTC+5:45) and it was later read as UTC, the next extract would start 5 hours 45 minutes in the wrong place: either skipping real changes (data loss) or re-reading hours of rows (duplicates). Python even refuses to compare a datetime with a timezone and one without (TypeError), which is a useful early warning. Keeping the microseconds matters too: rounding 10:00:00.123456 down to 10:00:00 re-reads rows, and rounding up could skip them. ISO text with the full precision and the offset avoids all of that.

**Q50. Why does each incremental run need its own file name (customers_<run_id>.csv), when the full reference extract was happy to overwrite the same file each day?** <br> a full extract is always the whole table, so overwriting it the same day just replaces a complete copy with another complete copy. An incremental file is only a slice, and the watermark has already moved past it. If Run D had overwritten Run A's file, those 5,000 rows would be gone from landing and never extracted again: permanent, silent loss.

**Q51. What happens if the extract crashes partway through?**
Each table has its own watermark, saved only after its data is landed.
- Crash between tables: finished tables keep their new watermark; unfinished ones restart from their old one. Nothing lost, nothing duplicated.
- Crash after a table's file lands but before its watermark is saved: the next run re-extracts those rows into a new file. That's a duplicate (safe, Silver dedupes), never a loss.

**Q52. Why one reference-table file per day, but one incremental file per run?**
A full extract is the whole table, so overwriting the same day's file just replaces a complete copy with another complete copy, and each day keeps one snapshot. An incremental file is only a slice of changes; reusing the name would erase earlier slices, and since the watermark has already moved past them, they'd never be extracted again.

**Q53. What does the catalog store, and what does SeaweedFS store?**
The Iceberg REST catalog stores table namespaces and the pointer to each table's current metadata JSON file, while SeaweedFS stores the actual data files (Parquet) and metadata/manifest files in the warehouse bucket.

**Q54. Why did we test a restart (Step D)? What would have broken later without it?**
We tested a restart to verify that the catalog persists its state across container reboots rather than keeping it only in memory. Without persistence, restarting Docker or your laptop would wipe all registered namespaces and table pointers—leaving your Parquet files orphaned in SeaweedFS and breaking every downstream Spark, dbt, or Streamlit query.

**Q55. What is an Iceberg snapshot, and how does time travel work?**
A snapshot is the table's state after one commit: a pointer to a manifest list, which lists manifests, which list the Parquet data files. Writes never change existing files; they add new files and a new snapshot. Time travel (`VERSION AS OF <snapshot_id>`) starts from an older snapshot, so Spark reads only the files that snapshot points to. Old files stay until snapshots are expired.

**Q56. Why bake the Iceberg jars into your own Spark image?**
Faster startup (no download each run), works offline, and every run uses exactly the same pinned versions. Downloading at startup (`--packages`) adds delay and fails if Maven Central is unreachable.

**Q57. Why do many small writes cause problems in Iceberg, and how do you fix it?**
Every write creates new data and metadata files, so frequent small writes (e.g. streaming) create thousands of tiny files and slow reads down. Fixes: compaction (rewrite small files into large ones) and snapshot expiry (delete files no snapshot needs), run as regular maintenance jobs.

**Q58. Why does one function return None for bad input while another raises an error?**
It depends on who produced the input. `message_key()` handles events from an upstream payment system, where corrupted payloads are expected; returning None keeps the stream alive and lets the bad line reach the dead-letter queue without blocking valid transactions. `ingestion_date_from_path()` reads paths that my own ingestion code wrote in an agreed layout (`ingestion_date=YYYY-MM-DD`). A path breaking that contract means a bug or misconfiguration in my pipeline, so it fails loudly before Spark can write a batch into the wrong partition. Rule: handle expected bad data; fail fast on broken contracts.

**Q59. Why do batch jobs get their Spark session from one shared factory (`get_spark`) instead of each job building its own?**
Connecting Spark to the lakehouse needs many exact settings: the Iceberg REST catalog URI, S3FileIO, the SeaweedFS endpoint, path-style access, the S3A connector and the UTC session timezone. Keeping them in one place (`get_spark()` plus `spark-defaults.conf`) means:
- **No copy-paste drift:** every Bronze, Silver and Gold job connects to the same catalog and storage with identical settings, so no job breaks because it missed a setting or has a typo.
- **One place to change:** if the catalog port changes or SeaweedFS is swapped for AWS S3, I update one file instead of every job.
- **Consistent behaviour:** every job uses the same defaults, e.g. UTC timestamps, so times don't shift between pipeline stages.
In my project the settings live in `spark-defaults.conf` (no secrets; credentials come from environment variables), and `get_spark()` is the single entry point every job calls.

**Q60. Your Spark job seemed stuck. How did you debug it?**
Without killing it, I checked the saved log, `docker stats` and `ps` inside the container. The Spark UI had fallen back to port 4042, which meant other Spark jobs held 4040/4041, and `ps` showed three copies of the same job competing for one container. I stopped them all, confirmed nothing had been committed (atomic Iceberg commits), and ran it once.

**Q61. Is your idempotent Bronze load safe if two runs overlap?**
No. Both runs could read "no files loaded yet" before either commits, then load the same files twice. It's safe for sequential runs, so the orchestrator must prevent overlap (e.g. Airflow `max_active_runs=1`) or the job needs a lock.

**Q62. What's the hardest bug you've fixed, and how did you find it?**
My Bronze job hung on its first catalog call for two days. I added step-by-step logging, used the Spark UI (no jobs, empty SQL tab) and a thread dump, which showed it was stuck before reading data. The breakthrough was reproducing it with the simplest tool: a one-line `spark-sql -e "SHOW NAMESPACES"` test, saving the full output and reading the `Caused by` line: the `spark.sql.session.timeZone` setting I'd added the day the hangs started was being read as empty, so every Spark session failed at startup. Fixing that one config line made the job run in 15 seconds. Lessons: test right after every config change, and read the full error instead of guessing.

**Q63. Why is your Bronze load safe to rerun even if a previous run crashed halfway through a write?**
Iceberg commits are atomic. Parquet files written before a crash aren't referenced by any snapshot, so the table (and its `_source_file` values) looks exactly as before the crashed run. The next run's "already loaded" check doesn't include those files, so it loads them again from scratch: nothing lost, nothing duplicated. The crash can leave orphan files in storage; they're invisible to queries and removed by Iceberg's remove-orphan-files maintenance.

**Q64. Why does a rerun with no new files create no snapshot, and why does that matter?**
When there are no new files, the job returns before writing, so nothing is committed. Empty commits on every scheduled run would pile up metadata files and snapshots, slowing query planning and adding storage calls. Skipping the write keeps the table history meaningful: one snapshot per real load.