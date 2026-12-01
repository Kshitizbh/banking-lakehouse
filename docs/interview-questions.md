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
