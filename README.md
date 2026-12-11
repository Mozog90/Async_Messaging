# AD371 Week 06 — Asynchronous REST API + RabbitMQ Queue

A small working prototype of **real asynchronous job processing**. A FastAPI endpoint accepts requests, RabbitMQ buffers jobs, a separate Python worker runs them, and Redis stores statuses for polling. This is a **new, standalone assignment project**; it does not change RequestTask or other repositories.

## Architecture

```text
Browser / curl
    |  POST /api/jobs -> HTTP 202 + Job ID
    |  GET /api/jobs/{id} -> queued / processing / completed / failed
    v
FastAPI (localhost:8082) ----------> Redis (job status store, AOF persisted)
    |
    | publisher confirms + persistent messages
    v
RabbitMQ (durable jobs queue) ------> Worker (3 seconds per job)
                                      |   | explicit ACK on success
                                      |   | bounded retry on failure
                                      |   v
                                      +-> jobs.retry (1.5s delay) -> jobs
                                      +-> jobs.dead (dead-letter queue)
                                      |
                                      +-> Redis status updates
```

Four Docker Compose services: `api`, `worker`, `rabbitmq`, and `redis`. Only the API (`127.0.0.1:8082`) and RabbitMQ Management UI (`127.0.0.1:15672`) are exposed to the host. Redis and the AMQP broker port are internal to Docker. RabbitMQ and Redis have named persistent volumes.

## Run the project (PowerShell)

Requirements: Docker Desktop with Docker Compose. From the project folder:

```powershell
docker compose up --build -d
docker compose ps
```

Open **http://localhost:8082/** for the dashboard. The API docs are at **http://localhost:8082/docs**.

RabbitMQ Management: **http://localhost:15672** (`demo` / `demo-pass` — demonstration credentials only). Inspect the `jobs`, `jobs.retry`, and `jobs.dead` queues there. Do not use these credentials for a real deployment.

Health check:

```powershell
curl.exe -i http://localhost:8082/healthz
```

## Submit and poll one job

```powershell
$body = @{ task = 'Generate weekly report' } | ConvertTo-Json
$receipt = Invoke-RestMethod -Method Post -Uri http://localhost:8082/api/jobs -ContentType 'application/json' -Body $body
$receipt | Format-List
Invoke-RestMethod -Uri "http://localhost:8082/api/jobs/$($receipt.id)" | Format-List
```

The POST should return **HTTP 202 Accepted** with a unique UUID and `status_url` (to see the HTTP code, use Chrome DevTools Network or `curl.exe -i`). After approximately three seconds **of worker processing**, GET transitions from `queued` to `processing` to `completed`. HTTP response time is measured in DevTools, not hard-coded or guaranteed below 100 ms on every computer.

For a response with HTTP headers:

```powershell
curl.exe -i -X POST http://localhost:8082/api/jobs -H "Content-Type: application/json" -d '{"task":"Generate report"}'
```

**PowerShell note:** If your PowerShell quoting causes the `curl.exe` body to be malformed, use `Invoke-RestMethod` above; that is the recommended Windows route.

## QA demo: burst buffering (five jobs)

```powershell
1..5 | ForEach-Object {
  $payload = @{ task = "Report $_" } | ConvertTo-Json
  Invoke-RestMethod -Method Post -Uri http://localhost:8082/api/jobs -ContentType 'application/json' -Body $payload
}
docker compose logs --tail=40 worker
```

In RabbitMQ Management, inspect the `jobs` queue. `prefetch_count=1` and one worker keep consumption sequential while messages wait in the broker. Check that the five job IDs complete with no application crashes.

## QA demo: worker outage and recovery

```powershell
docker compose stop worker
```

Submit **two new jobs** via the dashboard or the PowerShell POST command while the worker is stopped. They should remain `queued`; the API should still return HTTP 202. In RabbitMQ Management, check the queued message count. Then:

```powershell
docker compose start worker
docker compose logs --tail=60 worker
```

Poll the job IDs until both show `completed`. This proves queue buffering during the worker outage. To demonstrate recovery of a truly **unacknowledged in-flight delivery**, force-kill a worker while it is `processing` and observe RabbitMQ requeue/redelivery after reconnection; stop the worker with `docker compose stop worker` first if you need to control when it resumes. For the assignment, do not claim a worker crash test passed without seeing the results.

## QA demo: retries, dead letters, and idempotency

The dashboard's `Simulated failure` control lets you test retry logic safely:

- `none`: normally finishes after the simulated three seconds.
- `once`: intentionally fails on the first attempt, then succeeds on the retry.
- `always`: fails three attempts (initial + two retries); status becomes `failed` and the message is moved to `jobs.dead`.

The worker uses `auto_ack=False` and sends an explicit `basic_ack` **only after successful completion**, or after confirmed republishing to the delayed retry queue. For malformed messages and exhausted retries, `basic_nack(requeue=False)` directs the broker to the dead-letter queue. If Redis or retry publishing fails, `basic_nack(requeue=True)` retains the original delivery. Every job has a UUID and completed jobs are skipped if redelivered, making the **simulated result idempotent**. Production side effects such as charging cards require their own transactional idempotency safeguards.

Inspect logs with:

```powershell
docker compose logs --tail=80 api worker
```

## Browser QA

Open Chrome DevTools at **http://localhost:8082/**:

- **Network:** submitting a job returns HTTP **202**; polling uses **GET 200**.
- **Console:** no unhandled JavaScript errors.
- **Responsive:** check desktop and mobile (375px or 320px). The dashboard uses a single-column layout.
- **Edge cases:** empty task is rejected by the HTML form or API validation (HTTP 422), unknown job UUID returns HTTP 404, and status polling continues if worker is stopped.

## Design audit and AI disclosure

**Tool:** OpenAI ChatGPT (GPT-6). The user submitted the instructor's complete Week 06 assignment as the input that led to this implementation. That exact pasted input is preserved in [`AI_PROMPT.txt`](AI_PROMPT.txt) without rewriting it. It is an **instructor assignment pasted into ChatGPT**, not an invented sequence of student-authored prompts.

| Risk from AI-generated drafts | This implementation / correction |
|---|---|
| Fake in-memory queue | Uses a **real RabbitMQ broker**, separate from API and worker. |
| Awaiting slow work inside HTTP handler | API only publishes the job and returns 202. Worker sleeps three seconds independently. |
| Auto-ACK loses in-flight jobs | `auto_ack=False`; ACK after success, NACK for failed deliveries. |
| Lost messages on broker restart | Durable queues, persistent AMQP messages, publisher confirms, RabbitMQ data volume. |
| Poison messages loop forever | Bounded retry (two extra attempts), delayed retry queue, and dead-letter queue. |
| Duplicate work on redelivery | Status keyed by UUID; completed simulated jobs are skipped. |
| No progress tracking | Redis persisted status store + GET polling endpoint + live UI. |

**Limitations:** This is an assignment prototype, not a production exactly-once system. Redis persistence and RabbitMQ durability reduce loss risk but do not make the status update and publish atomic. An ambiguous producer failure can leave a published job marked `enqueue_failed`; a real system needs a transactional outbox or reconciliation. The retry queue uses a RabbitMQ TTL/DLX pattern and a single worker. The worker's idempotency covers its simulated result, not arbitrary external side effects. No TLS, authentication, or separate secrets manager is configured for this local demonstration.

References:
- [RabbitMQ Work Queues and manual acknowledgments](https://www.rabbitmq.com/tutorials/tutorial-two-python)
- [RabbitMQ Consumer Acknowledgements and Publisher Confirms](https://www.rabbitmq.com/docs/confirms)
- [RabbitMQ Dead Letter Exchanges](https://www.rabbitmq.com/docs/dlx)

## QA checklist / evidence

| Instructor QA requirement | Status |
|---|---|
| HTTP 202 and UUID / queued -> completed | **Pending test on your Docker Desktop** |
| Five-job burst buffered and drained | **Pending** |
| Worker stopped, two jobs queued, worker restarted | **Pending** |
| In-flight worker crash and redelivery | **Pending** |
| DevTools 202 / 200, browser Console | **Pending** |
| Responsive desktop and mobile | **Pending** |
| Unit tests for job-state/retry helper functions | **10 tests passed in creation environment** |

Run the standalone unit tests without Docker if Python 3 is installed:

```powershell
python -m unittest discover -s tests -v
```

Do not mark manual QA tests passed until you see successful output on your own computer or record the results. The assignment video is required separately and must show your face and screen for **5–7 minutes**. No video scripts are stored in this project.

## Stop / reset

```powershell
docker compose down
```

This stops containers but keeps broker and status-store data in Docker volumes. **Only if you want to erase test data**, run `docker compose down -v` (destructive).

## Submission fields

- Live Demo URL: `N/A - Local Docker Architecture` (explicitly permitted for this assignment)
- GitHub Repository: your published repository URL (not yet created by this package)
- Video Demonstration: your actual video URL and timestamps (not yet recorded)
