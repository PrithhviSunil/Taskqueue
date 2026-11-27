# Distributed Task Queue

A PostgreSQL-backed distributed job queue built with Java and Spring Boot. It allows multiple workers to process background jobs concurrently while handling failures, retries, and worker crashes.

The goal was to build a reliable task processing system that could handle high job throughput without losing tasks or allowing multiple workers to claim the same job.

## Features

- **Concurrent workers:** Multiple workers process jobs simultaneously using PostgreSQL's `FOR UPDATE SKIP LOCKED` to prevent duplicate job claims.
- **Automatic retries:** Failed jobs are retried using exponential backoff with jitter to avoid overwhelming the system.
- **Dead-letter queue:** Jobs that exceed the retry limit are moved to a separate queue for inspection.
- **Crash recovery:** Lease-based job tracking allows abandoned jobs to be recovered when a worker crashes.
- **Batch processing:** Workers claim multiple jobs in a single database operation to reduce round trips and improve throughput.

## Architecture

The system uses PostgreSQL to manage job state and coordinate multiple workers.

1. **Job submission:** Applications enqueue jobs, which are stored in PostgreSQL.
2. **Job claiming:** Workers poll the database and claim available jobs using `FOR UPDATE SKIP LOCKED`.
3. **Job execution:** Workers process claimed jobs concurrently.
4. **Completion:** Successfully processed jobs are marked as completed.
5. **Failure handling:** Failed jobs are retried with exponential backoff. Jobs that exceed the retry limit are moved to the dead-letter queue.
6. **Crash recovery:** Leases allow the system to identify jobs abandoned by workers and make them available again.

## Tech Stack

- Java
- Spring Boot
- PostgreSQL
- Docker

## Performance

Benchmarked the queue under concurrent workloads.

| Metric | Result |
|---|---:|
| Job processing throughput | 6,230+ jobs/sec |
| Job enqueue throughput | 5,000+ jobs/sec |
| p99 latency | 7 ms |
| Jobs recovered during failure testing | 10,000 / 10,000 |
| Forced worker crashes tested | 5 |

### Optimizations

The initial implementation processed approximately 2,946 jobs/sec.

After profiling the system, database round trips were identified as a bottleneck. I implemented batch job claiming to reduce the number of database operations, increasing throughput to over 6,200 jobs/sec.

## Reliability Testing

Tested failure scenarios by forcibly terminating workers while they were processing jobs.

- Verified that abandoned jobs could be recovered through lease expiration.
- Tested retry behavior for failed jobs.
- Verified that jobs were not claimed by multiple workers simultaneously.
- Successfully recovered 10,000 jobs across 5 forced worker crashes without losing any jobs.

## What I Learned

Building this project gave me a better understanding of:

- Database-level concurrency control and transaction isolation.
- Designing background processing systems with multiple workers.
- Handling failures in distributed systems.
- Improving database performance through batching.
- Measuring throughput and latency under concurrent workloads.
