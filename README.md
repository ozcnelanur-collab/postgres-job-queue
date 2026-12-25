# postgres-job-queue

A small job queue built on PostgreSQL, written in Go, with tests that prove it under concurrency.

**In short:** with a naive claim query, **887 of 1000 jobs (89%) were taken by more than one worker**. With `FOR UPDATE SKIP LOCKED` that dropped to **zero**, and the run also became **about 4x faster on my machine (6.3 s → 1.5 s)**.

| `claimdemo`, 1000 jobs, 10 workers | Naive (SELECT, then UPDATE) | `FOR UPDATE SKIP LOCKED` |
|---|---|---|
| Jobs taken more than once | **887 (89%)** | **0** |
| Total time (my machine) | 6.3 s | 1.5 s (~4x faster) |

Many workers take jobs from the same table at the same time. Three things can go wrong:

1. **Two workers take the same job**, so the job runs twice.
2. **A worker dies while holding a job**, so the job stays "running" forever.
3. **A dead worker comes back** (a "zombie") and writes its result over a job that was already given to another worker.

This project solves all three, and measures each fix against a naive version that fails.

| Package | Problem | Solution |
|---|---|---|
| `claim` | Two workers take the same job; low-priority jobs wait forever | Atomic claim with `FOR UPDATE SKIP LOCKED`; priority + aging |
| `lease` | A dead worker's job is lost; a zombie overwrites the result | Lease + heartbeat, a reaper loop that requeues expired jobs, and fencing: a stale attempt's write is rejected (like an HTTP 409) |

All time decisions use PostgreSQL's `now()`, never the worker's own clock.

> Code comments and test messages are in Turkish.

## Where this comes from

I built this as my part of a team project at [GDG on Campus İKÇÜ](https://github.com/GDGOnCampusIKCU): an ML training platform where users upload a dataset, pick a model, and a runner trains it in a container. I owned the job queue: making sure a job goes to exactly one runner, and what happens when a runner dies. The work took several weeks of experiments, tests and code reviews inside the team repository (which is private); this repository is a standalone, cleaned-up version of those experiments, so it arrives as a single commit.

## How the lease works

```mermaid
sequenceDiagram
    participant A as Worker A
    participant DB as PostgreSQL
    participant R as Reaper
    participant B as Worker B

    A->>DB: claim job (attempt 1)
    loop every heartbeat
        A->>DB: heartbeat (attempt 1)
    end
    Note over A: Worker A freezes or loses its network
    R->>DB: lease expired? mark attempt 1 lost, job back to queued
    B->>DB: claim job (attempt 2)
    B->>DB: finish (attempt 2) ✓ result saved
    Note over A: Worker A comes back (zombie)
    A->>DB: finish (attempt 1)
    DB-->>A: rejected: stale attempt (ErrStale, like HTTP 409)
```

The check and the write always happen in one SQL statement, so a heartbeat and the reaper can never both "win" for the same attempt.

## How to run

You only need **Docker** (Docker Desktop on Windows/macOS). Go is not required on your machine. Make sure Docker Desktop is running before you start (otherwise you get "failed to connect to the docker API").

```powershell
git clone https://github.com/ozcnelanur-collab/postgres-job-queue.git
cd postgres-job-queue
Copy-Item .env.example .env      # Linux/macOS: cp .env.example .env
```

Open `.env` and set your own password (letters and digits only, it goes into a URL).

Then run all tests, against a real PostgreSQL, with the Go race detector on:

```powershell
docker compose run --rm tests
docker compose down -v           # stop PostgreSQL and delete its data
```

Expected output:

```
ok   github.com/ozcnelanur-collab/postgres-job-queue/claim   ...
ok   github.com/ozcnelanur-collab/postgres-job-queue/lease   ...
```

The first run downloads the Go and PostgreSQL images, so it can take a few minutes.

### How it is set up

- `db`: PostgreSQL 16. It has **no published port**: it is only on an internal Docker network, so it cannot be reached from your machine or the internet.
- `tests`: a Go container on the internal network (to reach `db`) and the default network (to download Go modules).
- One PostgreSQL server, two databases: `claim` and `lease` (both packages use a table called `jobs`, with different columns). The code creates its own tables.

Without Docker, `go test ./...` still runs the tests that do not need a database; the PostgreSQL tests are skipped.

## Test results

Each fix is tested against a naive version, on a real PostgreSQL. Numbers are from one run (`go test -v`); the race-based numbers change a little on every run, but the correct versions never fail.

| What is tested | Naive version | This project |
|---|---|---|
| Claiming jobs with 10 workers, PostgreSQL (`TestPG_*`) | SELECT, then UPDATE: **91 jobs taken twice, 285 extra claims** | `FOR UPDATE SKIP LOCKED`: **no double claims** |
| Same race in memory, 1000 claims (`TestRun_NaiveQueue_*`) | Only 100 unique jobs; **the Go race detector does not see it** (it is a logic race, not a data race) | Each job exactly once |
| Starvation (`TestPG_Aging_*`) | Low-priority job never runs while high-priority jobs keep coming | With aging, an old low-priority job wins |
| Heartbeat vs. reaper, 200 rounds (`TestHeartbeatVsReaper_*`) | "Look, then write" reaper: in **almost every round** a heartbeat was accepted but the attempt was marked lost | Heartbeat won 122, reaper won 76, 2 heartbeats rejected; **never "alive and lost" at the same time** |
| Worker killed while running (`TestRunners_KilledRunnersJobCompletedByOther`) | Job would stay "running" forever | Another worker finished it after **1.26 s** (lease 1 s, heartbeat 200 ms, reaper loop 200 ms) |
| Zombie worker writes its result (`TestZombieRunner_FinishRejected`) | Overwrites the new attempt | **Rejected** (`ErrStale`, like HTTP 409); the result comes from the new attempt |
| Heartbeat request hangs (`TestRunner_StopsInTimeWhenHeartbeatHangs`) | Worker keeps running after its lease ended | Worker stops itself before the lease ends |

## What I learned

**"The race detector said OK" does not mean the code is correct.**
This surprised me the most. In the naive in-memory queue every memory access was protected by a mutex, but the lock was released between "look at the job" and "take the job". 1000 claims, only 100 unique jobs, and `go test -race` stayed silent. The detector looks at memory, not at the order of my steps. The test that was wrong was quiet, and the test that was right raised the alarm. Since then I count the results (a `claim_log` table) instead of trusting a green tool.

**The correct version was also the faster one.**
I expected `FOR UPDATE SKIP LOCKED` to cost something. It did the opposite: double claims went from 89% to zero and the run got about 4x faster, because there is no double work, one query per claim instead of two, and workers do not wait in line for the same row.

**"Look, then write" is a bug, even when it looks harmless.**
My first idea for the reaper was: SELECT the expired attempts, then UPDATE them. The naive reaper test shows it fails in almost every round: a heartbeat arrives in between, it is accepted, and the attempt is still marked lost. Doing the check and the write in one statement fixed it. I also wrote that naive version on purpose, to prove my test can really catch the bug.

**A hanging request is worse than a failing one.**
When the network breaks, a request often does not fail, it just waits. In my first version a worker could keep running after its lease ended because its heartbeat request was stuck. This was found in code review. Now the worker counts its lease from the moment it *sends* the heartbeat, gives the request a deadline, and stops a little early.

**Understanding the lease helped me review other people's code.**
In the team project, while reviewing a teammate's runner pull request, I noticed that if the lease was shorter than the time the runner needs before it starts the job (for example, downloading the dataset), the runner would lose the job before it even began. Knowing the timing rules from this work made that bug visible.

**Time comes from one clock.**
Every lease decision uses PostgreSQL's `now()`, never the worker's clock, so two machines with different clocks cannot disagree about who owns a job.

**Exactly-once is not free; at-least-once plus fencing is enough here.**
A worker that lost its network keeps running for a short time, so a job can run twice. That is fine because only the current attempt can write the result (the zombie gets a 409). If a job did something that cannot be repeated, like sending money, I would need an idempotency key.

**Small choices in the setup matter too.**
Both packages had a table called `jobs` with different columns, so I gave them two databases on one PostgreSQL server. And PostgreSQL has no published port: the tests reach it only through an internal Docker network.
