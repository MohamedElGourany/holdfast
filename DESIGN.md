# Design

How Holdfast works and why it holds. The code is small enough to read next to this.

| Where | What |
| --- | --- |
| [`execution.py`](src/holdfast/execution.py) | runs the code of a workflow against its history |
| [`store.py`](src/holdfast/store.py) | what the worker that holds a run writes to it, always fenced |
| [`queue.py`](src/holdfast/queue.py) | leases, taking runs, limits, timers, schedules |
| [`client.py`](src/holdfast/client.py) | everything that comes from outside: start, signal, decide, cancel, retry |
| [`worker.py`](src/holdfast/worker.py) | the process around it |
| [`agent.py`](src/holdfast/agent.py), [`claude.py`](src/holdfast/claude.py) | the agent layer and the adapter for the Anthropic SDK |
| [`migrations/`](src/holdfast/migrations) | the tables |
| [`crash/`](crash) | the harness that tries to break all of this |

## What is promised

1. **A completed step is never run again.** Completed means that its result is committed.
2. **A step that a crash interrupts may run again.** Nobody can know whether it had its effect. So an effect on the outside
   happens at least once, and exactly once only if the other side recognises the idempotency key.
3. **A step whose effect is in the same database happens exactly once**, if it uses `ctx.transaction`. The effect and the
   record of the step are one commit.
4. **A worker that lost a run can write nothing to it**, whatever it still believes.
5. **Every run gets on** as long as some worker is alive, unless it fails or waits for something that does not come.

There is no exactly-once for the outside world, here or in any other system. Two exceptions to the first promise are on
purpose: a person who retries a run drops what came after the failed step, and `prune` forgets old runs entirely.

This all rests on PostgreSQL keeping what it has committed. Holdfast switches `synchronous_commit` on where it finds it
off. If you fail over to a replica that does not have the last commits, the steps in those commits run again.

## Replay

A workflow is an ordinary function. When a worker takes a run, the function starts from the top. Each request to its
context that is in the history is answered from there, and the first one that is not is carried out. This is the approach
of Azure Durable Functions, Cadence and Temporal. The alternative, a graph that is declared up front, needs no replay, but
makes every `if` and `while` a construct of its own.

**Values make the round trip.** A result is encoded, stored, and decoded by the return annotation of the step, also when it is
still in memory. Otherwise a workflow would see a dataclass on the first pass and a dict after a crash.

### Positions

Each request has a path. At the top level, requests are numbered 1, 2, 3. A `gather` takes a number for itself, and branch 0
of a gather at 5 numbers its own requests (5, 0, 1), (5, 0, 2). A branch runs in a task of its own, and only that task may make
requests for it. So the order in which parallel work happens to finish has no influence on any path. That is also why
`asyncio.gather` and `asyncio.timeout` around requests are refused with an explanation: what they do depends on timing.

`gather` waits for all branches, even if one fails, and raises the first error in the order of the arguments. If it raised the
first in time, a replay could take another way.

### When the code does not match

At each position the kind, the name and the arguments have to be the recorded ones, and at the end nothing may be left over.
Comparing the arguments also catches workflows that read the clock or a random number directly. A mismatch fails the run
with a message that names the position, what was recorded and what the code asked for. The workflow cannot catch it. Nothing
is lost by that: retry the run after fixing the code, and it goes on from its history.

`ctx.now()` is recorded. `ctx.random()` and `ctx.uuid()` need no record, since they follow from the id of the run and the
position by SHA-256.

### Changing code while runs are in flight

- `@app.workflow(version=2)`: a run stays with the version it was started with, and a worker only takes versions it has. Keep the old
  function until its runs are done. This is the simple way for large changes.
- `if await ctx.patched("name")`: leaves a mark in the history when it is reached for the first time, and is true from then on. For
  a run that already went past this place it is false, because the history has something else there. When the old runs are
  done, remove the condition. Marks without a counterpart in the code are skipped.

## Leases and fencing

A worker holds one lease, a row with a time at which it ends, for all of its runs. It extends it three times per lease from the
event loop. The clock is the one of the database, so the clocks of machines do not have to agree. One row for each worker
instead of one for each run keeps the number of writes independent of the number of runs.

A lease that has run out cannot be extended, even if nobody has noticed. The worker that finds this out drops everything
and starts over under a new id. Every worker looks for leases that have run out, marks their owners as lost and queues their
runs.

**A lease alone is not enough.** A process can stop for a minute at any point, between checking its lease and writing. So each
run has a counter, the fence, which goes up each time the run is taken. Every write names the fence of its worker, and is one
transaction of two parts:

```sql
WITH owner AS (SELECT ... FROM runs WHERE id = $1 AND fence = $2 AND status = 'running' FOR SHARE)
UPDATE steps ... FROM owner ...
```

`FOR SHARE` conflicts with the update that raises the fence. Either the write commits first and the next worker sees it, or
the fence is raised first and the write matches nothing. The weaker `FOR KEY SHARE` would let both happen.

Two more places need the same care. Taking runs locks the row of the worker, or one that was just declared dead could still
take a run that nobody would look for. And runs are taken back by looking at who holds them, not at who was just marked,
so that nothing is forgotten if this stops halfway.

**What a fence cannot do** is stop a worker that is awake but already lost from finishing the effect it was in the middle of.
That effect may come after the same step completed elsewhere. It carries the same idempotency key, which is one more reason
to use it.

## Transactions

| What | In one transaction |
| --- | --- |
| Beginning an attempt | the check of the fence, the row of the step, what is known of the attempt before |
| Completing a step | the check of the fence, the result |
| A transactional step | your changes, then the check of the fence, then the result |
| Taking a run | the check of the worker, the fence, the row that says who holds it from when |
| Taking a signal | the check of the fence, marking the signal as used, the result of the wait |
| Starting a child | the check of the fence, the child, the row of the step |
| Ending a run | the check of the fence, the result, the news for the parent |
| `start(connection=...)` | whatever the caller does, so that a run exists if and only if the order does |

In a transactional step the fence is checked last, because the lock lasts until the commit. A long transaction then blocks
nobody.

The commit of a beginning attempt does not wait for the disk. Nothing depends on it surviving a crash of the server: if the
row is gone, completing the step puts it back. This saves one of two disk writes per step.

**When the connection breaks during a commit**, nobody knows whether it went through. So every write can be repeated: each names
the number of its attempt, and one that finds its own result already there is content. [`test_fencing.py`](tests/test_fencing.py) sends each of them twice.
A transactional step cannot be repeated blindly. It begins a new attempt, and that is refused if the step turns out to be
completed.

Errors of the database are never blamed on a step. The write is tried again until it works or the lease is over.

## If the process dies here

`crash/worker.py` can kill itself at each of these moments, and [`test_crash_points.py`](tests/test_crash_points.py) checks the last column with real
processes and `SIGKILL`.

| The process dies | What is on record | What happens next |
| --- | --- | --- |
| after taking a run, before doing anything | who holds it | taken over when the lease ends |
| before a step has its effect | the attempt | the step runs, for the first time in effect |
| after the effect, before it is recorded | the attempt | **the step runs again**, with the same key |
| in a transactional step, before the commit | the attempt | rolled back, the step runs again |
| in a transactional step, after the commit | the result | goes on with the next step |
| after a result is recorded | the result | goes on with the next step |
| while waiting, before letting go of the run | the wait | taken over, waits again until the same time |
| after letting go | the run waits, held by nobody | nothing is lost, it was not running |
| after using a signal | the signal is used, the wait has its result | goes on with that signal |
| after starting a child | the child and the wait for it | the child runs, the parent is told |
| after the last step, before the end is recorded | all results | replayed, ends without running anything |
| after the end | the result | nothing |
| *the server* dies at any moment | everything that was committed | workers try again until it is back |

## Parking

A run that waits is let go: its tasks end, and the row says when to go on. A wait of three days occupies nothing but that row.
Waits shorter than a second stay in memory.

The run is parked when no branch runs code or a step. The danger is a signal that arrives just then: the last look has not
found it, and the sender sees a run that is still busy, so nobody wakes it. The usual remedy is to hold a lock from the
look to the parking. Instead there is a counter of events in the row of the run:

- Whoever sends something raises the counter and queues the run if it waits, in one update of the row.
- Whoever looks reads the counter first, and then looks.
- Parking is one update that only applies if the counter still has the value from before the look. With several waits it is the
  lowest of their values.

The updates of one row happen one after the other. If the sender is first, the counter has changed, and the run looks again. If
parking is first, the sender finds a waiting run and queues it. Reading the counter and looking have to be two statements:
a single one could wait for the row lock and return the new counter, while the rest of it still sees the old state.

## The queue

`FOR UPDATE SKIP LOCKED` lets workers take runs without waiting for each other. An index in the order of the queue makes this
cheap, as long as workers can run most of what is queued.

**Limits** need to count what others do. A queue with limits has a row, and taking from it locks that row first, so one worker at
a time counts and takes. Limits count runs that are being worked on. A run that sleeps or waits gives its place back.

**Notifications** make things fast and nothing depends on them. Everything they announce is also in a table, and workers look
there every second. PostgreSQL serialises the commits of transactions that notify, which bounds the throughput of one server.
[Numbers](README.md#numbers) are in the README.

**Schedules** are rows with the next time. Whoever finds one due locks it, starts the run and moves the time, in one transaction.
The key of the run contains the time, so even a mistake there could not start two. After an outage a schedule runs once, not
once for each time it missed.

**Runs that kill their worker** are given up after ten lost workers without a finished step in between.

## Agents

The loop is workflow code and has no state of its own. Which replies have been paid for, and how much of the budget is
gone, follows from the recorded steps. That is why budgets hold across crashes without any extra mechanism.

One thing cannot be known: whether a call that was cut off has been billed. It is counted like the call that succeeded in its
place. If the same call is cut off again and again, each time counts with the most it could have cost, so a crash loop ends
at the budget too.

An approval belongs to one position in the history. A second click on a decision can never answer the next question.

What the model writes is not trusted. It can only name tools the agent has, and the arguments are validated by their types.
Everything that goes wrong in a tool is reported back to the model instead of ending the run.

## Not supported, on purpose

- **Other databases.** Row locks, `SKIP LOCKED`, `LISTEN` and data-changing CTEs are the engine.
- **Histories without end.** The whole history is read each time a run is continued. Up to a few thousand steps this is fine, see
  the numbers. Split longer work into children.
- **Clean-up code on cancellation.** A cancelled run stops. To undo things, wait for a signal and do it in steps.
- **Stopping a thread.** Python cannot. A step in a thread that exceeds its time limit goes on in the background while the next
  attempt starts.
- **Repairing after compensation.** If a workflow caught a failure, undid earlier steps and then failed, a retry continues at the
  failed step and does not repeat what was undone. The dashboard shows which steps a retry has dropped.
- **Several databases.** `ctx.transaction` covers the database Holdfast lives in.

## Credits

- Replay of ordinary code against a history: Azure Durable Functions and Cadence, which became Temporal. The idea of a patch
  marker is Temporal's too.
- Keeping all state in PostgreSQL next to the data of the application, and committing both together: DBOS. The
  transactional outbox pattern is older and has the same root.
- Idempotency keys as part of the interface: the API of Stripe.
- Fencing tokens: Martin Kleppmann, *How to do distributed locking* (2016). Leases: Cary Gray and David Cheriton, *Leases: an
  efficient fault-tolerant mechanism for distributed file cache consistency* (1989).
- Queues on `SKIP LOCKED`: the pattern the feature was made for, as used by graphile-worker, River and others.

The code is my own.
