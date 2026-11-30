# Aurora Engine — Verification of Concurrent Program Models

PROMELA/[Spin](https://spinroot.com) model of the locking mechanism of *Aurora Engine*, a simplified distributed video processing pipeline.

Project for the module **Verification of Concurrent Program Models**, Winter Term 2026/27, Vietnamese-German University (instructor: Prof. Dr.-Ing. Ruth Schorr).

**Authors:** Tran Dinh Tuong, Giang Vy Hao, Dang Huu Trung Son, Josias Buchli

## Contents

- [Repository](#repository)
- [1. Introduction](#1-introduction)
- [2. System overview](#2-system-overview)
- [3. Aurora system functions](#3-aurora-system-functions)
  - [3.1 Locking mechanism (LM)](#31-locking-mechanism-lm)
  - [3.2 Leader election mechanism](#32-leader-election-mechanism)
- [4. PROMELA modeling](#4-promela-modeling)

## Repository

| File | Description |
|---|---|
| [`lock.pml`](lock.pml) | PROMELA model: workers, lock manager, database, leader and fault environment |
| [`aurora_system_comm.pml`](aurora_system_comm.pml) | PROMELA model: communication between client, leader and workers, and their use of the shared job database |
| [`figures/`](figures) | Figures used in this README |

Run the verification of the locking mechanism:

```bash
spin -a lock.pml
gcc -O2 -DSAFETY -o pan pan.c
./pan
spin -t -p lock.pml      # replay a counterexample trail, if one is found
```

Run the verification of the communication model:

```bash
# safety
spin -a aurora_system_comm.pml
gcc -O2 -DSAFETY -o pan pan.c
./pan

# liveness: every job eventually reaches the client
spin -a -DCHECK_LIVENESS aurora_system_comm.pml
gcc -O2 -DNFAIR=3 -o pan pan.c
./pan -a -f

# bug test: without the owner check, this run must report an error
spin -a -DBUG_NO_OWNER_CHECK aurora_system_comm.pml
gcc -O2 -DSAFETY -o pan pan.c
./pan
spin -t -p -c -DBUG_NO_OWNER_CHECK aurora_system_comm.pml
```

The parameters (number of workers, jobs, crashes and delays) are explained at the top of the file.

## 1. Introduction

Transcoding or analysing a video takes a lot of computing time, so video processing is usually split across several machines that work in parallel. Once these machines share data and can fail independently, a new class of errors appears. Two nodes may update the same record at once, processes may wait for each other forever, or two nodes may both act as leader. These errors depend on rare timing, so ordinary testing rarely finds them and struggles to reproduce them.

Model checking avoids this weakness by exploring every execution order of a finite model instead of a few chosen test runs. We use the Spin model checker and its language PROMELA to analyse *Aurora Engine*, a simplified distributed video processing pipeline. Our model covers job distribution, failure detection, leader election and locked access to shared data. We check the model against the requirements stated below, under the stated environmental assumptions.

## 2. System overview

Aurora Engine processes video jobs on a cluster of nodes. A client submits jobs to a *leader*, which hands them out to *worker nodes* and reports each job's status back to the client. If the leader fails, a leader election ([Section 3.2](#32-leader-election-mechanism)) chooses a new one. Nodes send each other periodic heartbeats; a node that stops sending them is treated as failed. The job list and job states live in a *shared database*, and a node may access it only while holding the lock issued by the *lock manager*.

### 2.1 System context

Figure 1 shows Aurora Engine in its environment. The system consists of the leader, the worker nodes, the lock manager and the shared database. Only the **client** talks to it directly, by submitting jobs to the current leader and receiving status updates and results. The **users** reach the system only through the client. The **underlying infrastructure** of machines and network sits below it, and its failures, such as crashed nodes or lost heartbeats, are what the system must tolerate.

<p align="center">
  <img src="figures/aurora-engine-system-overview.png" alt="High-level system overview of Aurora Engine" width="800"><br>
  <em>Figure 1: High-level system overview of Aurora Engine.</em>
</p>

### 2.2 System goals

- **G1:** Every submitted job is eventually processed and its result reported to the client.
- **G2:** The job data in the shared database stays consistent, because only one node at a time may modify it.
- **G3:** The system never deadlocks, and every node that requests the database lock eventually receives it.
- **G4:** There is at most one leader per election term, and a failed leader is eventually replaced.

## 3. Aurora system functions

### 3.1 Locking mechanism (LM)

Figure 2 shows the locking mechanism. Workers send their lock requests to the lock manager, which keeps them in a *request queue* and serves them in FIFO order.

The lock manager increments the token number each time it grants the lock, so the token number works as a *fencing token*. The data store remembers the highest token number it has accepted so far.

<p align="center">
  <img src="figures/lock-context.png" alt="Context diagram of the locking mechanism" width="700"><br>
  <em>Figure 2: Context diagram of the locking mechanism.</em>
</p>

**Environmental assumptions of the locking mechanism**

| ID | Assumption | Rationale |
|---|---|---|
| EA-LM-1 | Messages may be lost, duplicated, reordered or delayed, but not corrupted. A message that is sent again and again is eventually delivered. | Without eventual delivery, none of the liveness requirements could hold. |
| EA-LM-2 | A lease may expire while its holder still believes it holds the lock, for example after a long pause. | The lock manager may then grant the lock to another worker while the old holder still tries to write. |
| EA-LM-3 | The lock request queue never fails and keeps its contents when nodes fail. | This keeps the model small. |

**Safety requirements of the locking mechanism**

| ID | Requirement | Rationale |
|---|---|---|
| SREQ-LM-1 | A worker shall write to the data store only while it holds the lock. | The lock is the only thing that orders writes from different workers. |
| SREQ-LM-1a | At most one worker shall write to the data store at a time. | Two interleaved writes to the same job record could leave it in a mixed state. |
| SREQ-LM-1b | The data store shall reject a write whose token is lower than the highest token the data store has accepted. | A lower token means the writer has lost the lock, for example after a long pause, and may be writing stale data. |
| SREQ-LM-2 | The data store shall stay consistent in every reachable state, i.e. the following invariants shall hold: | Each invariant is an integrity rule behind goal G2, checked over the data store variables. |
| SREQ-LM-2a | A job's state shall only move forward, from *pending* to *assigned* to *done*. | A job that moves back, for example from *done* to *pending*, would be processed twice. |
| SREQ-LM-3 | Fencing tokens shall strictly increase, also across leader changes. | SREQ-LM-1b only works if no leader ever reuses a token. |
| SREQ-LM-4 | The lock service shall give the lock to another worker only after the holder has released it or its lease has expired. | Under EA-LM-1 and EA-LM-2, a paused worker may still believe it holds an expired lock. The lock service itself must never record two overlapping leases; SREQ-LM-1b and SREQ-LM-3 stop the stale worker. |

**Liveness requirements of the locking mechanism**

| ID | Requirement |
|---|---|
| LREQ-LM-1 | A worker that requests to write infinitely often shall write infinitely often. |
| LREQ-LM-2 | A worker whose request is in the queue shall eventually receive the lock. |
| LREQ-LM-3 | A worker that requests the lock infinitely often shall receive the lock infinitely often. |

### 3.2 Leader election mechanism

Leader election follows the Raft consensus algorithm ([Ongaro & Ousterhout, 2014](https://raft.github.io/raft.pdf)). Only the replicas of the lock service vote; workers do not. Each replica is in one of the four states in Figure 3:

<p align="center">
  <img src="figures/Aurora_Leader_Election.png" alt="State machine of a replica during leader election" width="750"><br>
  <em>Figure 3: State machine of a replica during leader election.</em>
</p>

- **Recovery.** Every replica starts here and becomes a follower once it is initialised.
- **Follower.** It accepts log entries and heartbeats from the current leader and resets its election timer on each one. It answers a vote request of its own term, granting at most one vote per term and only to a candidate whose log is at least as up to date as its own. If the timer runs out, it starts an election and becomes a candidate.
- **Candidate.** It increments its term, votes for itself and asks the other replicas for their votes. With a majority it becomes leader. If a leader of the same term contacts it, it returns to follower; if the timer runs out again, it starts a new election in a higher term.
- **Leader.** On taking office it rebuilds job assignments, lock ownership, the request queue and the token counter from its log, and appends a no-op entry so that entries from earlier terms can be committed. It then sends log entries and heartbeats to the followers, assigns jobs to workers and collects their status reports. It rejects vote requests of its own term.

A replica in any state that sees a higher term adopts it; a candidate or leader also steps down to follower.

**Environmental assumptions of leader election**

| ID | Assumption | Rationale |
|---|---|---|
| EA-LE-1 | Messages between replicas behave as in EA-LM-1. | Vote requests, votes and heartbeats travel over the same network as the lock messages. |
| EA-LE-2 | A replica may crash at any time and restarts in the *Recovery* state, but a majority of the replicas is up at all times. | Without a majority no candidate can win, so no election could ever finish. |
| EA-LE-3 | A replica keeps its current term, its vote and its log across a crash. | Raft stores these on disk. If a replica forgot its vote, it could vote twice in the same term. |
| EA-LE-4 | Eventually, only one replica at a time starts an election. | Raft gets this from randomised election timeouts, which the model abstracts away. Without it, split votes could repeat forever. |

**Safety requirements of leader election**

| ID | Requirement | Rationale |
|---|---|---|
| SREQ-LE-1 | There shall be at most one leader per term. | Two leaders in the same term could both grant the lock and break SREQ-LM-4. This is the election part of goal G4. |
| SREQ-LE-2 | A replica shall grant at most one vote per term. | Any two majorities share at least one replica, so this rule is what makes SREQ-LE-1 hold. |
| SREQ-LE-3 | The current term of a replica shall never decrease. | Replicas recognise a stale leader by its lower term. |
| SREQ-LE-4 | A newly elected leader shall hold every log entry committed in earlier terms. | The leader rebuilds the token counter from its log. A missing entry could make it reuse a token and break SREQ-LM-3. |

**Liveness requirements of leader election**

| ID | Requirement |
|---|---|
| LREQ-LE-1 | If the leader crashes, the remaining replicas shall eventually elect a new leader. |
| LREQ-LE-2 | A replica in the *Recovery* state shall eventually become a follower. |

The safety and liveness requirements of the locking mechanism must also hold across leader changes, under the assumptions of both the locking mechanism and leader election. The model therefore has to show three things: job and lock states stay consistent when nodes crash, no two replicas are leader in the same term, and workers resume without stale or conflicting writes after a new leader takes office.

## 4. PROMELA modeling

### 4.1 Lock mechanism

Our first counterexample demonstrates exactly EA-LM-2. A worker enters the critical section but pauses for some time, so its lock expires. The lock manager therefore grants the lock to another worker. The other worker can still request to write, because its token is higher than the fencing token. Both workers end up in the critical section, violating SREQ-LM-1.

<p align="center">
  <img src="figures/trace1.png" alt="Counterexample 1" width="750"><br>
  <em>Figure 4: Counterexample 1.</em>
</p>

With respect to SREQ-LM-2a, the lock mechanism cannot check whether a job got processed twice, as shown in *Counterexample 2* (Figure 5). There are two kinds of solutions:

- The database checks the write before accepting it, for example:
  1. Do not accept a write that carries the same job number but a different owner.<br>
     ⇒ If the previous worker truly failed, the job will never be processed.
  2. Reject a write based on an older version of the database state.<br>
     ⇒ Same consequence as (1).
- Or the problem is solved in how the leader conducts job reassignment, for example:
  3. The leader only reassigns a job in the next epoch, so that the database can reject writes of the old epoch.

<p align="center">
  <img src="figures/counterexample-lm2a.png" alt="Counterexample 2" width="750"><br>
  <em>Figure 5: Counterexample 2.</em>
</p>

We therefore take approach (3). In Listing 1, the database keeps an epoch per job, which is incremented whenever a reassignment happens. Any stale worker still working in the old epoch is rejected. The leader has to consult the database before reassigning, because a worker may already have finished the video without having notified the leader yet.

**Listing 1: Database processing epoch check and reassignment request**

```promela
do
:: worker2database ? WRITE, id, t_num, j, st, e ->
        if
        :: !EPOCH_OK(j, e) -> database2worker ! STALE, id, t_num   //job was reassigned
        :: EPOCH_OK(j, e) && t_num < token -> database2worker ! REJECT, id, t_num  //SREQ-LM-1b
        :: EPOCH_OK(j, e) && t_num >= token ->
                database2worker ! ACCEPT, id, t_num; write_counter++; assert(write_counter <= 1)
        fi

//reassignment from the leader: raise the epoch, hand back the current state
:: leader2database ? REASSIGN, j, wid ->
        atomic {
            if
            :: db[j].j_state == SUCCEEDED -> database2leader ! NOT_NEEDED, j, 0, 0
            :: else ->
                    db[j].epoch++;
                    db[j].assignee = wid;
                    database2leader ! REASSIGNED, j, db[j].epoch, db[j].j_state
            fi
        }
:: worker2database ? DONE, id, t_num, j, st, e -> ...
od
```

Listing 2 shows how we model EA-LM-1 in PROMELA. We limit the number of faults, which rules out things like infinite delay.

- **REORDERED:** the environment steals the oldest message and sends it back again, which puts it at the back of the channel.
- **LOST:** the environment steals the oldest message and does not send it back.
- **DUPLICATED:** `env()` takes a copy of the message and sends exactly the same message again.

**Listing 2: Fault environment**

```promela
#define FAULTS 2 //maximum faults
byte faults = FAULTS;

proctype env() {
    mtype m; bit wid;  //message type, wid
    end:
    do
    :: faults > 0 && nempty(worker2lock) ->
        atomic {
            worker2lock ? m, wid;
            faults--;
            if
            // LOST
            :: skip
            //REORDERED
            :: nfull(worker2lock) -> worker2lock ! m, wid
            fi
        }
    :: faults > 0 && nempty(worker2lock) && nfull(worker2lock) ->
        atomic {
            //DUPLICATED
            worker2lock ? <m, wid>;
            faults--;
            worker2lock ! m, wid
        }
    od
}
```
