/*
 * Aurora Engine - communication model
 *
 * Models the messages between the client, the leader and the workers, and how
 * the leader and the workers use the shared job database. Leader election and
 * the lock manager are modelled in separate files. Here we assume:
 *   - there is exactly one leader and it never fails
 *   - the lock gives mutual exclusion and every request is eventually granted
 *   - nobody fails while holding the lock
 *
 * Parameters (change with -D, e.g. spin -a -DNUMBER_OF_JOBS=3 system_communication.pml)
 *   NUMBER_OF_WORKERS  number of workers                                 (default 3)
 *   NUMBER_OF_JOBS     number of jobs the client submits                 (default 2)
 *   MAX_CRASH          how many workers may crash                        (default 1)
 *   MAX_DELAY          how many live workers may be wrongly declared dead
 *                      because their heartbeats arrive too late          (default 1)
 *   MAX_CRASH + MAX_DELAY must be smaller than NUMBER_OF_WORKERS.
 *   With MAX_DELAY = 0 the "wrongly declared dead" cases are not checked.
 *
 * Checked properties
 *   - no job is completed twice
 *   - the client gets exactly one result per job, after the job was accepted
 *   - the database is only used while holding the lock
 *   - the leader's counters match the database, sends to workers never block
 *   - no deadlocks (invalid end states)
 *   - every job eventually reaches the client (LTL, needs -DCHECK_LIVENESS)
 *
 * How to run
 *   safety:    spin -a system_communication.pml
 *              gcc -O2 -DSAFETY -o pan pan.c && ./pan
 *   liveness:  spin -a -DCHECK_LIVENESS system_communication.pml
 *              gcc -O2 -DNFAIR=3 -o pan pan.c && ./pan -a -f
 *              (-DNFAIR=3: pan needs it for fairness with 3 or more workers)
 *   bug test:  spin -a -DBUG_NO_OWNER_CHECK system_communication.pml
 *              gcc -O2 -DSAFETY -o pan pan.c && ./pan        (this one must fail)
 *              SPIN stops at the first violation it finds. That is either the
 *              leader's counter check or "no job is completed twice".
 *   To replay an error trail, use the same -D flags:
 *              spin -t -p -c <flags> system_communication.pml
 */

#ifndef NUMBER_OF_WORKERS
#define NUMBER_OF_WORKERS 3
#endif
#ifndef NUMBER_OF_JOBS
#define NUMBER_OF_JOBS 2
#endif
#ifndef MAX_CRASH
#define MAX_CRASH 1
#endif
#ifndef MAX_DELAY
#define MAX_DELAY 1
#endif

/* at least one worker has to stay usable, otherwise jobs can never finish */
#if MAX_CRASH + MAX_DELAY >= NUMBER_OF_WORKERS
#error "MAX_CRASH + MAX_DELAY must be smaller than NUMBER_OF_WORKERS"
#endif

#define NOBODY     255
#define LEADER_ID  NUMBER_OF_WORKERS      /* workers have the ids 0 .. NUMBER_OF_WORKERS-1 */

/* job states in the database */
#define NOT_SUBMITTED           0
#define PENDING                 1
#define ASSIGNED                2
// #define PARTIALLY_PROCESSED     3
#define COMPLETED               3

mtype = { SUBMIT, ACCEPTED, RESULT, ASSIGN, FINISHED };

/* All channels are buffered, reliable and FIFO. The buffers are big enough
   that a send never has to wait. */
chan client_to_leader     = [NUMBER_OF_JOBS]   of { mtype, byte };        /* SUBMIT job */
chan leader_to_client     = [2*NUMBER_OF_JOBS] of { mtype, byte };        /* ACCEPTED job, RESULT job */
chan leader_to_worker[NUMBER_OF_WORKERS] = [1]    of { mtype, byte };        /* ASSIGN job */
chan worker_to_leader     = [NUMBER_OF_WORKERS]   of { mtype, byte, byte };  /* FINISHED worker job */

/* The leader only notices a failed worker through missing heartbeats.
   SPIN has no clock, so we do not send the heartbeats themselves. Instead a
   failing worker puts its id into this channel and the leader reads it at
   some later point. That later point is the heartbeat timeout. */
chan heartbeat_timeout = [NUMBER_OF_WORKERS] of { byte };


/* ---------- Shared database and lock ---------- */

typedef Job {
  byte state;
  byte worker     /* who the job is assigned to, NOBODY if no one */
};
Job db[NUMBER_OF_JOBS];

/* Simple stand-in for the lock manager. The lock team's model replaces
   these two inlines. The critical sections below are normal sequences, not
   d_steps, so other processes can run while one holds the lock. Only the
   lock keeps them away from the database. */
byte lock_holder = NOBODY;

inline acquire_lock(id) {
  atomic { lock_holder == NOBODY -> lock_holder = id }
}

inline release_lock(id) {
  d_step { assert(lock_holder == id); lock_holder = NOBODY }
}

/* Only used to check the properties, not part of the real system */
byte crash_count = 0;
byte delay_count = 0;
byte times_completed[NUMBER_OF_JOBS];
bool client_done = false;


/* ---------- Client ---------- */

proctype Client() {
  byte sent = 0, received = 0, job;
  bool accepted[NUMBER_OF_JOBS], has_result[NUMBER_OF_JOBS];

  do
  :: sent < NUMBER_OF_JOBS ->
       client_to_leader ! SUBMIT(sent);
       sent++
  :: leader_to_client ? ACCEPTED(job) ->
       assert(!accepted[job]);
       accepted[job] = true
  :: leader_to_client ? RESULT(job) ->
       /* one result per job, and only after the job was accepted */
       assert(accepted[job] && !has_result[job]);
       has_result[job] = true;
       received++
  :: received == NUMBER_OF_JOBS -> break
  od;
  client_done = true
}


/* ---------- Leader ---------- */

/* First pending job in the database. Only call while holding the lock. */
inline find_pending_job(j) {
  j = 0;
  do
  :: j == NUMBER_OF_JOBS -> break
  :: j < NUMBER_OF_JOBS && db[j].state == PENDING -> break
  :: j < NUMBER_OF_JOBS && db[j].state != PENDING -> j++
  od
}

/* First worker that is not busy and not presumed dead */
inline find_idle_worker(w) {
  w = 0;
  do
  :: w == NUMBER_OF_WORKERS -> break
  :: w < NUMBER_OF_WORKERS && !is_busy[w] && !presumed_dead[w] -> break
  :: w < NUMBER_OF_WORKERS && (is_busy[w] || presumed_dead[w]) -> w++
  od
}

/* Send the result to the client, but never twice for the same job */
inline send_result(j) {
  if
  :: !result_sent[j] ->
       assert(times_completed[j] == 1);
       result_sent[j] = true;
       leader_to_client ! RESULT(j)
  :: else -> skip
  fi
}

proctype Leader() {
  byte job, w, db_state;
  bool is_busy[NUMBER_OF_WORKERS];
  byte busy_with[NUMBER_OF_WORKERS];        /* the job worker w is working on */
  bool presumed_dead[NUMBER_OF_WORKERS];    /* heartbeat timeout seen, w gets no more jobs */
  bool result_sent[NUMBER_OF_JOBS];
  byte pending = 0;          /* number of PENDING jobs in the database */
  byte idle = NUMBER_OF_WORKERS;            /* number of idle workers that are not presumed dead */

end_loop:
  do
  :: client_to_leader ? SUBMIT(job) ->
       /* store the new job and confirm it to the client */
       acquire_lock(LEADER_ID);
       {
         assert(lock_holder == LEADER_ID && db[job].state == NOT_SUBMITTED);
         db[job].state = PENDING;
         db[job].worker = NOBODY;
         pending++
       };
       release_lock(LEADER_ID);
       leader_to_client ! ACCEPTED(job)

  :: pending > 0 && idle > 0 ->
       /* give the next pending job to an idle worker */
       acquire_lock(LEADER_ID);
       {
         assert(lock_holder == LEADER_ID);
         find_pending_job(job);
         find_idle_worker(w);
         assert(job < NUMBER_OF_JOBS && w < NUMBER_OF_WORKERS);
         db[job].state = ASSIGNED;
         db[job].worker = w;
         is_busy[w] = true;
         busy_with[w] = job;
         pending--;
         idle--
       };
       release_lock(LEADER_ID);
       assert(len(leader_to_worker[w]) == 0);   /* the worker has no unread job */
       leader_to_worker[w] ! ASSIGN(job)

  :: worker_to_leader ? FINISHED(w, job) ->
       d_step {
         if
         :: is_busy[w] && busy_with[w] == job ->
              is_busy[w] = false;
              busy_with[w] = NOBODY;
              idle++
         :: else ->
              /* late message from a worker we already gave up on */
              assert(presumed_dead[w])
         fi
       };
       send_result(job)

  :: heartbeat_timeout ? w ->
       assert(!presumed_dead[w]);
       presumed_dead[w] = true;
       if
       :: !is_busy[w] ->
            idle--
       :: else ->
            job = busy_with[w];
            is_busy[w] = false;
            busy_with[w] = NOBODY;

            /* check in the database how far the worker got */
            acquire_lock(LEADER_ID);
            {
              assert(lock_holder == LEADER_ID && db[job].worker == w);
              db_state = db[job].state;
              if
              :: db_state == ASSIGNED ->
                   /* not finished, put it back in the queue */
                   db[job].state = PENDING;
                   db[job].worker = NOBODY;
                   pending++
              :: else ->
                   /* finished, but the worker failed before reporting it */
                   assert(db_state == COMPLETED)
              fi
            };
            release_lock(LEADER_ID);

            if
            :: db_state == COMPLETED -> send_result(job)
            :: else -> skip
            fi
       fi
  od
}


/* ---------- Worker ---------- */

/* A worker fails at most once, either by crashing or by its heartbeats
   arriving too late so that the leader gives up on it (it keeps running). */
inline crash() {
  atomic {
    crash_count < MAX_CRASH && !has_failed ->
    crash_count++;
    has_failed = true;
    crashed = true;
    heartbeat_timeout ! me
  }
}

inline heartbeat_delay() {
  atomic {
    delay_count < MAX_DELAY && !has_failed ->
    delay_count++;
    has_failed = true;
    heartbeat_timeout ! me
  }
}

inline maybe_fail() {
  if
  :: crash()
  :: heartbeat_delay()
  :: skip
  fi
}

proctype Worker(byte me) {
  byte job;
  bool still_mine;            /* the database says the job is assigned to me */
  bool has_failed = false;
  bool crashed = false;

end_waiting:
  do
  :: leader_to_worker[me] ? ASSIGN(job) ->
       /* read the job from the database */
       acquire_lock(me);
       {
         assert(lock_holder == me);
         still_mine = (db[job].state == ASSIGNED && db[job].worker == me)
       };
       release_lock(me);

       if
       :: !still_mine ->
            skip    /* old assignment, the job was moved to another worker */
       :: else ->
            /* encoding the video is not modelled, but we can fail meanwhile */
            maybe_fail();
            if
            :: crashed -> break
            :: else -> skip
            fi;

            /* save the result, but only if the job is still ours */
            acquire_lock(me);
            {
              assert(lock_holder == me);
#ifdef BUG_NO_OWNER_CHECK
              still_mine = true;
#else
              still_mine = (db[job].state == ASSIGNED && db[job].worker == me);
#endif
              if
              :: still_mine ->
                   db[job].state = COMPLETED;
                   db[job].worker = me;
                   times_completed[job]++;
                   assert(times_completed[job] == 1)    /* no job is completed twice */
              :: else -> skip
              fi
            };
            release_lock(me);

            if
            :: !still_mine -> skip
            :: else ->
                 /* the result is saved, but not reported yet */
                 maybe_fail();
                 if
                 :: crashed -> break
                 :: else -> worker_to_leader ! FINISHED(me, job)
                 fi
            fi
       fi

  /* we can also fail while waiting for work */
  :: crash() -> break
  :: heartbeat_delay()
  od
  /* we only leave the loop after a crash, so the process just ends here */
}


init {
  byte i = 0;
  atomic {
    run Client();
    run Leader();
    do
    :: i < NUMBER_OF_WORKERS -> run Worker(i); i++
    :: else -> break
    od
  }
}

#ifdef CHECK_LIVENESS
ltl all_jobs_done { <> client_done }
#endif
