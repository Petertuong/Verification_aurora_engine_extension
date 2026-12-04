/* Leader election for Aurora: replicas A, B, C are nodes 0, 1, 2.
   Raft-style election over a replicated log: a committed entry stays on a
   majority, so it survives the loss of one replica. A leader writes committed
   entries to the store, modelled as two global variables that reject an older
   term. The actual lock mechanism is not part of this model.

   Two processes, two atomics:
     Replica      one event at a time: read one message, update its own
                  variables, send at most one message. Two exceptions, both
                  on purpose: the store is two shared variables, so handing
                  an entry to the store writes them and becoming ready reads
                  them; and whether a message can be read depends on cut
                  (the network). Assertions read everything: that is the
                  verifier watching, not the replica.
     Environment  everything a replica does not control: crashes, the
                  partition, lost messages, and when an election timer fires.
                  It tells a replica about its timer or its crash with a
                  message on signal[i].
   Each process makes each of its events indivisible with one atomic.

   Fault budgets, override with -D:
     CRASHES     crashes; term, vote and log survive (VICTIM=i: only replica i crashes)
     PARTITIONS  times A is cut off from B and C; the cut always heals
     FAULTS      lost requests
     EXTRA       timeouts outside the EA-LE-4 window (premature, stale log, split vote)
     PROPOSE     A proposes REASSIGN(W1) once while it is a ready leader
   MUTATION 1-6 each switch on one known bug. */

#ifndef CRASHES
#define CRASHES 1
#endif
#ifndef PARTITIONS
#define PARTITIONS 1
#endif
#ifndef FAULTS
#define FAULTS 1
#endif
#ifndef EXTRA
#define EXTRA 1
#endif
#ifndef PROPOSE
#define PROPOSE 1
#endif
#ifndef MUTATION
#define MUTATION 0
#endif
#ifndef MAX_TERM
#define MAX_TERM (2 + CRASHES + PARTITIONS + FAULTS + 2 * EXTRA)
#endif
#if MAX_TERM < 2 || MAX_TERM > 29
#error MAX_TERM must be between 2 and 29: log indexes are stored in 5 bits
#endif
#if CRASHES > 7 || PARTITIONS > 7 || FAULTS > 7 || EXTRA > 7
#error fault budgets are stored in 3 bits
#endif
#define MAX_LOG (MAX_TERM + 1 + PROPOSE)

#define N     3       /* replicas */
#define MAJ   2       /* majority of N */
#define NONE  3       /* no vote (fits in 2 bits) */
#define NOOP  0       /* commands */
#define RW0   1
#define RW1   2

/* A log entry stores its term and command in one byte; 0 is an empty slot. */
#define entry(term, cmd)  ((term) * 4 + (cmd))
#define termOf(e)         ((e) / 4)
#define lastTerm(i)       termOf(node[i].log[node[i].last])

/* The two replicas other than me. */
#define P1  ((me + 1) % N)
#define P2  ((me + 2) % N)
#define my  node[me]       /* this replica's own variables */

#define alive(i)      (node[i].role != Down)
#define linked(i, j)  (!cut || ((i) != 0 && (j) != 0))

/* A log ending in (lt, ln) is at least as up to date as replica i's log. */
#define upToDate(lt, ln, i)  ((lt) > lastTerm(i) || \
                              ((lt) == lastTerm(i) && (ln) >= node[i].last))

#define votes(i)   (node[i].granted[0] + node[i].granted[1] + node[i].granted[2])
#define holds(i, j) (node[i].match[j] >= node[i].last)    /* j holds i's whole log */
#define stored(i)  (holds(i, 0) + holds(i, 1) + holds(i, 2))

/* EA-LE-4, the election window. The Environment fires replica i's election
   timer only when i hears no leader of its term, a majority would accept its
   log, and no other such candidate is running; a candidate retries only once
   its last round of votes is over. Equal-term candidates are ordered by ID. */
#define canTimeout(i)   ((node[i].role == Follower || node[i].role == Candidate) && \
                         node[i].term < MAX_TERM)
#define hears(i, j)     ((j) != (i) && node[j].role == Leader && \
                         node[j].term >= node[i].term && linked(i, j))
#define accepts(i, j)   ((j) != (i) && alive(j) && linked(i, j) && \
                         upToDate(lastTerm(i), node[i].last, j))
#define eligible(i)     (accepts(i, 0) + accepts(i, 1) + accepts(i, 2) >= MAJ - 1)
#define rival(i, j)     ((j) != (i) && node[j].role == Candidate && eligible(j) && \
                         (node[j].term > node[i].term || \
                          (node[j].term == node[i].term && \
                           (node[i].role == Follower || (j) < (i)))))
#define roundDone(i, j) (!linked(i, j) || !alive(j) || \
                         (node[i].asked[j] && empty(REQ(i, j)) && empty(REP(j, i))))
#define retryAllowed(i) (roundDone(i, ((i) + 1) % N) && \
                         roundDone(i, ((i) + 2) % N) && votes(i) < MAJ)
#define noLeader(i)     (!hears(i, 0) && !hears(i, 1) && !hears(i, 2))
#define noRival(i)      (!rival(i, 0) && !rival(i, 1) && !rival(i, 2))
#if MUTATION == 6
#define window(i)       noLeader(i)
#else
#define window(i)       (noLeader(i) && eligible(i) && noRival(i) && \
                         (node[i].role == Follower || retryAllowed(i)))
#endif

mtype = { Down, Follower, Candidate, Leader, ReqVote, Append, Vote, Ack, Timeout, Crash };

/* Small numbers are stored in as few bits as they need (unsigned x : bits). */
typedef Node {
    mtype role;
    unsigned term : 6;
    unsigned vote : 2;      /* replica 0..2, or NONE */
    unsigned last : 5;      /* index of the last log entry */
    unsigned commit : 5;    /* highest index this replica committed while leading */
    unsigned barrier : 5;   /* leader: index of its no-op entry */
    unsigned handed : 5;    /* leader: entries given to the store */
    bool ready;
    byte log[MAX_LOG + 1];  /* log[0] stays 0; term, vote and log survive a crash */
    bool granted[N];        /* candidate: who voted for me */
    bool asked[N];          /* candidate: who I sent a vote request */
    byte next[N];           /* leader: next index to send to each replica */
    byte match[N]           /* leader: highest index each replica is known to store */
}
Node node[N];

/* One request and one reply channel per pair of replicas.
     message   x          y          z
     ReqVote   lastTerm   last       -
     Append    index      entry      prevTerm
     Vote      granted    -          -
     Ack       ok         index      -          */
chan req[N * (N - 1)] = [1] of { mtype, byte, byte, byte, byte };    /* kind, term, x, y, z */
chan rep[N * (N - 1)] = [1] of { mtype, byte, byte, byte };          /* kind, term, x, y */
/* Channel number of the link from -> to; a replica never sends to itself. */
#define LINK(from, to) ((from) * (N - 1) + ((to) + N - (from)) % N - 1)
#define REQ(from, to)  req[LINK(from, to)]
#define REP(from, to)  rep[LINK(from, to)]

/* Environment -> replica: Timeout (your election timer fired) or Crash.
   Rendezvous: sending and receiving are one step, so the Environment checks
   the election window at the very moment the replica reads its timer. */
chan signal[N] = [0] of { mtype };

bool cut;
bool proposed;
unsigned crashes : 3 = CRASHES;
unsigned partitions : 3 = PARTITIONS;
unsigned faults : 3 = FAULTS;
unsigned extra : 3 = EXTRA;

/* The store (the database) as two global variables: a leader writes to them
   directly in its hand-off step instead of sending the store a message. */
byte fence = 1;        /* newest leader term that has written */
byte delivered = 1;    /* entries accepted, in log order */

/* Checking only; no guard reads these. */
byte winner[MAX_TERM + 1];
byte ballotTerm[N];    /* the last vote each replica cast: its term ... */
byte ballotFor[N];     /* ... and the candidate. Kept even when the replica forgets it. */
byte committed[MAX_LOG + 1];
byte committedIn[MAX_LOG + 1];
byte maxCommit = 2;

inline castVote(i, c) {
    assert(ballotTerm[i] != node[i].term || ballotFor[i] == c);    /* SREQ-LE-2 */
    ballotTerm[i] = node[i].term;
    ballotFor[i] = c;
    node[i].vote = c
}

inline forget(i) {
    node[i].granted[0] = false;
    node[i].granted[1] = false;
    node[i].granted[2] = false;
    node[i].asked[0] = false;
    node[i].asked[1] = false;
    node[i].asked[2] = false;
    node[i].next[0] = 0;
    node[i].next[1] = 0;
    node[i].next[2] = 0;
    node[i].match[0] = 0;
    node[i].match[1] = 0;
    node[i].match[2] = 0;
    node[i].barrier = 0;
    node[i].handed = 0;
    node[i].ready = false
}

inline adoptTerm() {
    assert(mterm > my.term);    /* SREQ-LE-3 */
    my.term = mterm;
    my.vote = NONE;
    my.role = Follower;
    forget(me)
}

/* SREQ-LE-5: a position is only ever committed with one entry. */
inline commitAll() {
    do
    :: my.commit < my.last ->
        my.commit++;
        k = my.commit;
        if
        :: committed[k] == 0 ->
            committed[k] = my.log[k];
            committedIn[k] = my.term
        :: else ->
            assert(committed[k] == my.log[k])
        fi
    :: else ->
        break
    od;
    if
    :: my.commit > maxCommit ->
        maxCommit = my.commit
    :: else
    fi
}

/* Redundancy: every committed entry is still stored on a majority. */
#define has(i, k)  (node[i].log[k] == committed[k])    /* i holds committed entry k */

inline checkRedundancy() {
    k = 1;
    do
    :: k <= maxCommit ->
        assert(has(0, k) + has(1, k) + has(2, k) >= MAJ);
        k++
    :: else ->
        break
    od
}

inline onRequest() {
    if
    :: mterm > my.term ->
        adoptTerm()
    :: else
    fi;
    if
    :: kind == ReqVote ->
        if
        :: mterm == my.term && (my.vote == NONE || my.vote == peer) &&
           (MUTATION == 3 || upToDate(x, y, me)) ->
            castVote(me, peer);
            REP(me, peer) ! Vote, mterm, true, 0
        :: else ->
            REP(me, peer) ! Vote, my.term, false, 0
        fi
    :: kind == Append && mterm < my.term && MUTATION != 4 ->
        REP(me, peer) ! Ack, my.term, false, 0
    :: kind == Append && (mterm == my.term || MUTATION == 4) ->
        assert(my.role != Leader || MUTATION == 4);    /* SREQ-LE-1 */
        my.role = Follower;
        if
        :: x <= my.last + 1 && termOf(my.log[x - 1]) == z ->
            if
            :: x <= my.last && my.log[x] != y ->    /* conflict: drop the suffix */
                assert(my.commit < x);
                k = x;
                do
                :: k <= my.last ->
                    my.log[k] = 0;
                    k++
                :: else ->
                    break
                od;
                my.last = x - 1
            :: else
            fi;
            if
            :: x == my.last + 1 ->
                my.log[x] = y;
                my.last = x
            :: else
            fi;
            checkRedundancy();
            REP(me, peer) ! Ack, my.term, true, x
        :: else ->
            REP(me, peer) ! Ack, my.term, false, 0
        fi
    fi
}

inline onReply() {
    if
    :: mterm > my.term ->
        adoptTerm()
    :: mterm == my.term && kind == Vote && my.role == Candidate && x ->
        my.granted[peer] = true
    :: mterm == my.term && kind == Ack && my.role == Leader && x ->
        if
        :: y > my.match[peer] ->
            my.match[peer] = y
        :: else
        fi;
        if
        :: y < my.last ->
            my.next[peer] = y + 1
        :: else ->
            my.next[peer] = my.last
        fi
    :: mterm == my.term && kind == Ack && my.role == Leader && !x &&
       my.next[peer] > 1 ->
        my.next[peer]--
    :: else    /* stale reply */
    fi
}

#define requestFrom(j)  (nempty(REQ(j, me)) && empty(REP(me, j)) && linked(me, j))
#define replyFrom(j)    (nempty(REP(j, me)) && linked(me, j))
#define canAsk(j)       (!my.asked[j] && empty(REQ(me, j)))
#define canSend(j)      (my.match[j] < my.last && empty(REQ(me, j)) && empty(REP(j, me)))

/* Locals are zeroed after each event, so that fewer states differ. */
inline clear() {
    kind = 0;
    peer = 0;
    mterm = 0;
    x = 0;
    y = 0;
    z = 0;
    k = 0
}

/* A replica: each event reads at most one message, updates only this
   replica's own variables, and sends at most one message. The assertions and
   the checking-only variables are the verifier watching, not the replica. */
proctype Replica(byte me) {
    mtype kind;
    byte peer, mterm, x, y, z, k;
end:
    do
    :: atomic {    /* one event; no other process sees it half done */
        if
        ::    /* read my timer message: start an election */
            signal[me] ? Timeout ->
            my.term++;
            my.role = Candidate;
            forget(me);
            castVote(me, me);
            my.granted[me] = true
        ::    /* ask one replica for its vote: send one message */
            my.role == Candidate && (canAsk(P1) || canAsk(P2)) ->
            if
            :: canAsk(P1) ->
                peer = P1
            :: canAsk(P2) ->
                peer = P2
            fi;
            my.asked[peer] = true;
            REQ(me, peer) ! ReqVote, my.term, lastTerm(me), my.last, 0;
            clear()
        ::    /* read one request, update, send one reply */
            alive(me) && (requestFrom(P1) || requestFrom(P2)) ->
            if
            :: requestFrom(P1) ->
                peer = P1
            :: requestFrom(P2) ->
                peer = P2
            fi;
            REQ(peer, me) ? kind, mterm, x, y, z;
            onRequest();
            clear()
        ::    /* read one reply, update */
            alive(me) && (replyFrom(P1) || replyFrom(P2)) ->
            if
            :: replyFrom(P1) ->
                peer = P1
            :: replyFrom(P2) ->
                peer = P2
            fi;
            REP(peer, me) ? kind, mterm, x, y;
            onReply();
            clear()
        ::    /* win: check it is safe to lead, append the no-op barrier */
            my.role == Candidate && votes(me) >= MAJ && my.last < MAX_LOG ->
            assert(winner[my.term] == NONE);    /* SREQ-LE-1 */
            winner[my.term] = me;
            for (k : 0 .. N - 1) {
                assert(!my.granted[k] || ballotTerm[k] > my.term || ballotFor[k] == me)
            };
            k = 1;
            do
            :: k <= maxCommit ->
                /* SREQ-LE-4 */
                assert(committedIn[k] >= my.term || my.log[k] == committed[k]);
                k++
            :: else ->
                break
            od;
            my.role = Leader;
            forget(me);
            my.last++;
            my.log[my.last] = entry(my.term, NOOP);
            my.barrier = my.last;
            my.match[me] = my.last;
            my.next[P1] = my.last;
            my.next[P2] = my.last;
            clear()
        ::    /* replicate one entry: send one message */
            my.role == Leader && (canSend(P1) || canSend(P2)) ->
            if
            :: canSend(P1) ->
                peer = P1
            :: canSend(P2) ->
                peer = P2
            fi;
            k = my.next[peer];
            REQ(me, peer) ! Append, my.term, k, my.log[k], termOf(my.log[k - 1]);
            clear()
        ::    /* commit: a majority holds my log, whose last entry is from my term */
            my.role == Leader && my.commit < my.last && stored(me) >= MAJ &&
            termOf(my.log[my.last]) == my.term ->
            commitAll();
            checkRedundancy();
            clear()
        ::    /* hand the next committed entry to the store (the database) */
            my.role == Leader &&
            (my.handed < my.commit ||
             (MUTATION == 1 && my.handed < my.last)) ->
            my.handed++;
            assert(my.handed <= my.commit);
            if
            :: my.term < fence    /* outdated leader: the store rejects it */
            :: else ->
                assert(committed[my.handed] == my.log[my.handed]);
                assert(my.handed <= delivered + 1);
                fence = my.term;
                if
                :: my.handed == delivered + 1 ->
                    delivered = my.handed
                :: else    /* replay of an accepted entry */
                fi
            fi
#if MUTATION != 5
        ::    /* ready: the store has my barrier (SREQ-LE-6) */
            my.role == Leader && !my.ready && my.barrier > 0 &&
            my.commit >= my.barrier && my.handed >= my.barrier &&
            fence == my.term ->
            assert(delivered >= my.barrier);
            my.ready = true
#endif
#if PROPOSE
        ::    /* A proposes a reassignment */
            me == 0 && my.role == Leader && my.ready && !proposed && my.last < MAX_LOG ->
            proposed = true;
            my.last++;
            my.log[my.last] = entry(my.term, RW1);
            my.match[me] = my.last
#endif
        ::    /* read a crash message: stop at once */
            signal[me] ? Crash ->
            my.role = Down
#ifndef NO_RESTART    /* -DNO_RESTART: a crashed replica stays down for good */
        ::    /* restart: volatile state is gone; term, vote, log were on disk */
            my.role == Down ->
            forget(me);
#if MUTATION == 2
            my.vote = NONE;    /* bug: the vote was not on disk */
#endif
            my.role = Follower
#endif
        fi
    }
    od
}

#ifdef VICTIM
#define crashable(i)    ((i) == VICTIM)
#else
#define crashable(i)    true
#endif

/* The Environment's events, one option per replica or link. */
#define fire(i)       :: canTimeout(i) && window(i) -> signal[i] ! Timeout
#define fireEarly(i)  :: extra > 0 && canTimeout(i) -> extra--; signal[i] ! Timeout
#define crash(i)      :: crashes > 0 && alive(i) && crashable(i) -> \
                          crashes--; signal[i] ! Crash
#define lose(from, to)  :: faults > 0 && nempty(REQ(from, to)) -> \
                            faults--; REQ(from, to) ? _, _, _, _, _

/* The Environment: everything a replica does not control. */
proctype Environment() {
end:
    do
    :: atomic {    /* one environment event */
        if
        /* an election timer fires inside the EA-LE-4 window (the send is the
           last statement: the replica takes over at once and does its event) */
        fire(0)
        fire(1)
        fire(2)
        /* a timer fires outside the window: premature, stale log, split vote */
        fireEarly(0)
        fireEarly(1)
        fireEarly(2)
        /* a replica crashes: it stops at once */
        crash(0)
        crash(1)
        crash(2)
        /* the network loses one request */
        lose(0, 1)
        lose(0, 2)
        lose(1, 0)
        lose(1, 2)
        lose(2, 0)
        lose(2, 1)
        /* A is cut off from B and C, and the cut heals */
        :: partitions > 0 && !cut -> partitions--; cut = true
        :: cut -> cut = false
        fi
    }
    od
}

/* Term 1: A leads. Entries 1 and 2 are globally committed on A and B.
   A knows commit=2; B and C know commit=1. The store has accepted index 1. */
init {
    byte i;
    for (i : 0 .. MAX_TERM) {
        winner[i] = NONE
    };
    for (i : 0 .. N - 1) {
        node[i].role = Follower;
        node[i].term = 1;
        node[i].vote = 0;
        ballotTerm[i] = 1;
        ballotFor[i] = 0;
        node[i].last = 1;
        node[i].log[1] = entry(1, NOOP);
        node[i].commit = 1
    };
    winner[1] = 0;
    committed[1] = entry(1, NOOP);
    committed[2] = entry(1, RW0);
    committedIn[1] = 1;
    committedIn[2] = 1;
    node[0].last = 2;
    node[0].log[2] = entry(1, RW0);
    node[1].last = 2;
    node[1].log[2] = entry(1, RW0);
    node[0].role = Leader;
    node[0].ready = true;
    node[0].commit = 2;
    node[0].barrier = 1;
    node[0].handed = 1;
    node[0].match[0] = 2;
    node[0].match[1] = 2;
    node[0].match[2] = 1;
    node[0].next[1] = 2;
    node[0].next[2] = 2;
    i = 0;
    run Replica(0);
    run Replica(1);
    run Replica(2);
    run Environment()
}

/* Each property is compiled alone: spin -a -DLTL_<name>. */
#define isLeader(i)  (node[i].role == Leader)
#define isReady(i)   (node[i].role == Leader && node[i].ready)

#define leaders   (isLeader(0) + isLeader(1) + isLeader(2))
#define readies   (isReady(0) + isReady(1) + isReady(2))
#define allAlive  (alive(0) && alive(1) && alive(2))

/* LREQ-LE-1/3: eventually exactly one leader, it is ready, and it stays. */
#ifdef LTL_stable_leader
ltl stable_leader { <>[] (leaders == 1 && readies == 1) }
#endif

/* LREQ-LE-3: the committed reassignment reaches the store. */
#ifdef LTL_effect_recovery
ltl effect_recovery { <> (delivered >= 2) }
#endif

/* LREQ-LE-2: a crashed replica comes back. */
#ifdef LTL_restart
ltl restart { [] (!allAlive -> <> allAlive) }
#endif
