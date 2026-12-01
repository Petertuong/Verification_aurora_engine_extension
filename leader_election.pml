/* Leader election for Aurora: replicas A, B, C are nodes 0, 1, 2.
   Raft-style election over a replicated log: a committed entry stays on a
   majority, so it survives the loss of one replica. A leader writes committed
   entries to the store, modelled as two global variables that reject an older
   term. The actual lock mechanism is not part of this model.

   The model uses atomic once: in Replica, so that each event of a replica
   (handle one message, one timeout, one crash, ...) is indivisible, as a real
   replica handles one event at a time.

   Fault budgets, override with -D:
     CRASHES     crashes between two events of a replica; term, vote and log
                 survive (VICTIM=i: only replica i crashes)
     PARTITIONS  times A is cut off from B and C; the cut always heals
     FAULTS      lost or duplicated messages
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

#define alive(i)      (node[i].role != Down)
#define linked(i, j)  (!cut || ((i) != 0 && (j) != 0))

/* A log ending in (lt, ln) is at least as up to date as replica i's log. */
#define upToDate(lt, ln, i)  ((lt) > lastTerm(i) || ((lt) == lastTerm(i) && (ln) >= node[i].last))

#define votes(i)   (node[i].granted[0] + node[i].granted[1] + node[i].granted[2])
#define stored(i)  ((node[i].match[0] >= node[i].last) + (node[i].match[1] >= node[i].last) + (node[i].match[2] >= node[i].last))

/* EA-LE-4: an abstract stable election window, not a Raft timer.
   Equal-term candidates are ordered by ID only in this environment rule. */
#define hears(j)      ((j) != me && node[j].role == Leader && node[j].term >= node[me].term && linked(me, j))
#define accepts(i, j) ((j) != (i) && alive(j) && linked(i, j) && upToDate(lastTerm(i), node[i].last, j))
#define eligible(i)   (accepts(i, 0) + accepts(i, 1) + accepts(i, 2) >= MAJ - 1)
#define rival(j)      ((j) != me && node[j].role == Candidate && eligible(j) && (node[j].term > node[me].term || (node[j].term == node[me].term && (node[me].role == Follower || (j) < me))))
#define roundDone(j)  (!linked(me, j) || !alive(j) || (node[me].asked[j] && empty(REQ(me, j)) && empty(REP(j, me))))
#define retryAllowed  (roundDone(P1) && roundDone(P2) && votes(me) < MAJ)
#if MUTATION == 6
#define window        (!hears(0) && !hears(1) && !hears(2))
#else
#define window        (!hears(0) && !hears(1) && !hears(2) && eligible(me) && !rival(0) && !rival(1) && !rival(2) && (node[me].role == Follower || retryAllowed))
#endif

mtype = { Down, Follower, Candidate, Leader, ReqVote, Append, Vote, Ack };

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
    assert(mterm > node[me].term);    /* SREQ-LE-3 */
    node[me].term = mterm;
    node[me].vote = NONE;
    node[me].role = Follower;
    forget(me)
}

/* SREQ-LE-5: a position is only ever committed with one entry. */
inline commitAll() {
    do
    :: node[me].commit < node[me].last ->
        node[me].commit++;
        k = node[me].commit;
        if
        :: committed[k] == 0 ->
            committed[k] = node[me].log[k];
            committedIn[k] = node[me].term
        :: else ->
            assert(committed[k] == node[me].log[k])
        fi
    :: else ->
        break
    od;
    if
    :: node[me].commit > maxCommit ->
        maxCommit = node[me].commit
    :: else
    fi
}

/* Redundancy: every committed entry is still stored on a majority. */
inline checkRedundancy() {
    k = 1;
    do
    :: k <= maxCommit ->
        assert((node[0].log[k] == committed[k]) + (node[1].log[k] == committed[k]) + (node[2].log[k] == committed[k]) >= MAJ);
        k++
    :: else ->
        break
    od
}

inline onRequest() {
    if
    :: mterm > node[me].term ->
        adoptTerm()
    :: else
    fi;
    if
    :: kind == ReqVote ->
        if
        :: mterm == node[me].term && (node[me].vote == NONE || node[me].vote == peer) && (MUTATION == 3 || upToDate(x, y, me)) ->
            castVote(me, peer);
            REP(me, peer) ! Vote, mterm, true, 0
        :: else ->
            REP(me, peer) ! Vote, node[me].term, false, 0
        fi
    :: kind == Append && mterm < node[me].term && MUTATION != 4 ->
        REP(me, peer) ! Ack, node[me].term, false, 0
    :: kind == Append && (mterm == node[me].term || MUTATION == 4) ->
        assert(node[me].role != Leader || MUTATION == 4);    /* SREQ-LE-1 */
        node[me].role = Follower;
        if
        :: x <= node[me].last + 1 && termOf(node[me].log[x - 1]) == z ->
            if
            :: x <= node[me].last && node[me].log[x] != y ->    /* conflict: drop the suffix */
                assert(node[me].commit < x);
                k = x;
                do
                :: k <= node[me].last ->
                    node[me].log[k] = 0;
                    k++
                :: else ->
                    break
                od;
                node[me].last = x - 1
            :: else
            fi;
            if
            :: x == node[me].last + 1 ->
                node[me].log[x] = y;
                node[me].last = x
            :: else
            fi;
            checkRedundancy();
            REP(me, peer) ! Ack, node[me].term, true, x
        :: else ->
            REP(me, peer) ! Ack, node[me].term, false, 0
        fi
    fi
}

inline onReply() {
    if
    :: mterm > node[me].term ->
        adoptTerm()
    :: mterm == node[me].term && kind == Vote && node[me].role == Candidate && x ->
        node[me].granted[peer] = true
    :: mterm == node[me].term && kind == Ack && node[me].role == Leader && x ->
        if
        :: y > node[me].match[peer] ->
            node[me].match[peer] = y
        :: else
        fi;
        if
        :: y < node[me].last ->
            node[me].next[peer] = y + 1
        :: else ->
            node[me].next[peer] = node[me].last
        fi
    :: mterm == node[me].term && kind == Ack && node[me].role == Leader && !x && node[me].next[peer] > 1 ->
        node[me].next[peer]--
    :: else    /* stale reply */
    fi
}

#define requestFrom(j)  (nempty(REQ(j, me)) && empty(REP(me, j)) && linked(me, j))
#define replyFrom(j)    (nempty(REP(j, me)) && linked(me, j))
#define canAsk(j)       (!node[me].asked[j] && empty(REQ(me, j)))
#define canSend(j)      (node[me].match[j] < node[me].last && empty(REQ(me, j)) && empty(REP(j, me)))
#ifdef VICTIM
#define crashable       (me == VICTIM)
#else
#define crashable       true
#endif

/* Locals are zeroed after each step; leftover values would only multiply states. */
inline clear() {
    kind = 0;
    peer = 0;
    mterm = 0;
    x = 0;
    y = 0;
    z = 0;
    k = 0
}

proctype Replica(byte me) {
    mtype kind;
    byte peer, mterm, x, y, z, k;
end:
    do
    :: atomic {    /* one event of this replica; no other process sees it half done */
        if
        ::    /* election timeout */
            (node[me].role == Follower || node[me].role == Candidate) && node[me].term < MAX_TERM && (extra > 0 || window) ->
            if
            :: window
            :: extra > 0 ->
                extra--
            fi;
            node[me].term++;
                    node[me].role = Candidate;
            forget(me);
            castVote(me, me);
            node[me].granted[me] = true
        ::    /* ask for a vote */
            node[me].role == Candidate && (canAsk(P1) || canAsk(P2)) ->
            if
            :: canAsk(P1) ->
                peer = P1
            :: canAsk(P2) ->
                peer = P2
            fi;
            node[me].asked[peer] = true;
            REQ(me, peer) ! ReqVote, node[me].term, lastTerm(me), node[me].last, 0;
            clear()
        ::    /* handle a request */
            alive(me) && (requestFrom(P1) || requestFrom(P2)) ->
            if
            :: requestFrom(P1) ->
                peer = P1
            :: requestFrom(P2) ->
                peer = P2
            fi;
            if
            :: REQ(peer, me) ? kind, mterm, x, y, z
            :: faults > 0 ->    /* read a copy and leave the message queued: a duplicate */
                faults--;
                REQ(peer, me) ? <kind, mterm, x, y, z>
            fi;
            onRequest();
            clear()
        ::    /* handle a reply */
            alive(me) && (replyFrom(P1) || replyFrom(P2)) ->
            if
            :: replyFrom(P1) ->
                peer = P1
            :: replyFrom(P2) ->
                peer = P2
            fi;
            if
            :: REP(peer, me) ? kind, mterm, x, y
            :: faults > 0 ->
                faults--;
                REP(peer, me) ? <kind, mterm, x, y>
            fi;
            onReply();
            clear()
        ::    /* lose an incoming request */
            faults > 0 && (nempty(REQ(P1, me)) || nempty(REQ(P2, me))) ->
            faults--;
            if
            :: nempty(REQ(P1, me)) ->
                peer = P1
            :: nempty(REQ(P2, me)) ->
                peer = P2
            fi;
            REQ(peer, me) ? kind, mterm, x, y, z;
            clear()
        ::    /* win; an outdated winner only needs entries committed before its term */
            node[me].role == Candidate && votes(me) >= MAJ && node[me].last < MAX_LOG ->
            assert(winner[node[me].term] == NONE);    /* SREQ-LE-1 */
            winner[node[me].term] = me;
            for (k : 0 .. N - 1) {
                assert(!node[me].granted[k] || ballotTerm[k] > node[me].term || ballotFor[k] == me)
            };
            k = 1;
            do
            :: k <= maxCommit ->
                assert(committedIn[k] >= node[me].term || node[me].log[k] == committed[k]);    /* SREQ-LE-4 */
                k++
            :: else ->
                break
            od;
            node[me].role = Leader;
            forget(me);
            node[me].last++;
            node[me].log[node[me].last] = entry(node[me].term, NOOP);
            node[me].barrier = node[me].last;
            node[me].match[me] = node[me].last;
            node[me].next[P1] = node[me].last;
            node[me].next[P2] = node[me].last;
            clear()
        ::    /* replicate one entry */
            node[me].role == Leader && (canSend(P1) || canSend(P2)) ->
            if
            :: canSend(P1) ->
                peer = P1
            :: canSend(P2) ->
                peer = P2
            fi;
            k = node[me].next[peer];
            REQ(me, peer) ! Append, node[me].term, k, node[me].log[k], termOf(node[me].log[k - 1]);
            clear()
        ::    /* commit: the last entry is from this leader's term, so a majority on it commits everything */
            node[me].role == Leader && node[me].commit < node[me].last && stored(me) >= MAJ && termOf(node[me].log[node[me].last]) == node[me].term ->
            commitAll();
            checkRedundancy();
            clear()
        ::    /* hand the next committed entry to the store */
            node[me].role == Leader &&
            (node[me].handed < node[me].commit ||
             (MUTATION == 1 && node[me].handed < node[me].last)) ->
            node[me].handed++;
            assert(node[me].handed <= node[me].commit);
            if
            :: node[me].term < fence    /* outdated leader: the store rejects it */
            :: else ->
                assert(committed[node[me].handed] == node[me].log[node[me].handed] && node[me].handed <= delivered + 1);
                fence = node[me].term;
                if
                :: node[me].handed == delivered + 1 ->
                    delivered = node[me].handed
                :: else    /* replay of an accepted entry */
                fi
            fi
#if MUTATION != 5
        ::    /* SREQ-LE-6 */
            node[me].role == Leader && !node[me].ready && node[me].barrier > 0 &&
            node[me].commit >= node[me].barrier && node[me].handed >= node[me].barrier &&
            fence == node[me].term ->
            assert(delivered >= node[me].barrier);
            node[me].ready = true
#endif
#if PROPOSE
        ::    /* A proposes a reassignment */
            me == 0 && node[me].role == Leader && node[me].ready && !proposed && node[me].last < MAX_LOG ->
            proposed = true;
            node[me].last++;
            node[me].log[node[me].last] = entry(node[me].term, RW1);
            node[me].match[me] = node[me].last
#endif
#ifndef NO_RESTART    /* -DNO_RESTART: a crashed replica stays down for good */
        ::    /* restart */
            node[me].role == Down ->
                    node[me].role = Follower
#endif
        ::    /* crash: term, vote and log survive */
            crashes > 0 && alive(me) && crashable ->
            crashes--;
            node[me].role = Down;
            forget(me)
#if MUTATION == 2
            ;
            node[me].vote = NONE    /* bug: the vote is not persisted */
#endif
        fi
    }
    od
}

proctype Environment() {
end:
    do
    :: partitions > 0 && !cut ->    /* cut A off */
        cut = true;
        partitions--
    :: cut ->    /* heal */
        cut = false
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

/* LREQ-LE-1/3: eventually exactly one leader, it is ready, and it stays; outdated leaders have stepped down. */
#ifdef LTL_stable_leader
ltl stable_leader { <>[] (isLeader(0) + isLeader(1) + isLeader(2) == 1 && isReady(0) + isReady(1) + isReady(2) == 1) }
#endif

/* LREQ-LE-3: the committed reassignment reaches the store. */
#ifdef LTL_effect_recovery
ltl effect_recovery { <> (delivered >= 2) }
#endif

/* LREQ-LE-2: a crashed replica comes back. */
#ifdef LTL_restart
ltl restart { [] (!alive(0) || !alive(1) || !alive(2) -> <> (alive(0) && alive(1) && alive(2))) }
#endif
