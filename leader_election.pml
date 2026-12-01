/* Leader election for Aurora: replicas A, B, C are nodes 0, 1, 2.
   Raft-style election over a replicated log: a committed entry stays on a
   majority, so it survives the loss of one replica. A leader hands committed
   entries to an abstract Store, which rejects older terms and confirms
   accepted entries. The actual lock mechanism is not part of this model.

   Fault budgets, override with -D:
     CRASHES     crashes; term, vote and log survive (VICTIM=i: only replica i crashes)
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
#if MAX_TERM < 2 || MAX_TERM > 63
#error MAX_TERM must be between 2 and 63 for byte-encoded log entries
#endif
#define MAX_LOG (MAX_TERM + 1 + PROPOSE)

#define N     3       /* replicas */
#define MAJ   2       /* majority of N */
#define NONE  255     /* no vote */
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

typedef Node {
    mtype role;
    byte term;
    byte vote;
    byte last;              /* index of the last log entry */
    byte commit;            /* highest index this replica committed while leading */
    byte log[MAX_LOG + 1];  /* log[0] stays 0; term, vote and log survive a crash */
    bool granted[N];        /* candidate: who voted for me */
    bool asked[N];          /* candidate: who I sent a vote request */
    byte next[N];           /* leader: next index to send to each replica */
    byte match[N];          /* leader: highest index each replica is known to store */
    byte barrier;           /* leader: index of its no-op entry */
    byte handed;            /* leader: entries given to the store */
    bool ready
}
Node node[N];

/* One request and one reply channel per pair of replicas.
     message   x          y          z
     ReqVote   lastTerm   last       -
     Append    index      entry      prevTerm
     Vote      granted    -          -
     Ack       ok         index      -          */
chan req[N * N] = [1] of { mtype, byte, byte, byte, byte };    /* kind, term, x, y, z */
chan rep[N * N] = [1] of { mtype, byte, byte, byte };          /* kind, term, x, y */
#define REQ(from, to)  req[(from) * N + (to)]
#define REP(from, to)  rep[(from) * N + (to)]

chan toStore = [1] of { byte, byte, byte, byte };  /* sender, term, index, entry */

bool cut;
bool proposed;
byte crashes = CRASHES;
byte partitions = PARTITIONS;
byte faults = FAULTS;
byte extra = EXTRA;

/* The store. */
byte fence = 1;        /* newest leader term seen */
byte delivered = 1;    /* entries accepted, in log order */
byte ackTerm[N];       /* Store confirmation mailbox for each replica */
byte ackIndex[N];

/* Checking only; no guard reads these. */
byte winner[MAX_TERM + 1];
byte ballot[(MAX_TERM + 1) * N];
byte committed[MAX_LOG + 1];
byte committedIn[MAX_LOG + 1];
byte maxCommit = 2;
byte highestTerm[N];

inline checkTerm(i) {
    assert(node[i].term >= highestTerm[i]);
    highestTerm[i] = node[i].term
}

inline castVote(i, c) {
    assert(ballot[node[i].term * N + i] == NONE || ballot[node[i].term * N + i] == c);    /* SREQ-LE-2 */
    ballot[node[i].term * N + i] = c;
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
    checkTerm(me);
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
        :: mterm == node[me].term && (node[me].vote == NONE || node[me].vote == from) && (MUTATION == 3 || upToDate(x, y, me)) ->
            castVote(me, from);
            REP(me, from) ! Vote, mterm, true, 0
        :: else ->
            REP(me, from) ! Vote, node[me].term, false, 0
        fi
    :: kind == Append && mterm < node[me].term && MUTATION != 4 ->
        REP(me, from) ! Ack, node[me].term, false, 0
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
            REP(me, from) ! Ack, node[me].term, true, x
        :: else ->
            REP(me, from) ! Ack, node[me].term, false, 0
        fi
    fi
}

inline onReply() {
    if
    :: mterm > node[me].term ->
        adoptTerm()
    :: mterm == node[me].term && kind == Vote && node[me].role == Candidate && x ->
        node[me].granted[from] = true
    :: mterm == node[me].term && kind == Ack && node[me].role == Leader && x ->
        if
        :: y > node[me].match[from] ->
            node[me].match[from] = y
        :: else
        fi;
        if
        :: y < node[me].last ->
            node[me].next[from] = y + 1
        :: else ->
            node[me].next[from] = node[me].last
        fi
    :: mterm == node[me].term && kind == Ack && node[me].role == Leader && !x && node[me].next[from] > 1 ->
        node[me].next[from]--
    :: else    /* stale reply */
    fi
}

#define requestFrom(j)  (nempty(REQ(j, me)) && empty(REP(me, j)) && linked(me, j))
#define replyFrom(j)    (nempty(REP(j, me)) && linked(me, j))
#define canAsk(j)       (!node[me].asked[j] && empty(REQ(me, j)))
#define canSend(j)      (node[me].match[j] < node[me].last && empty(REQ(me, j)) && empty(REP(j, me)))

/* Locals are zeroed after each step; leftover values would only multiply states. */
inline clear() {
    kind = 0;
    from = 0;
    to = 0;
    mterm = 0;
    x = 0;
    y = 0;
    z = 0;
    k = 0
}

proctype Replica(byte me) {
    mtype kind;
    byte from, to, mterm, x, y, z, k;
end:
    do
    :: atomic {    /* election timeout */
        (node[me].role == Follower || node[me].role == Candidate) && node[me].term < MAX_TERM && (extra > 0 || window) ->
        if
        :: window
        :: extra > 0 ->
            extra--
        fi;
        node[me].term++;
        checkTerm(me);
        node[me].role = Candidate;
        forget(me);
        castVote(me, me);
        node[me].granted[me] = true
    }
    :: atomic {    /* ask for a vote */
        node[me].role == Candidate && (canAsk(P1) || canAsk(P2)) ->
        if
        :: canAsk(P1) ->
            to = P1
        :: canAsk(P2) ->
            to = P2
        fi;
        node[me].asked[to] = true;
        REQ(me, to) ! ReqVote, node[me].term, lastTerm(me), node[me].last, 0;
        clear()
    }
    :: atomic {    /* handle a request */
        alive(me) && (requestFrom(P1) || requestFrom(P2)) ->
        if
        :: requestFrom(P1) ->
            from = P1
        :: requestFrom(P2) ->
            from = P2
        fi;
        if
        :: REQ(from, me) ? kind, mterm, x, y, z
        :: faults > 0 ->    /* read a copy and leave the message queued: a duplicate */
            faults--;
            REQ(from, me) ? <kind, mterm, x, y, z>
        fi;
        onRequest();
        clear()
    }
    :: atomic {    /* handle a reply */
        alive(me) && (replyFrom(P1) || replyFrom(P2)) ->
        if
        :: replyFrom(P1) ->
            from = P1
        :: replyFrom(P2) ->
            from = P2
        fi;
        if
        :: REP(from, me) ? kind, mterm, x, y
        :: faults > 0 ->
            faults--;
            REP(from, me) ? <kind, mterm, x, y>
        fi;
        onReply();
        clear()
    }
    :: atomic {    /* lose an incoming request */
        faults > 0 && (nempty(REQ(P1, me)) || nempty(REQ(P2, me))) ->
        faults--;
        if
        :: nempty(REQ(P1, me)) ->
            from = P1
        :: nempty(REQ(P2, me)) ->
            from = P2
        fi;
        REQ(from, me) ? kind, mterm, x, y, z;
        clear()
    }
    :: atomic {    /* win; an outdated winner only needs entries committed before its term */
        node[me].role == Candidate && votes(me) >= MAJ && node[me].last < MAX_LOG ->
        assert(winner[node[me].term] == NONE);    /* SREQ-LE-1 */
        winner[node[me].term] = me;
        for (k : 0 .. N - 1) {
            assert(!node[me].granted[k] || ballot[node[me].term * N + k] == me)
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
    }
    :: atomic {    /* replicate one entry */
        node[me].role == Leader && (canSend(P1) || canSend(P2)) ->
        if
        :: canSend(P1) ->
            to = P1
        :: canSend(P2) ->
            to = P2
        fi;
        k = node[me].next[to];
        REQ(me, to) ! Append, node[me].term, k, node[me].log[k], termOf(node[me].log[k - 1]);
        clear()
    }
    :: atomic {    /* commit: the last entry is from this leader's term, so a majority on it commits everything */
        node[me].role == Leader && node[me].commit < node[me].last && stored(me) >= MAJ && termOf(node[me].log[node[me].last]) == node[me].term ->
        commitAll();
        checkRedundancy();
        clear()
    }
    :: atomic {    /* hand the next committed entry to the store */
        node[me].role == Leader && nfull(toStore) &&
        (node[me].handed < node[me].commit ||
         (MUTATION == 1 && node[me].handed < node[me].last)) ->
        node[me].handed++;
        assert(node[me].handed <= node[me].commit);
        toStore ! me, node[me].term, node[me].handed, node[me].log[node[me].handed]
    }
#if MUTATION != 5
    :: atomic {    /* SREQ-LE-6 */
        node[me].role == Leader && !node[me].ready && node[me].barrier > 0 &&
        node[me].commit >= node[me].barrier && node[me].handed >= node[me].barrier &&
        ackTerm[me] == node[me].term && ackIndex[me] >= node[me].barrier ->
        assert(delivered >= node[me].barrier);
        node[me].ready = true
    }
#endif
#if PROPOSE
    :: atomic {    /* A proposes a reassignment */
        me == 0 && node[me].role == Leader && node[me].ready && !proposed && node[me].last < MAX_LOG ->
        proposed = true;
        node[me].last++;
        node[me].log[node[me].last] = entry(node[me].term, RW1);
        node[me].match[me] = node[me].last
    }
#endif
    :: atomic {    /* restart */
        node[me].role == Down ->
        checkTerm(me);
        node[me].role = Follower
    }
    od
}

/* The store side of the handoff (SREQ-LE-7). */
proctype Store() {
    byte sender, t, i, e;
end:
    do
    :: atomic {
        toStore ? sender, t, i, e;
        if
        :: t < fence    /* outdated leader: rejected */
        :: else ->
            assert(i > 0 && i <= MAX_LOG);
            assert(committed[i] != 0 && e == committed[i] && i <= delivered + 1);
            fence = t;
            if
            :: i == delivered + 1 ->
                delivered = i
            :: else    /* replay of an accepted entry */
            fi;
            ackTerm[sender] = t;
            ackIndex[sender] = i
        fi;
        sender = 0;
        t = 0;
        i = 0;
        e = 0
    }
    od
}

proctype Environment() {
    byte k;
end:
    do
    :: atomic {    /* crash */
        #ifdef VICTIM
        crashes > 0 && alive(VICTIM) ->
        crashes--;
        k = VICTIM;
#else
        crashes > 0 && (alive(0) || alive(1) || alive(2)) ->
        crashes--;
        if
        :: alive(0) ->
            k = 0
        :: alive(1) ->
            k = 1
        :: alive(2) ->
            k = 2
        fi;
#endif
        node[k].role = Down;
        forget(k);
#if MUTATION == 2
        node[k].vote = NONE;    /* bug: the vote is not persisted */
#endif
        k = 0
    }
    :: atomic {    /* cut A off */
        partitions > 0 && !cut ->
        partitions--;
        cut = true
    }
    :: atomic {    /* heal */
        cut ->
        cut = false
    }
    od
}

/* Term 1: A leads. Entries 1 and 2 are globally committed on A and B.
   A knows commit=2; B and C know commit=1. Store has accepted index 1. */
init {
    byte i;
    atomic {
        for (i : 0 .. MAX_TERM) {
            winner[i] = NONE
        };
        for (i : 0 .. (MAX_TERM + 1) * N - 1) {
            ballot[i] = NONE
        };
        for (i : 0 .. N - 1) {
            node[i].role = Follower;
            node[i].term = 1;
            highestTerm[i] = 1;
            node[i].vote = 0;
            ballot[N + i] = 0;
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
        ackTerm[0] = 1;
        ackIndex[0] = 1;
        node[0].match[0] = 2;
        node[0].match[1] = 2;
        node[0].match[2] = 1;
        node[0].next[1] = 2;
        node[0].next[2] = 2;
        i = 0;
        run Replica(0);
        run Replica(1);
        run Replica(2);
        run Store();
        run Environment()
    }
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
