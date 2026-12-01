#define N 2 //assume 2 workers
#define NONE 255 //no worker hold the lock

mtype {REQUEST, RELEASE, GRANT, EXPIRED,            //lock
        WRITE, ACCEPT, REJECT, DONE, STALE,         //database
        REASSIGN, REASSIGNED, NOT_NEEDED}           //leader <-> database


//the lock does not care about the proposal number
chan worker2lock = [N] of { mtype, bit, byte } //request/release, WID, request number (REQUEST) or T_num (RELEASE)

chan queue = [N] of { bit } //EA-LM-3 

//grant/expired, T_num
chan lock2worker[N] = [N] of { mtype, byte }

//write/done, WID, T_num, J_num, J_state, Epoch
chan worker2database = [N] of { mtype, bit, byte, byte, mtype, byte }

// accept/reject/stale, WID, T_num (T_num lets the worker match the reply to its own write)
chan database2worker = [N] of { mtype, bit, byte }

//reassign, J_num, new owner
chan leader2database = [1] of { mtype, byte, bit }
//reassigned/not_needed, J_num, new Epoch, current J_state
chan database2leader = [1] of { mtype, byte, byte, byte }
//job handed over by the leader: J_num, Epoch, current J_state
chan leader2worker[N] = [1] of { byte, byte, byte }

bool want[N] = false;   
bool lock_held[N] = false;
bool busy[N] = false;    //ghost (EA-LM-2): holder is using its lease, from GRANT until it sends RELEASE
bool in_cs[N] = false;   //ghost: worker is inside its critical section (ACCEPT .. DONE)
// ---------- jobs ----------
#define NJOBS  2          //jobs per worker: W0 gets jobs 1..2, W1 gets jobs 3..4 (reduced from 3)
#define NSTATE 2          //writes per job, one per job state (reduced from 3)
#define DBSIZE 5          //record slots 0..4 (slot 0 unused), = N*NJOBS + 1
#define NREASSIGN 1       //how many times the leader (wrongly) reassigns a job

//job states, written in this order (0 = never written)
#define ASSIGNED  1
//#define PENDING   2    //dropped with NSTATE 2
#define SUCCEEDED NSTATE   //the last state of a job

//packed record: the job number is the index into db[], so it is not stored
#define NOOWNER 2   //owner value before the first write (2-bit field, so NONE = 255 does not fit)
typedef record {
    unsigned j_state  : 2; //0..NSTATE (0 = never written); widen if NSTATE > 3
    unsigned owner    : 2; //the most recent worker writing this, or NOOWNER
    unsigned assignee : 1; //worker the job is currently assigned to (changed only by the leader)
    unsigned epoch    : 2; //1 + number of reassignments; widen if NREASSIGN > 2
}

record db[DBSIZE]; //the data store, indexed by job number
#define EPOCH_OK(j, e) (e == db[j].epoch)


proctype worker(bit wid) {
    byte t_num;
    byte k = 0;         //own jobs started so far
    byte j;             //job being worked on
    byte e;             //epoch of my assignment of job j
    byte st;            //job state to write next
    byte s;             //job state handed over on reassignment
    bool ok;            //last write completed
    bool stale;         //my assignment of job j is outdated (job was reassigned)
    byte req = 0;       //number of my current lock round; resends reuse it

    //A worker takes its own jobs one by one, and can be handed a reassigned
    //job by the leader. With nothing left to do it waits here (valid end state).
end_idle:
    do
    :: (k < NJOBS || nempty(leader2worker[wid])) ->
        if
        :: k < NJOBS ->                             //next own job (static initial assignment)
                k++;
                j = wid*NJOBS + k;
                e = 1;
                st = ASSIGNED
        :: leader2worker[wid] ? j, e, s ->          //job reassigned to me

                st = (s == 0 -> ASSIGNED : s)       //resume: redo the current state

        fi;
        stale = false;

        do
        :: st > NSTATE || stale -> break            //job finished, or no longer mine
        :: else ->
            //---- one lock round = one write of state st ----
            atomic {
                req++;                          //new lock round, new request number
                worker2lock ! REQUEST, wid, req; //request for lock
                want[wid] = true;
            }
            ok = false;

            do
                :: timeout -> worker2lock ! REQUEST, wid, req //Retransmission: same request number
                :: lock2worker[wid] ? GRANT, t_num -> //lock granted
                        want[wid] = false;

                        worker2database ! WRITE, wid, t_num, j, st, e; //request to write to the database

                        if
                            //SREQ-LM-1: the store accepted my token and my epoch
                            :: atomic { database2worker ? ACCEPT, eval(wid), eval(t_num) -> in_cs[wid] = true };
crit:                               printf("%d: Enter critical section, job %d state %d epoch %d\n", wid, j, st, e);
                                    atomic { worker2database ! DONE, wid, t_num, j, st, e; in_cs[wid] = false };
                                    ok = true

                            :: database2worker ? REJECT, eval(wid), eval(t_num) -> skip          //stale token: retry
                            :: database2worker ? STALE, eval(wid), eval(t_num) -> stale = true   //job reassigned: drop it
                        fi;
                        atomic {
                            worker2lock ! RELEASE, wid, t_num; //fire-and-forget: a lost RELEASE is covered by lease expiry
                            busy[wid] = false                  //from now on the lease may expire
                        };
                        break

                :: lock2worker[wid] ? EXPIRED, _ -> skip //earlier lease -> ignore
            od;

            if
            :: ok   -> st++                    //next state of the same job
            :: else -> skip                    //rejected: retry the same state (or leave, if stale)
            fi
        od
    od
}
#define MAXAGE 1   //lease lifetime (reduced from 2), counted in lock-manager events while the lock is held

proctype lock_manager() {
    bit id;
    byte token = 0;     //token of the current (or last) lease
    byte t;         //token carried by an incoming RELEASE
    byte holder = NONE;
    byte age = 0;   //age of the current lease: each REQUEST received while the lock is held is one "tick"
    byte r;         //request number carried by an incoming REQUEST
    byte last_req[N]; //newest request number seen from each worker
    end:
    do
        :: worker2lock ? REQUEST(id, r) ->
            if
                :: holder != NONE && age < MAXAGE -> age++   //time passes while the lock is held
                :: else -> skip
            fi;
            if
                :: r > last_req[id] && holder != id -> last_req[id] = r; queue ! id //a new request, not a resend or an old copy
                :: else -> skip  //resend, delayed duplicate, or request from the current holder
            fi

        :: nempty(queue) && holder == NONE ->
                queue ? id;
                holder = id;
                age = 0;                        //fresh lease
                lock_held[holder] = true;
                token++;                        //new lease gets a fresh token
                busy[id] = true;                //lease in use from the moment it is granted
                lock2worker[id] ! GRANT, token;
                assert(lock_held[0] != lock_held[1]) //SREQ-LM-4


        :: worker2lock ? RELEASE(id, t) ->
                if
                :: id == holder && t == token -> lock_held[holder] = false; holder = NONE; age = 0
                :: else -> skip                 //old, duplicated or reordered RELEASE
                fi

        //EA-LM-2 (revised): the lease expires only when its holder no longer uses it,
        //once it is old enough or when nothing else can happen
        :: holder != NONE && !busy[holder] && (age >= MAXAGE || timeout) ->
                lock2worker[holder] ! EXPIRED, token;
                lock_held[holder] = false;
                holder = NONE;
                age = 0
    od


}

//The leader does only one thing here: occasionally it wrongly believes a worker
//has failed and reassigns one of its jobs to the other worker. The database is
//asked first (it raises the epoch); only then is the new worker told.
proctype leader() {
    byte j, e, s;
    bit wid;
    byte n = NREASSIGN;
    end:
    do
    :: n > 0 ->
        atomic {
            n--;
            select(j : 1 .. N*NJOBS);           //any job, at any moment
            wid = 1 - (j-1)/NJOBS                 //the worker that does NOT have it (N = 2)
        };
        leader2database ! REASSIGN, j, wid;
            if
            :: database2leader ? REASSIGNED, eval(j), e, s -> leader2worker[wid] ! j, e, s
            :: database2leader ? NOT_NEEDED, eval(j), _, _ -> skip    //job already succeeded
            fi
    od
}

proctype database() {
    bit id, wid;
    byte token = 0; //highest token number of the database
    byte t_num; //received token
    // byte write_counter; //track number of current write
    byte j, st, e;      //job number, job state and epoch carried by the message
    end:
    do

        :: worker2database ? WRITE, id, t_num, j, st, e ->
                if
                    :: !EPOCH_OK(j, e) -> database2worker ! STALE, id, t_num   //job was reassigned
                    :: EPOCH_OK(j, e) && t_num < token -> database2worker ! REJECT, id, t_num  //SREQ-LM-1b
                    :: EPOCH_OK(j, e) && t_num >= token ->
                            database2worker ! ACCEPT, id, t_num;
                            // write_counter++; 
                            // assert(write_counter <= 1)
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

        //SREQ-LM-1a, SREQ-LM-3: the record changes only when the write completes
        :: worker2database ? DONE, id, t_num, j, st, e ->
                atomic {
                    // write_counter--;
                    if
                    :: !EPOCH_OK(j, e) -> skip     //reassigned during the write: discard, token not raised
                    :: else ->
                        assert(token < t_num);
                        //SREQ-LM-2a, checked before the record is overwritten:
                        assert(id == db[j].assignee);                 //only the current assignee writes
                        assert(st >= db[j].j_state);                  //job state never moves backward
                        db[j].j_state = st;
                        db[j].owner = id;
                        token = t_num
                    fi
                }
    od

}



#define FAULTS 2 //maximum faults
byte faults = FAULTS;   

proctype env() {
    mtype m; bit wid; byte t;  //message type, wid, token
    end:
    do
    :: atomic { faults > 0 && nempty(worker2lock) ->
            worker2lock ? m, wid, t;
            faults--;
            if
            :: skip                                           // LOST
            :: nfull(worker2lock) -> worker2lock ! m, wid, t  // REORDERED 
            fi
        }
    :: atomic { faults > 0 && nempty(worker2lock) && nfull(worker2lock) ->
            worker2lock ? <m, wid, t>;     
            faults--;                     
            worker2lock ! m, wid, t                           // DUPLICATED 
        }
    od
}


init {
    byte j;
    atomic {
        //static initial assignment: W0 has jobs 1..3, W1 has jobs 4..6, epoch 1
        for (j : 1 .. N*NJOBS) {
            db[j].assignee = (j-1)/NJOBS;
            db[j].epoch = 1;
            db[j].owner = NOOWNER
        }
        run worker(0);
        run worker(1);
        run lock_manager();
        run database();
        run leader();
        run env()
    }
}



ltl mutex {
    [] !(in_cs[0] && in_cs[1])
}


ltl live_w0 { []<> want[0] -> []<> in_cs[0] } // a worker request a lock infinitely often shall write infinitely often







