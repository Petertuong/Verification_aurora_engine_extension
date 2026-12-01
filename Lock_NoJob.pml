#define N 2 //assume 2 workers
#define NONE 255 //no worker hold the lock

mtype {REQUEST, RELEASE, GRANT, EXPIRED,            //lock
        WRITE, ACCEPT, REJECT, DONE}                //database


//the lock does not care about the proposal number
chan worker2lock = [N] of { mtype, bit, byte } //request/release, WID, request number (REQUEST) or T_num (RELEASE)

chan queue = [N] of { bit } //EA-LM-3

//grant/expired, T_num
chan lock2worker[N] = [N] of { mtype, byte }

//write/done, WID, T_num
chan worker2database = [N] of { mtype, bit, byte }

// accept/reject, WID, T_num (T_num lets the worker match the reply to its own write)
chan database2worker = [N] of { mtype, bit, byte }

bool want[N] = false;
bool lock_held[N] = false;
bool busy[N] = false;    //ghost (EA-LM-2): holder is using its lease, from GRANT until it sends RELEASE
bool in_cs[N] = false;   //ghost: worker is inside its critical section (ACCEPT .. DONE)

#define NWRITES 4   //completed writes per worker (= NJOBS*NSTATE of lock.pml)


proctype worker(bit wid) {
    byte t_num;
    byte n = 0;         //writes completed so far
    bool ok;            //last write completed
    byte req = 0;       //number of my current lock round; resends reuse it

    //A worker performs NWRITES writes, one lock round each; a rejected
    //write is retried in a new round. Afterwards it waits here (valid end state).
end_idle:
    do
    :: n < NWRITES ->
        //---- one lock round = one write ----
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

                    worker2database ! WRITE, wid, t_num; //request to write to the database

                    if
                        //SREQ-LM-1: the store accepted my token
                        :: atomic { database2worker ? ACCEPT, eval(wid), eval(t_num) -> in_cs[wid] = true };
crit:                               printf("%d: Enter critical section, token %d\n", wid, t_num);
                                atomic { worker2database ! DONE, wid, t_num; in_cs[wid] = false };
                                ok = true

                        :: database2worker ? REJECT, eval(wid), eval(t_num) -> skip          //stale token: retry
                    fi;
                    atomic {
                        worker2lock ! RELEASE, wid, t_num; //fire-and-forget: a lost RELEASE is covered by lease expiry
                        busy[wid] = false                  //from now on the lease may expire
                    };
                    break

            :: lock2worker[wid] ? EXPIRED, _ -> skip //earlier lease -> ignore
        od;

        if
        :: ok   -> n++                     //next write
        :: else -> skip                    //rejected: retry
        fi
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

proctype database() {
    bit id;
    byte token = 0; //highest token number of the database
    byte t_num; //received token
    end:
    do

        :: worker2database ? WRITE, id, t_num ->
                if
                    :: t_num < token -> database2worker ! REJECT, id, t_num  //SREQ-LM-1b
                    :: t_num >= token -> database2worker ! ACCEPT, id, t_num
                fi

        //SREQ-LM-1a, SREQ-LM-3: the stored token changes only when the write completes
        :: worker2database ? DONE, id, t_num ->
                atomic {
                    assert(token < t_num);
                    token = t_num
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
    atomic {
        run worker(0);
        run worker(1);
        run lock_manager();
        run database();
        run env()
    }
}



ltl mutex {
    [] !(in_cs[0] && in_cs[1])
}


ltl live_w0 { []<> want[0] -> []<> in_cs[0] } // a worker request a lock infinitely often shall write infinitely often
