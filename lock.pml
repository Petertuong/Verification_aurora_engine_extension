#define N 2 //assume 2 workers
#define NONE 255 //no worker hold the lock

mtype {REQUEST, RELEASE, GRANT, EXPIRED, //lock
        WRITE, ACCEPT, REJECT, DONE} //database 


//the lock does not care about the proposal number
chan worker2lock = [N] of { mtype, bit } //request/release, WID

chan queue = [N] of { bit }

//grant/expired, T_num
chan lock2worker[N] = [N] of { mtype, byte } 

//write/done, WID, T_num, J_num, J_state
chan worker2database = [N] of { mtype, bit, byte, byte, mtype }

// accept/reject, WID, T_num (T_num lets the worker match the reply to its own write)
chan database2worker = [N] of { mtype, bit, byte }
bool want[N] = false;
bool lock_held[N] = false;

// ---------- jobs ----------
#define NJOBS  3          //jobs per worker
#define NSTATE 3          //writes per job, one per job state
#define MAXJ   5          //job numbers 1..MAXJ are drawn from (overlap possible)
#define DBSIZE 7          //record slots 0..6 (slot 0 unused), also covers -DDISJOINT

//job states, written in this order (0 = never written)
#define ASSIGNED  1
#define PENDING   2
#define SUCCEEDED 3

typedef record {
    byte j_num; //job number (e.g. video ID)
    byte j_state; //state of the job (Assigned, pending, succeeded)
    byte owner; //The most recent worker writing this
}

record db[DBSIZE]; //the data store, indexed by job number

proctype worker(bit wid) {
    byte t_num;
    byte jobs[NJOBS];   //job numbers this worker was given by the (abstracted) leader
    byte k;             //index into jobs[]
    byte st;            //job state to write next
    bool ok;            //last write completed

    //---- leader assigns 3 distinct jobs, ascending (cuts the combinations to 10) ----
    atomic {
        //random: a job may be given to both workers (leader wrongly thinks one failed)
        select(k : 1 .. MAXJ-2);         jobs[0] = k;
        select(k : jobs[0]+1 .. MAXJ-1); jobs[1] = k;
        select(k : jobs[1]+1 .. MAXJ);   jobs[2] = k

    }

    for (k : 0 .. NJOBS-1) {
        st = ASSIGNED;
        do
        :: st > NSTATE -> break            //all three states of this job written
        :: else ->
            //---- one lock round = one write of state st ----
            atomic {
                worker2lock ! REQUEST, wid; //request for lock
                want[wid] = true;
            }
            ok = false;

            do
                :: lock2worker[wid] ? GRANT, t_num -> //lock granted
                        want[wid] = false;

                        worker2database ! WRITE, wid, t_num, jobs[k], st; //request to write to the database

                        if
                            //SREQ-LM-1: the store accepted my token
                            :: database2worker ? ACCEPT, eval(wid), eval(t_num) ->
crit:                               printf("%d: Enter critical section, job %d state %d\n", wid, jobs[k], st);
                                    worker2database ! DONE, wid, t_num, jobs[k], st;
                                    ok = true

                            :: database2worker ? REJECT, eval(wid), eval(t_num) -> skip  //stale token
                        fi;
                        worker2lock ! RELEASE, wid;
                        break

                :: lock2worker[wid] ? EXPIRED, _ -> skip //earlier lease -> ignore
            od;

            if
            :: ok   -> st++                    //next state of the same job
            :: else -> skip                    //rejected: retry the same state
            fi
        od
    }
}

proctype lock_manager() {
    bit id;
    byte token = 1;     //starts at 1: the store starts at 0, and its DONE check needs token < t_num
    byte holder = NONE;
    end:
    do 
        :: worker2lock ? REQUEST(id) -> queue ! id
        
        :: nempty(queue) && holder == NONE ->
                queue ? id;
                holder = id;
                lock_held[holder] = true;
                lock2worker[id] ! GRANT, token;
                token++;
                assert(lock_held[0] != lock_held[1]) //SREQ-LM-4


        :: worker2lock ? RELEASE(id) -> 
                if
                :: id == holder -> lock_held[holder] = false; holder = NONE
                :: else -> skip                 //stale release after expiry
                fi
        
        :: holder != NONE && timeout -> 
                lock2worker[holder] ! EXPIRED, token;
                lock_held[holder] = false;
                holder = NONE
    od


}

proctype database() {
    bit id;
    byte token = 0; //highest token number of the database
    byte t_num; //received token
    byte write_counter; //track number of current write
    byte j, st;         //job number and job state carried by the message
    end:
    do

        :: worker2database ? WRITE, id, t_num, j, st ->
                if  //SREQ-LM-1b
                    :: t_num < token -> database2worker ! REJECT, id, t_num
                    :: else -> database2worker ! ACCEPT, id, t_num; write_counter++; assert(write_counter <= 1)
                fi
        //SREQ-LM-1a, SREQ-LM-3: the record changes only when the write completes
        :: worker2database ? DONE, id, t_num, j, st ->
                atomic {
                    assert(token < t_num);
                    //SREQ-LM-2a, checked before the record is overwritten:
                    // assert(db[j].j_state == 0 || db[j].owner == id);  //same owner as the previous write or if j_state == 0 then no owner yet
                    assert(st >= db[j].j_state);                      //job state never moves backward
                    db[j].j_num = j;
                    db[j].j_state = st;
                    db[j].owner = id;
                    token = t_num;
                    write_counter--
                }
    od

}


init {
    atomic {
        run worker(0);
        run worker(1);
        run lock_manager();
        run database();
    }
}



// ltl mutex {
//     [] !(worker[1]@crit && worker[2]@crit)
// }








/* Proposal number should not be of our concern since:
        - If W1 with P_num = 0 and T_num = 0, but W2 with P_num = 0 and T_num 1 write first for some reason
        => W1 write will only overwrite the same data
        - Now if W2 continue on with P_num = 1, even before W1 write
        => W1 write will only overwrite the same data
        
    Thus granting access based on different P_num although T_num is less than database is pointless and redundant.
*/

/* In order to express SREQ-LM-2a:
        - need to have proposal number, to have potential conflict
        - Database have an array, keeping track of proposal number, job state, writer
*/