#define N 2 //assume 2 workers
#define NONE 255 //no worker hold the lock

mtype {REQUEST, RELEASE, WRITE, GRANT,
        EXPIRED, ACCEPT, REJECT, DONE}


//the lock does not care about the proposal number
chan worker2lock = [N] of { mtype, bit } //request/release, WID

chan queue = [N] of { bit }

//grant/expired, T_num
chan lock2worker[N] = [N] of { mtype, byte }

//write/done, WID, T_num
chan worker2database = [N] of { mtype, bit, byte }

// accept/reject, WID
chan database2worker = [N] of { mtype, bit }
bool want[N] = false;
bool lock_held[N] = false;

typedef record {
    byte j_num; //job number (e.g. video ID)
    byte j_state; //state of the job (Assigned, pending, succeeded)
    byte owner; //The most recent worker writing this
}

proctype worker(bit wid) {
    byte t_num;
    byte i = 0;

    for (i: 0..2) {

        atomic {
            worker2lock ! REQUEST, wid; //request for lock
            want[wid] = true;
        }

        do
            :: lock2worker[wid] ? GRANT, t_num -> //lock granted

                    want[wid] = false;

                    worker2database ! WRITE, wid, t_num; //request to write to the database


                    if
                        //SREQ-LM-1
                        :: lock_held[wid] == true && worker2database ? [ACCEPT, eval(wid), _] -> //peek, so that guard can have 2 conditions
                                database2worker ? ACCEPT, eval(wid)
crit:                           printf("%d: Enter critical section", wid);
                                worker2database ! DONE, wid, 0;
                                worker2lock ! RELEASE, wid;
                                break

                        :: database2worker ? REJECT, eval(wid), _ ->
                                worker2lock ! RELEASE, wid;
                                break

                    fi

            :: lock2worker[wid] ? EXPIRED, _ -> skip //ealier lease -> ignore
        od
    }


}

proctype lock_manager() {
    bit id;
    byte token;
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
    do

        :: worker2database ? WRITE, id, t_num ->
                if  //SREQ-LM-1b
                    :: t_num < token -> database2worker ! REJECT, id
                    :: else -> database2worker ! ACCEPT, id; write_counter++; assert(write_counter <= 1)
                fi
        //SREQ-LM-1a, SREQ-LM-3
        :: worker2database ? DONE, id, t_num ->
                atomic {
                    assert(token < t_num);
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