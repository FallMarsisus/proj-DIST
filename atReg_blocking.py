import pathlib
import sys

import simpy

from simpy_ds import Message

from simpy_ds.blocking import Network, Process


N_READERS = 4 
sn = (N_READERS+1) * [0]
reg_i = N_READERS * [0]



def r_write(process: Process, value):
    sn[N_READERS] +=1
    yield process.broadcast((value,sn[N_READERS]), tag="write")
    n_ack = 0
    while n_ack < N_READERS/2:
        message = yield process.recv(lambda m: m.tag == "ack_write")
        if message.payload == sn[N_READERS] :
            n_ack+=1
    return()


def r_read_loop(process: Process, index):
    while True:
        message = yield process.recv()
        if message.tag == "write" :
            (val,wsn) = message.payload
            if wsn > sn[index] :
                reg_i[index] = val
                sn[index] = wsn
            process.send(message.src,wsn,tag = "ack_write")

        if message.tag == "read_req":
            rsn = message.payload
            process.send(message.src,(rsn,sn[index],reg_i[index]),tag = "ack_read_req")

def r_read(process: Process, index):
    sn[index] += 1
    process.broadcast(sn[index],tag = "read_req")
    n_ack = 0
    max_sn = -1
    most_recent_val = 0
    while n_ack < (N_READERS-1)/2:
        message = yield process.recv(lambda m: m.tag == "ack_read_req")
        (rsn_src,rsn_j,v) = message.payload
        if rsn_src == sn[index]:
            if rsn_j > max_sn :
                max_sn = rsn_j
                most_recent_val = v
            n_ack += 1
    process.broadcast((most_recent_val,max_sn),tag="write")
    n_ack = 0
    while n_ack < (N_READERS-1)/2:
        message = yield process.recv(lambda m: m.tag == "ack_write")
        if message.payload == max_sn :
            n_ack += 1
    print_message(process.env.now,most_recent_val)
    return(most_recent_val)


def print_message(now: float, message: Message) -> None:
    print(
        f"{now:5.2f}  "
        f"{message.src:<5} -> {message.dst:<5}  "
        f"{message.tag:<5}  {message.payload}"
    )



def main():
    env = simpy.Environment()
    nod = ["wr", "r1", "r2", "r3", "r4"]
    network = Network(env, nodes=nod, delay=1.0)

    env.process(r_write(Process("wr", network), 1))

    env.process(r_read(Process("r1", network),0))

    env.process(r_write(Process("wr", network), 42))

    env.process(r_read(Process("r4", network),3))

    env.process(r_write(Process("wr", network), 67))
    env.process(r_read(Process("r2", network),1))
    env.process(r_read(Process("r2", network),1))
    env.process(r_read(Process("r2", network),1))
    env.run()

main()

