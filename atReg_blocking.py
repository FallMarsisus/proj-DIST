import pathlib
import sys

import simpy

from simpy_ds import Message

from simpy_ds.blocking import Network, Process


N_READERS = 4 
WRITER=N_READERS
sn = (N_READERS+1) * [0]
reg = N_READERS * [0]
n_ack = (N_READERS+1) * [0]
max_sn = N_READERS * [-1]
recent_v = N_READERS * [-1]

def schedule(env: simpy.Environment, delay: float, action) -> None:
    timer = env.timeout(delay)
    timer.callbacks.append(lambda _event: action())

def r_write(process : Process, value):
    sn[WRITER] += 1;
    yield process.broadcast((value,sn[WRITER]),tag = "write")

def r_read(process : Process, index):
    sn[index]+=1
    yield process.broadcast(sn[index],tag = "read_req")

def update_w(process : Process):
    message = yield process.recv()
    print_message(process.env.now,message)
    if message.tag == "ack_write" and message.payload == sn[WRITER]:
        n_ack[WRITER]+=1
        if(n_ack[WRITER] >= N_READERS / 2):
            print("End of write")
            n_ack[WRITER] = 0

def update_r(process : Process, index):
    message = yield process.recv()
    print_message(process.env.now,message)
    if message.tag == "write":
        (v,wsn) = message.payload
        if wsn > sn[index]:
            sn[index] = wsn
            reg[index] = v
        yield process.send(message.src,wsn,tag = "ack_write")

    if message.tag == "read_req":
        rsn = message.payload
        process.send(message.src,(rsn,sn[index],reg[index]),tag = "ack_read_req")

    if message.tag == "ack_read_req":
        (rsn,rsn_src,v) = message.payload
        if rsn == sn[index]:
            if rsn_src >= sn[index]:
                max_sn[index] = rsn_src
                recent_v[index] = v
            n_ack[index] += 1
        if n_ack[index] >= (N_READERS - 1)/2:
            print(process.env.now,":",index+1,"reads",recent_v[index])
            n_ack[index] = 0
            max_sn[index] = -1
            recent_v[index] = -1

def main_loop(env, network):
    for _ in range(100):
        env.process(update_w(Process("wr", network)))
        for i in range(N_READERS):
            env.process(update_r(Process("r"+ str(i + 1), network),i))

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

    schedule(env, 1.0, lambda: env.process(r_write(Process("wr",network),1)))
    schedule(env, 2.0, lambda: env.process(r_read(Process("r1",network),0)))
    schedule(env, 3.0, lambda: env.process(r_write(Process("wr",network),42)))
    schedule(env, 4.0, lambda: env.process(r_read(Process("r4",network),3)))

    main_loop(env, network)


    env.run()

main()

