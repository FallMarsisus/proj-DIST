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
    yield process.broadcast("wr", ["r1", "r2", "r3", "r4"], value, tag="write")
    n_ack = 0


def r_read(process: Process):
    val = yield process.recv(); 
    print_message(process.env.now, val)
    return val.payload;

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

    env.process(r_read(Process("r1", network)))

    env.process(r_write(Process("wr", network), 42))

    env.process(r_read(Process("r4", network)))

    env.process(r_write(Process("wr", network), 67))
    env.process(r_read(Process("r2", network)))
    env.process(r_read(Process("r2", network)))
    env.process(r_read(Process("r2", network)))
    env.run()

main()

