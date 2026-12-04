import simpy

from simpy_ds import Message
from simpy_ds.blocking import Network, Process


N_READERS = 4
WRITER = N_READERS
sn = (N_READERS + 1) * [0]
rsn = (N_READERS + 1) * [0]
reg = N_READERS * [0]
n_ack = (N_READERS + 1) * [-1]
n_ack_wb = N_READERS * [-1]
max_sn = N_READERS * [-1]
recent_v = N_READERS * [-1]


def schedule(env: simpy.Environment, delay: float, action) -> None:
    timer = env.timeout(delay)
    timer.callbacks.append(lambda _event: action())


def r_write(process: Process, value):
    sn[WRITER] += 1
    n_ack[WRITER] = 0
    yield process.broadcast((value, sn[WRITER]), tag="write")


def r_read(process: Process, index):
    rsn[index] += 1
    n_ack[index] = 0
    max_sn[index] = sn[index]
    recent_v[index] = reg[index]
    yield process.broadcast(rsn[index], tag="read_req")


def update_w(process: Process):
    while True:
        message = yield process.recv()
        print_message(process.env.now, message)
        if message.tag == "ack_write" and message.payload == sn[WRITER] and n_ack[WRITER] >= 0:
            n_ack[WRITER] += 1
            if n_ack[WRITER] >= N_READERS / 2:
                print("End of write")
                n_ack[WRITER] = -1


def update_r(process: Process, index):
    while True:
        message = yield process.recv()
        print_message(process.env.now, message)
        if message.tag == "write":
            (v, wsn) = message.payload
            if wsn > sn[index]:
                sn[index] = wsn
                reg[index] = v
            yield process.send(message.src, wsn, tag="ack_write")

        if message.tag == "read_req":
            req_id = message.payload
            yield process.send(message.src, (req_id, sn[index], reg[index]), tag="ack_read_req")

        if message.tag == "ack_read_req":
            (req_id, rsn_src, v) = message.payload
            if req_id == rsn[index] and n_ack[index] >= 0:
                if rsn_src > max_sn[index]:
                    max_sn[index] = rsn_src
                    recent_v[index] = v
                n_ack[index] += 1
                if n_ack[index] >= (N_READERS - 1) / 2:
                    n_ack[index] = -1
                    if max_sn[index] > sn[index]:
                        sn[index] = max_sn[index]
                        reg[index] = recent_v[index]
                    n_ack_wb[index] = 0
                    yield process.broadcast((rsn[index], recent_v[index], max_sn[index]), tag="write_back")

        if message.tag == "write_back":
            (req_id, v, wsn) = message.payload
            if wsn > sn[index]:
                sn[index] = wsn
                reg[index] = v
            yield process.send(message.src, req_id, tag="ack_write_back")

        if message.tag == "ack_write_back":
            req_id = message.payload
            if req_id == rsn[index] and n_ack_wb[index] >= 0:
                n_ack_wb[index] += 1
                if n_ack_wb[index] >= (N_READERS - 1) / 2:
                    print(process.env.now, ":", index + 1, "reads", recent_v[index])
                    n_ack_wb[index] = -1


def main_loop(env, wr_proc, r_procs):
    env.process(update_w(wr_proc))
    for i in range(N_READERS):
        env.process(update_r(r_procs[i], i))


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
    wr_proc = Process("wr", network)
    r_procs = [Process("r" + str(i + 1), network) for i in range(N_READERS)]

    schedule(env, 1.0, lambda: env.process(r_write(wr_proc, 1)))
    schedule(env, 2.0, lambda: env.process(r_read(r_procs[0], 0)))
    schedule(env, 3.0, lambda: env.process(r_write(wr_proc, 42)))
    schedule(env, 4.0, lambda: env.process(r_read(r_procs[3], 3)))

    main_loop(env, wr_proc, r_procs)

    env.run()


main()