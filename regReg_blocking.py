import simpy

from simpy_ds import Message
from simpy_ds.blocking import Network, Process

from simpy_ds.trace import OutputTrace, load_trace_from_command_line
from simpy_ds.schedule import load_delay_schedule



N_READERS = 4
WRITER = N_READERS
sn = (N_READERS + 1) * [0]
rsn = (N_READERS + 1) * [0]
reg_i = N_READERS * [0]
n_ack = (N_READERS) * [-1]
ack_write_count = {} # variable pour le suivi de qui write quand pour éviter de perdre des write en chemin
max_sn = N_READERS * [-1]
recent_v = N_READERS * [-1]



def schedule(env: simpy.Environment, delay: float, action) -> None:
    timer = env.timeout(delay)
    timer.callbacks.append(lambda _event: action())


def r_write(process: Process, value):
    sn[WRITER] += 1
    wsn = sn[WRITER]
    ack_write_count[wsn] = 0
    yield process.broadcast((value, wsn), tag="write")


def r_read(process: Process, index):
    rsn[index] += 1
    n_ack[index] = 0
    max_sn[index] = sn[index]
    recent_v[index] = reg_i[index]
    yield process.broadcast(rsn[index], tag="read_req")


def update_w(process: Process):
    while True:
        message = yield process.recv()
        print_message(process.env.now, message)
        if message.tag == "ack_write":
            wsn = message.payload
            if ack_write_count.get(wsn, -1) >= 0:
                ack_write_count[wsn] += 1
                if ack_write_count[wsn] >= N_READERS / 2:
                    print("End of write")
                    output.record(process.pid, "WRITE end")
                    ack_write_count[wsn] = -1


def update_r(process: Process, index):
    while True:
        message = yield process.recv()
        print_message(process.env.now, message)
        if message.tag == "write":
            (v, wsn) = message.payload
            if wsn > sn[index]:
                sn[index] = wsn
                reg_i[index] = v
            yield process.send(message.src, wsn, tag="ack_write")

        if message.tag == "read_req":
            req_id = message.payload
            yield process.send(message.src, (req_id, sn[index], reg_i[index]), tag="ack_read_req")

        if message.tag == "ack_read_req":
            (req_id, rsn_src, v) = message.payload
            if req_id == rsn[index] and n_ack[index] >= 0:
                if rsn_src > max_sn[index]:
                    max_sn[index] = rsn_src
                    recent_v[index] = v
                n_ack[index] += 1
                if n_ack[index] >= (N_READERS - 1) / 2:
                    print(process.env.now, ":", index + 1, "reads", recent_v[index])
                    output.record(process.pid, "READ end", recent_v[index])

                    n_ack[index] = -1


def run_trace(env, pid, idx, proc, trace, output: OutputTrace):
    for delay, operation, value in trace:
        yield env.timeout(delay) # sinon va savoir pk ca fonctionne pas, ca remplace le schedule

        if operation == "WRITE":
            output.record(pid, "WRITE call", value)
            env.process(r_write(proc, int(value)))
            

        elif operation == "READ":
            output.record(pid, "READ call")
            env.process(r_read(proc, idx))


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
    global output
    traces, output_path = load_trace_from_command_line("regreg_b_output.trace", "input.trace")
    

    env = simpy.Environment()
    nod = ["wr", "r1", "r2", "r3", "r4"]
    network = Network(env, nodes=nod, delay=lambda m: 10.0 if m.src == "wr" and m.dst != "r4" else 1.0,

)
    wr_proc = Process("wr", network)
    r_procs = [Process("r" + str(i + 1), network) for i in range(N_READERS)]
    output = OutputTrace(env)


    for pid, trace in traces.items():
        idx = WRITER if pid == "wr" else int(pid[1:]) - 1
        proc = wr_proc if pid == "wr" else r_procs[idx]
        env.process(run_trace(env, pid, idx, proc, trace, output))
    
    
    main_loop(env, wr_proc, r_procs)

    env.run()

    output.write_to(output_path)


main()