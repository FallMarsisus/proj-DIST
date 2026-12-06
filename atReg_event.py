import simpy

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
from simpy_ds.trace import OutputTrace, load_trace_from_command_line


N_READS = 4
WRITER = N_READS
reqsn_i = (1 + N_READS) * [0]
wsn_i = (1 + N_READS) * [0]
reg_i = N_READS * [-1]


def run_trace(env, pid, proc, trace, output: OutputTrace):
    for delay, operation, value in trace:
        yield env.timeout(delay)

        if operation == "WRITE":
            output.record(pid, "WRITE call", value)
            proc.write_val(int(value))

        elif operation == "READ":
            output.record(pid, "READ call")
            proc.read_val()


class Write(EventProcess):
    def __init__(self, pid: str, network: EventNetwork) -> None:
        super().__init__(pid, network)
        self.n_ack = {}

    def write_val(self, value):
        wsn_i[WRITER] += 1
        wsn = wsn_i[WRITER]
        self.n_ack[wsn] = 0
        self.broadcast((value, wsn), tag="write_announcement")

    def handle_message(self, message: Message) -> None:
        print_message(self.env.now, message)
        if message.tag == "ack_w":
            wsn = message.payload
            if self.n_ack.get(wsn, -1) >= 0:
                self.n_ack[wsn] += 1
                if self.n_ack[wsn] >= N_READS / 2:
                    print("End of Write")
                    output.record(self.pid, "WRITE end")
                    self.n_ack[wsn] = -1 

class Read(EventProcess):
    def start(self, pn) -> None:
        self.pn = pn
        self.max_ack = -1
        self.max_val = -1
        self.n_ack = -1
        self.n_ack_atom = -1

    def read_val(self):
        reqsn_i[self.pn] += 1
        self.broadcast(reqsn_i[self.pn], tag="read_announcement")

        self.n_ack = 0
        self.max_val = reg_i[self.pn]
        self.max_ack = wsn_i[self.pn]

    def read_at(self):
        if self.max_ack > wsn_i[self.pn]:
            wsn_i[self.pn] = self.max_ack
            reg_i[self.pn] = self.max_val
        self.broadcast((reqsn_i[self.pn], self.max_val, self.max_ack), tag="read_at_announcement")

        self.buffer = self.max_val
        self.n_ack_atom = 0

    def handle_message(self, message: Message) -> None:
        print_message(self.env.now, message)

        if message.tag == "read_at_announcement":
            req_id, val, wsn = message.payload
            if wsn > wsn_i[self.pn]:
                reg_i[self.pn] = val
                wsn_i[self.pn] = wsn
            self.send(message.src, req_id, tag="ack_a_r")

        if message.tag == "ack_a_r":
            if message.payload == reqsn_i[self.pn] and self.n_ack_atom >= 0:
                self.n_ack_atom += 1
                if self.n_ack_atom >= (N_READS - 1) / 2:
                    print(self.buffer)
                    output.record(self.pid, "READ end", self.buffer)
                    self.n_ack_atom = -1

        if message.tag == "write_announcement":
            if message.payload[1] > wsn_i[self.pn]:
                reg_i[self.pn] = message.payload[0]
                wsn_i[self.pn] = message.payload[1]
            self.send(message.src, message.payload[1], tag="ack_w")

        if message.tag == "ack_r":
            req_id, wsn_src, val_src = message.payload
            if req_id == reqsn_i[self.pn] and self.n_ack >= 0:
                self.n_ack += 1
                if self.max_ack < wsn_src:
                    self.max_ack = wsn_src
                    self.max_val = val_src
                if self.n_ack >= (N_READS - 1) / 2:
                    self.n_ack = -1
                    self.read_at()

        if message.tag == "read_announcement":
            self.send(message.src, (message.payload, wsn_i[self.pn], reg_i[self.pn]), tag="ack_r")


def print_message(now: float, message: Message) -> None:
    print(
        f"{now:5.2f}  "
        f"{message.src:<5} -> {message.dst:<5}  "
        f"{message.tag:<5}  {message.payload}"
    )


def main() -> None:
    global output, w, r
    traces, output_path = load_trace_from_command_line("atReg_e_output.trace", "input.trace")

    env = simpy.Environment()
    network = EventNetwork(env, delay=1.0)
    w = Write("wr", network)
    r = [Read(f"r{i + 1}", network) for i in range(N_READS)]
    output = OutputTrace(env)

    for i, el in enumerate(r):
        el.start(i)

    for pid, trace in traces.items():
        proc = w if pid == "wr" else r[int(pid[1:]) - 1]
        env.process(run_trace(env, pid, proc, trace, output))

    env.run()
    output.write_to(output_path)


main()