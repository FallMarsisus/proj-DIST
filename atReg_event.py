import simpy

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess

N_READS = 4
WRITER = N_READS
reqsn_i = (1 + N_READS) * [0]
wsn_i = (1 + N_READS) * [0]
reg_i = N_READS * [-1]


class Write(EventProcess):
    def write_val(self, value):
        wsn_i[WRITER] += 1
        self.n_ack = 0
        self.broadcast((value, wsn_i[WRITER]), tag="write_announcement")

    def handle_message(self, message: Message) -> None:
        print_message(self.env.now, message)
        if message.tag == "ack_w" and message.payload == wsn_i[WRITER] and self.n_ack >= 0:
            self.n_ack += 1
            if self.n_ack >= N_READS / 2:
                print("End of Write")
                self.n_ack = -1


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


def schedule(env: simpy.Environment, delay: float, action) -> None:
    timer = env.timeout(delay)
    timer.callbacks.append(lambda _event: action())


def main() -> None:
    env = simpy.Environment()
    network = EventNetwork(env, delay=1.0)
    w = Write("w", network)
    r3 = Read("r3", network)
    r2 = Read("r2", network)
    r1 = Read("r1", network)
    r0 = Read("r0", network)

    r2.start(2)
    r3.start(3)
    r1.start(1)
    r0.start(0)

    schedule(env, 1.0, lambda: w.write_val(1))
    schedule(env, 2.0, lambda: r0.read_val())
    schedule(env, 3.0, lambda: w.write_val(42))
    schedule(env, 4.0, lambda: r3.read_val())

    env.run()


main()