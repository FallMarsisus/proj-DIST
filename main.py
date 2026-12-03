"""Ping-pong written with message handlers instead of blocking receives."""

import pathlib
import sys

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
# from adapters.events_on_blocking import EventNetwork, EventProcess


class Alice(EventProcess):
    def start(self) -> None:
        self.send("bob", {"n": 1}, tag="ping")

    def handle_message(self, message: Message) -> None:
        if message.tag != "pong":
            return

        print_message(self.env.now, message)
        number = message.payload["n"]
        if number < 3:
            self.send("bob", {"n": number + 1}, tag="ping")
        else:
            self.send("bob", {"received": 3}, tag="done")


class Bob(EventProcess):
    value = 0
    def handle_message(self, message: Message) -> None:
        print_message(self.env.now, message)
        if message.tag != "done":
            self.send(message.src, message.payload, tag="pong")


def print_message(now: float, message: Message) -> None:
    print(
        f"{now:5.2f}  "
        f"{message.src:<5} -> {message.dst:<5}  "
        f"{message.tag:<5}  {message.payload}"
    )


def main() -> None:
    env = simpy.Environment()
    network = EventNetwork(env, delay=1.0)
    alice = Alice("alice", network)
    Bob("bob", network)

    alice.start()
    env.run()


if __name__ == "__main__":
    main()
