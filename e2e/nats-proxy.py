#!/usr/bin/env python3
"""A NATS proxy for the e2e scripts. It carries a client's connections to a
server on 127.0.0.1, and acts on the messages its rules name, so that a script
can stop a runtime at a chosen write, delay a write, or lose an answer.

    nats-proxy.py DIR SERVER_PORT

It listens on a free port of 127.0.0.1 and writes it to DIR/port. Its rules
are in DIR/rules.json, read again for each message: a list of

    {"name": "k1", "subject": "vxaudit.proposals", "contains": "text",
     "action": "hold", "secs": 3, "count": 1, "after": "k0", "after_secs": 4}

A rule acts on what a client publishes (PUB or HPUB) to a subject its glob
matches, when the message holds `contains`:

    hold        it is never sent on: the client waits for its answer, until
                something kills it, and nothing it sends later reaches the
                server
    delay       it is sent on after `secs` seconds, and what the client sends
                later waits behind it
    defer       it is sent on after `secs` seconds, and what the client sends
                later goes on meanwhile: a write still on its way to the
                server when its client stopped waiting for the answer
    drop_reply  it is sent on, and the server's answer to it is dropped

A rule acts `count` times (once by default). With `after`, it acts only once
that rule has acted, and with `after_secs`, only that many seconds after.
Each time a rule acts, DIR/fired gets a line: the rule's name, the subject,
the client's connection (its port) and the time, in seconds since the epoch.
"""
import asyncio
import fnmatch
import json
import os
import sys
import time

DIR, SERVER = sys.argv[1], int(sys.argv[2])
LIMIT = 1 << 22
acted = {}  # name: (times, when it first acted)


def rules():
    try:
        with open(os.path.join(DIR, "rules.json")) as f:
            return json.load(f)
    except (OSError, ValueError):
        return []


def rule_for(subject, message, conn):
    for rule in rules():
        name = rule["name"]
        times, _ = acted.get(name, (0, 0.0))
        if times >= rule.get("count", 1):
            continue
        after = rule.get("after")
        if after:
            if after not in acted:
                continue
            if time.monotonic() - acted[after][1] < rule.get("after_secs", 0):
                continue
        if not fnmatch.fnmatchcase(subject, rule["subject"]):
            continue
        if rule.get("contains") and rule["contains"].encode() not in message:
            continue
        acted[name] = (times + 1, acted.get(name, (0, time.monotonic()))[1])
        with open(os.path.join(DIR, "fired"), "a") as f:
            f.write(f"{name} {subject} {conn} {time.time():.3f}\n")
        return rule
    return None


async def client_to_server(reader, writer, drops, conn):
    while True:
        line = await reader.readline()
        if not line:
            return
        op = line.split(b" ", 1)[0].strip().upper()
        if op in (b"PUB", b"HPUB"):
            parts = line.split()
            message = await reader.readexactly(int(parts[-1]) + 2)
            subject = parts[1].decode()
            reply = parts[2].decode() if len(parts) == (4 if op == b"PUB" else 5) else None
            rule = rule_for(subject, message, conn)
            if rule and rule["action"] == "hold":
                # nothing more reaches the server, until the client is gone
                while await reader.read(1 << 16):
                    pass
                return
            if rule and rule["action"] == "delay":
                await asyncio.sleep(rule.get("secs", 1))
            if rule and rule["action"] == "defer":
                # one write of the whole message, between two of the others
                asyncio.get_running_loop().call_later(rule.get("secs", 1), late, writer, line + message)
                continue
            if rule and rule["action"] == "drop_reply" and reply:
                drops.add(reply)
            writer.write(line + message)
        else:
            writer.write(line)
        await writer.drain()


def late(writer, data):
    if not writer.is_closing():
        writer.write(data)


async def server_to_client(reader, writer, drops):
    while True:
        line = await reader.readline()
        if not line:
            return
        op = line.split(b" ", 1)[0].strip().upper()
        if op in (b"MSG", b"HMSG"):
            parts = line.split()
            message = await reader.readexactly(int(parts[-1]) + 2)
            subject = parts[1].decode()
            if subject in drops:
                drops.discard(subject)
                continue
            writer.write(line + message)
        else:
            writer.write(line)
        await writer.drain()


async def quietly(pump):
    try:
        await pump
    except (OSError, asyncio.IncompleteReadError, ValueError):
        pass


async def carry(client_reader, client_writer):
    try:
        server_reader, server_writer = await asyncio.open_connection("127.0.0.1", SERVER, limit=LIMIT)
    except OSError:
        client_writer.close()
        return
    drops = set()
    conn = (client_writer.get_extra_info("peername") or ("", 0))[1]
    pumps = [
        asyncio.ensure_future(quietly(client_to_server(client_reader, server_writer, drops, conn))),
        asyncio.ensure_future(quietly(server_to_client(server_reader, client_writer, drops))),
    ]
    _, running = await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
    for pump in running:
        pump.cancel()
    for writer in (server_writer, client_writer):
        writer.close()


async def main():
    server = await asyncio.start_server(carry, "127.0.0.1", 0, limit=LIMIT)
    port = server.sockets[0].getsockname()[1]
    with open(os.path.join(DIR, "port.tmp"), "w") as f:
        f.write(str(port))
    os.replace(os.path.join(DIR, "port.tmp"), os.path.join(DIR, "port"))
    async with server:
        await server.serve_forever()


asyncio.run(main())
