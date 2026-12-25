#!/usr/bin/env python3
"""The stand-in's queues, from a test: put, count, list and clear them.

    mqq.py DIR put QUEUE [--body TEXT | --hex HEX] [--repeat N] [--ccsid N] [--format F]
                         [--persistent 0|1] [--properties TEXT]
                         [--correlid HEX] [--msgid HEX] [--reply QUEUE] [--reply-qmgr QMGR]
    mqq.py DIR count QUEUE
    mqq.py DIR list QUEUE     one JSON object a message
    mqq.py DIR clear QUEUE
    mqq.py DIR restart QUEUE  what is not persistent is gone

A message is one file: the 324 bytes of an MQMD (version 1), the length of its
properties, its properties and its body.
"""
import argparse, json, pathlib, struct, sys, time

MD = struct.Struct("<4s7i8s2i24s24si48s48s12s32s32si28s8s8s4s")
assert MD.size == 324


def queue(root, name):
    path = pathlib.Path(root) / "q" / name
    path.mkdir(parents=True, exist_ok=True)
    return path


def put(a):
    body = bytes.fromhex(a.hex) if a.hex is not None else (a.body * a.repeat).encode("cp500" if a.ccsid == 500 else "latin-1" if a.ccsid == 819 else "utf-8")
    now = time.gmtime()
    md = MD.pack(b"MD  ", 1, 0, 8, -1, 0, 546, a.ccsid, a.format.ljust(8).encode(), -1, a.persistent,
                 bytes.fromhex(a.msgid).ljust(24, b"\0") if a.msgid else b"ID" + time.time_ns().to_bytes(22, "big"),
                 bytes.fromhex(a.correlid).ljust(24, b"\0"), 0, a.reply.ljust(48).encode(), a.reply_qmgr.ljust(48).encode(),
                 b"tester      ", b"", b"".ljust(32), 0, b"".ljust(28),
                 time.strftime("%Y%m%d", now).encode(), time.strftime("%H%M%S00", now).encode(), b"    ")
    props = a.properties.encode()
    path = queue(a.dir, a.queue) / f"{time.time_ns():020}-000000.msg"
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(md + struct.pack("<i", len(props)) + props + body)
    tmp.rename(path)


def messages(a):
    return sorted(queue(a.dir, a.queue).glob("*.msg"))


def read(path):
    data = path.read_bytes()
    f = MD.unpack(data[:324])
    plen = struct.unpack("<i", data[324:328])[0]
    body = data[328 + plen:]
    codec = {500: "cp500", 819: "latin-1"}.get(f[7], "utf-8")
    text = lambda b: b.decode("latin-1").rstrip(" \0")
    return {"ccsid": f[7], "encoding": f[6], "format": text(f[8]), "persistence": f[10], "msgid": f[11].hex(),
            "correlid": f[12].hex(), "reply": text(f[14]), "reply_qmgr": text(f[15]), "user": text(f[16]),
            "length": len(body), "hex": body.hex(), "body": body.decode(codec, "replace")}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("dir")
    p.add_argument("do", choices=["put", "count", "list", "clear", "restart"])
    p.add_argument("queue")
    p.add_argument("--body", default="")
    p.add_argument("--hex")
    p.add_argument("--repeat", type=int, default=1)
    p.add_argument("--ccsid", type=int, default=1208)
    p.add_argument("--format", default="MQSTR")
    p.add_argument("--persistent", type=int, default=1)
    p.add_argument("--properties", default="")
    p.add_argument("--correlid", default="")
    p.add_argument("--msgid", default="")
    p.add_argument("--reply", default="")
    p.add_argument("--reply-qmgr", default="")
    a = p.parse_args()
    if a.do == "put":
        put(a)
    elif a.do == "count":
        print(len(messages(a)))
    elif a.do == "list":
        for path in messages(a):
            print(json.dumps(read(path), ensure_ascii=False))
    else:
        for path in messages(a):
            if a.do == "clear" or read(path)["persistence"] != 1:
                path.unlink()


if __name__ == "__main__":
    sys.exit(main())
