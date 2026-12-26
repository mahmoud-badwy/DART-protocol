"""Audit the pcap captures of DART runs: decode every packet and check the expected traffic.

Usage:
    python3 scripts/audit_pcap.py [results] [--out results/pcap_audit.md]

For each results/<scenario>_<timestamp>_seed<n>/capture.pcap it decodes every UDP
datagram to or from SERVER_PORT with protocol.unpack() and checks:
  * every datagram is a valid DART packet (CRC32, version, type, length)
  * 4 workers got JOIN_ACK; all 1000 Task_IDs were dispatched and had a result
  * crash:  a task was re-dispatched (attempt >= 2) to a different worker, and the
            killed worker's heartbeats stop
  * lossN:  at least one TASK_RESULT was retransmitted (same task and attempt seen twice)
  * delayN: server-sent packets lag: median TASK_RESULT -> ACK_RESULT gap is close to N ms
  * baseline / loss0: no re-dispatch and no retransmitted result
It writes a Markdown report with one example packet sequence per capture,
plus a CSV with the numbers. Exit code 1 if any capture fails a check.
Reads classic libpcap files (Ethernet or Linux cooked link type) with no extra packages.
"""
import argparse
import csv
import re
import statistics
import struct
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import config    # noqa: E402
import protocol  # noqa: E402

RUN_NAME = re.compile(r"^(?P<scenario>[a-z]+\d*)_\d{8}_\d{6}_seed(?P<seed>\d+)$")
LINK_HEADER = {1: 14, 113: 16, 0: 4, 12: 0, 101: 0}     # Ethernet, Linux SLL, BSD loopback, raw IP


def read_pcap(path):
    """Yield (timestamp seconds, src_port, dst_port, udp payload) for every IPv4/UDP packet."""
    with open(path, "rb") as handle:
        header = handle.read(24)
        if len(header) < 24:
            raise ValueError("not a pcap file (too short)")
        magic = header[:4]
        if magic in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1"):
            endian = "<"
        elif magic in (b"\xa1\xb2\xc3\xd4", b"\xa1\xb2\x3c\x4d"):
            endian = ">"
        else:
            raise ValueError("not a classic pcap file (pcapng is not supported)")
        nanos = magic in (b"\x4d\x3c\xb2\xa1", b"\xa1\xb2\x3c\x4d")
        linktype = struct.unpack(endian + "I", header[20:24])[0]
        if linktype not in LINK_HEADER:
            raise ValueError(f"unsupported link type {linktype}")
        skip = LINK_HEADER[linktype]
        while True:
            record = handle.read(16)
            if len(record) < 16:
                return
            sec, frac, caplen, _ = struct.unpack(endian + "IIII", record)
            frame = handle.read(caplen)
            ts = sec + frac / (1e9 if nanos else 1e6)
            ip = frame[skip:]
            if linktype == 1 and frame[12:14] != b"\x08\x00":
                continue
            if len(ip) < 20 or ip[0] >> 4 != 4 or ip[9] != 17:
                continue
            ihl = (ip[0] & 0x0F) * 4
            udp = ip[ihl:]
            if len(udp) < 8:
                continue
            src, dst, length = struct.unpack("!HHH", udp[:6])
            yield ts, src, dst, udp[8:length]


def audit(path, scenario, port=config.SERVER_PORT):
    packets, invalid = [], Counter()
    for ts, src, dst, data in read_pcap(path):
        if port not in (src, dst):
            continue
        packet, reason = protocol.unpack(data)
        if packet is None:
            invalid[reason] += 1
            continue
        packet.update(ts=ts, from_server=src == port, peer=dst if src == port else src)
        packets.append(packet)
    if not packets:
        return dict(capture=path, packets=0, problems=["no DART packets in capture"], example=[])

    t0 = packets[0]["ts"]
    by_type = Counter(protocol.MSG_NAMES[p["type"]] for p in packets)
    of = lambda kind: [p for p in packets if p["type"] == kind]  # noqa: E731
    dispatches, results, acks = of(protocol.TASK_DISPATCH), of(protocol.TASK_RESULT), of(protocol.ACK_RESULT)
    heartbeats = of(protocol.HEARTBEAT)
    workers = sorted({p["worker_id"] for p in of(protocol.JOIN_ACK)})

    # re-dispatches: attempt >= 2, compared with who had the previous attempt
    owner = {}
    for p in dispatches:
        if p["frag_index"] == 0:
            owner.setdefault((p["task_id"], p["attempt"]), p)
    moved = [(owner[(t, a - 1)], p) for (t, a), p in sorted(owner.items(), key=lambda kv: kv[1]["ts"])
             if a >= 2 and (t, a - 1) in owner and owner[(t, a - 1)]["worker_id"] != p["worker_id"]]
    redispatched = sum(1 for (_, a) in owner if a >= 2)

    # retransmitted results: same (task, worker, attempt) seen more than once
    copies = defaultdict(list)
    for p in results:
        copies[(p["task_id"], p["worker_id"], p["attempt"])].append(p)
    resent = {k: v for k, v in copies.items() if len(v) > 1}

    # result -> ACK gap: first result of a (task, attempt) to the first ACK after it
    first_ack = {}
    for p in acks:
        first_ack.setdefault((p["task_id"], p["attempt"]), p)
    gaps = []
    for key, sent in copies.items():
        ack = first_ack.get((key[0], key[2]))
        if ack and ack["ts"] >= sent[0]["ts"] and len(sent) == 1:
            gaps.append((ack["ts"] - sent[0]["ts"]) * 1000)
    dispatch_gaps = []
    for (task, attempt), d in owner.items():
        r = copies.get((task, d["worker_id"], attempt))
        if r:
            dispatch_gaps.append((r[0]["ts"] - d["ts"]) * 1000)

    last_heartbeat = {}
    for p in heartbeats:
        last_heartbeat[p["worker_id"]] = p["ts"]
    end = packets[-1]["ts"]
    silent = sorted(w for w, ts in last_heartbeat.items() if end - ts > 2 * config.WORKER_DEAD_AFTER)

    problems = []
    if invalid:
        problems.append(f"{sum(invalid.values())} invalid datagrams: {dict(invalid)}")
    if len(workers) != 4:
        problems.append(f"JOIN_ACK for {len(workers)} workers")
    for label, items in (("dispatched", dispatches), ("with a result", results)):
        missing = config.NUM_TASKS - len({p["task_id"] for p in items})
        if missing:
            problems.append(f"{missing} Task_IDs never {label}")

    loss = re.fullmatch(r"loss(\d+)", scenario)
    delay = re.fullmatch(r"delay(\d+)", scenario)
    if scenario == "crash":
        if not moved:
            problems.append("no task re-dispatched to a different worker")
        if len(silent) != 1:
            problems.append(f"expected heartbeats of exactly one worker to stop, got {silent}")
    if scenario == "baseline" or (loss and int(loss[1]) == 0):
        if redispatched or resent:
            problems.append(f"{redispatched} re-dispatches and {len(resent)} resent results without faults")
    if loss and int(loss[1]) > 0 and not resent:
        problems.append("no retransmitted TASK_RESULT under loss")
    median_gap = statistics.median(gaps) if gaps else None
    if delay:
        target = int(delay[1])
        if median_gap is None or not target * 0.9 <= median_gap <= target * 1.5:
            problems.append(f"median RESULT->ACK gap {median_gap} ms, expected about {target} ms")

    example = example_lines(scenario, packets, t0, moved, resent, first_ack, silent, heartbeats)
    return dict(
        capture=path, scenario=scenario, packets=len(packets), invalid=sum(invalid.values()),
        by_type=dict(sorted(by_type.items())), workers=workers,
        from_server=sum(p["from_server"] for p in packets),
        tasks_dispatched=len({p["task_id"] for p in dispatches}),
        tasks_with_result=len({p["task_id"] for p in results}),
        tasks_acked=len({p["task_id"] for p in acks}),
        redispatched=redispatched, moved_to_other_worker=len(moved),
        resent_results=len(resent), extra_result_copies=sum(len(v) - 1 for v in resent.values()),
        median_result_to_ack_ms=round(median_gap, 2) if median_gap is not None else "",
        median_dispatch_to_result_ms=round(statistics.median(dispatch_gaps), 2) if dispatch_gaps else "",
        silent_workers=silent, duration_s=round(end - t0, 3),
        problems=problems, example=example,
    )


def describe(p, t0):
    direction = "server -> worker" if p["from_server"] else "worker -> server"
    extra = ""
    if p["type"] == protocol.TASK_RESULT:
        found, nonce = protocol.parse_result(p["payload"])
        extra = f" found={found} nonce={nonce}"
    elif p["type"] == protocol.TASK_DISPATCH and p["frag_count"] == 1:
        start, stop, diff = protocol.parse_dispatch(p["payload"])
        extra = f" range=[{start},{stop}) difficulty={diff}"
    frag = f" frag={p['frag_index']}/{p['frag_count']}" if p["frag_count"] > 1 else ""
    return (f"t={(p['ts'] - t0) * 1000:9.1f} ms  {direction:16s} {protocol.MSG_NAMES[p['type']]:13s} "
            f"task={p['task_id']:<4} worker={p['worker_id']} attempt={p['attempt']}{frag}{extra}")


def example_lines(scenario, packets, t0, moved, resent, first_ack, silent, heartbeats):
    """A short packet sequence that shows the scenario's key mechanism."""
    if scenario == "crash" and moved:
        old, new = moved[0]
        task = old["task_id"]
        seq = [p for p in packets if p["task_id"] == task and p["type"] != protocol.HEARTBEAT]
        if silent:
            beats = [p for p in heartbeats if p["worker_id"] == silent[0]]
            seq = beats[-1:] + seq
        return [describe(p, t0) for p in sorted(seq, key=lambda p: p["ts"])][:10]
    if resent:
        key = max(resent, key=lambda k: len(resent[k]))
        seq = [p for p in packets if p["task_id"] == key[0] and p["type"] != protocol.HEARTBEAT]
        return [describe(p, t0) for p in seq][:12]
    # otherwise the first two tasks: dispatch, result, ACK
    work = (protocol.TASK_DISPATCH, protocol.TASK_RESULT, protocol.ACK_RESULT)
    tasks = []
    for p in packets:
        if p["type"] == protocol.TASK_DISPATCH and p["task_id"] not in tasks:
            tasks.append(p["task_id"])
    seq = [p for p in packets if p["type"] in work and p["task_id"] in tasks[:2]]
    return [describe(p, t0) for p in seq][:8]


def write_report(audits, out_md, out_csv):
    fields = ["capture", "scenario", "packets", "invalid", "workers", "tasks_dispatched",
              "tasks_with_result", "tasks_acked", "redispatched", "moved_to_other_worker",
              "resent_results", "extra_result_copies", "median_dispatch_to_result_ms",
              "median_result_to_ack_ms", "silent_workers", "duration_s", "status", "problems"]
    with open(out_csv, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for a in audits:
            writer.writerow(dict(a, capture=Path(a["capture"]).as_posix(),
                                 workers=" ".join(map(str, a.get("workers", []))),
                                 silent_workers=" ".join(map(str, a.get("silent_workers", []))),
                                 status="PASS" if not a["problems"] else "FAIL",
                                 problems="; ".join(a["problems"])))

    lines = ["# pcap evidence audit", "",
             "Generated by `scripts/audit_pcap.py` from the `capture.pcap` files saved with the",
             "Phase 2 runs (runs 1 and 2 of every scenario). Every UDP datagram to or from port",
             f"{config.SERVER_PORT} was decoded with `protocol.unpack()`. Times are from the start of each capture.",
             "", "## Summary", "",
             "| Capture | Packets | Invalid | Tasks dispatched / with result | Re-dispatched (to another worker) "
             "| Resent results | Median dispatch->result (ms) | Median result->ACK (ms) | Status |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---|"]
    for a in audits:
        name = Path(a["capture"]).parent.name
        lines.append(
            f"| {name} | {a['packets']} | {a.get('invalid', '')} | {a.get('tasks_dispatched', '')} / "
            f"{a.get('tasks_with_result', '')} | {a.get('redispatched', '')} ({a.get('moved_to_other_worker', '')}) "
            f"| {a.get('resent_results', '')} | {a.get('median_dispatch_to_result_ms', '')} "
            f"| {a.get('median_result_to_ack_ms', '')} | {'PASS' if not a['problems'] else 'FAIL: ' + '; '.join(a['problems'])} |")
    lines += ["", "## What each scenario should show", "",
              "* **baseline / loss0**: every task is dispatched once, answered once and ACKed once.",
              "* **crash**: the killed worker's heartbeats stop; its unfinished task is sent again with",
              "  `attempt = 2` to another worker, which returns the result.",
              "* **lossN**: lost ACKs or results make workers resend the same `TASK_RESULT`",
              "  (same task and attempt); the server ACKs the copies without counting them twice.",
              "* **delay150**: only packets from port 9000 are delayed. tcpdump on `lo` records a",
              "  server packet when netem releases it, so a worker's `TASK_RESULT` is followed by the",
              "  server's `ACK_RESULT` about 150 ms later, while dispatch -> result (the worker's",
              "  side, not delayed) stays at the compute time, as in baseline.",
              "", "## Example packet sequences", ""]
    for a in audits:
        lines += [f"### {Path(a['capture']).parent.name}", "", "```"] + a["example"] + ["```", ""]
    Path(out_md).write_text("\n".join(lines), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results", nargs="?", default="results", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    out_md = args.out or args.results / "pcap_audit.md"
    out_csv = out_md.with_suffix(".csv")

    audits = []
    for pcap in sorted(args.results.glob("*/capture.pcap")):
        m = RUN_NAME.match(pcap.parent.name)
        scenario = m["scenario"] if m else ""
        try:
            a = audit(pcap, scenario)
        except ValueError as exc:
            a = dict(capture=pcap, scenario=scenario, packets=0, problems=[str(exc)], example=[])
        a["capture"] = pcap
        audits.append(a)
        status = "PASS" if not a["problems"] else "FAIL"
        print(f"{status} | {pcap.parent.name} | packets={a['packets']} | resent={a.get('resent_results', '')} "
              f"| moved={a.get('moved_to_other_worker', '')} | result->ack={a.get('median_result_to_ack_ms', '')} ms"
              + (f" | {'; '.join(a['problems'])}" if a["problems"] else ""))
    if not audits:
        print(f"no capture.pcap files under {args.results}")
        return 1
    write_report(audits, out_md, out_csv)
    failed = sum(bool(a["problems"]) for a in audits)
    print(f"\n{len(audits)} captures, {failed} failed -> {out_md}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
