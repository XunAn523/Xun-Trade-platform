"""Join bounded same-host traces; nested file/SDK/callback costs are not additive."""
from __future__ import annotations


def analyze(traces: dict, orders: list[dict]) -> dict:
    joined = []
    for order in orders:
        trace = traces.get(order["account"])
        result = {"account": order["account"], "index": order["index"],
                  "status": order["status"], "complete": False}
        joined.append(result)
        if trace is None or any(trace[s]["dropped"] for s in ("owner", "writer")):
            result["reason"] = "missing-or-dropped-trace"
            continue
        key = f"order-{order['index'] + 4}"
        owner, writer = trace["owner"]["rows"], trace["writer"]["rows"]
        own = [r for r in owner if r[2] == key]
        try:
            def one(stage):
                matches = [r for r in own if r[1] == stage]
                if len(matches) != 1:
                    raise ValueError("missing/duplicate " + stage)
                return matches[0][0]

            def journal(kind):
                pubs = [r for r in own if r[1] == "published_" + kind]
                if len(pubs) != 1:
                    raise ValueError("missing/duplicate publication")
                pub = pubs[0]
                begin = max(r[0] for r in own if r[1] == "submit_begin_" + kind and r[0] <= pub[0])
                events = {r[1]: r[0] for r in writer if r[3] == pub[3]}
                seen = [r[0] for r in owner if r[1] == "completion_seen" and r[3] == pub[3]]
                if len(seen) != 1:
                    raise ValueError("missing completion")
                fields = {r[1][5:]: r[4] for r in writer if r[2] == key
                          and r[1].startswith("file_")
                          and events["sink_begin"] <= r[0] <= events["sink_end"]}
                return [begin, events["received"], events["sink_begin"], events["sink_end"],
                        events["complete_publish"], seen[0]], fields

            call, call_file = journal("CALL_STARTED")
            outcome, result_file = journal("NATIVE_ACCEPTED")
            points = [order["scheduled_ns"], order["offered_ns"], one("child_received"), one("admitted"),
                      *call, one("native_begin"), one("native_end"), *outcome,
                      one("reply_ready"), order["delivered_ns"]]
            names = ["arrival_lateness", "ingress_ipc_and_scheduling", "admission", "owner_queue",
                     "call_submit_and_queue", "call_decode", "call_sink", "call_receipt",
                     "call_completion_wait", "ready_and_authority", "native_call_and_validation",
                     "result_owner_queue", "result_submit_and_queue", "result_decode", "result_sink",
                     "result_receipt", "result_completion_wait", "reply_build", "reply_ipc_and_scheduling"]
            if any(b < a for a, b in zip(points, points[1:])):
                raise ValueError("non-monotonic or incomplete same-host timeline")
            durations = dict(zip(names, (b - a for a, b in zip(points, points[1:]))))
            assert sum(durations.values()) == order["latency_ns"]
            result.update(complete=True, stages_ns=durations, file_nested={"call": call_file, "result": result_file},
                          dominant_stage=max(durations, key=durations.get),
                          callback_events=[r for r in own if r[1] == "callback_collected"])
        except (KeyError, ValueError, TypeError) as exc:
            result["reason"] = str(exc)
    return {"complete": all(r["complete"] for r in joined), "orders": joined,
            "scope": "disjoint scheduled-to-delivered wall intervals; file durations nested; callback may finish after reply"}
