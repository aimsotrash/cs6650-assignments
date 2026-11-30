#!/usr/bin/env python3
"""Every 5 s: how many AMQP connections and queues each broker reports in each state (running / flow / blocked).
   RABBIT_PASS=... python3 flow.py out.csv BROKER_IP..."""
import base64, collections, json, os, signal, sys, time, urllib.request
signal.signal(signal.SIGTERM, lambda *a: sys.exit(0))
auth = "Basic " + base64.b64encode((os.environ.get("RABBIT_USER", "skitrak") + ":" + os.environ["RABBIT_PASS"]).encode()).decode()
def get(ip, path):
    req = urllib.request.Request(f"http://{ip}:15672/api/{path}", headers={"Authorization": auth})
    return json.load(urllib.request.urlopen(req, timeout=4))
with open(sys.argv[1], "w", buffering=1) as f:
    f.write("time,broker,connection_states,queue_states\n")
    while True:
        for ip in sys.argv[2:]:
            try:
                c = collections.Counter(x.get("state", "?") for x in get(ip, "connections?columns=state"))
                q = {x["name"]: x.get("state", "?") for x in get(ip, "queues/%2F?columns=name,state") if x["name"].startswith("resort.")}
                f.write(f'{time.strftime("%H:%M:%S")},{ip},"{dict(c)}","{q}"\n')
            except Exception as e:
                f.write(f'{time.strftime("%H:%M:%S")},{ip},error,{type(e).__name__}\n')
        time.sleep(5)
