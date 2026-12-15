#!/usr/bin/env python3
"""Send an independently scheduled multi-cell import plan and preserve raw arrival evidence."""
import argparse
import concurrent.futures
import http.client
import json
import math
import os
import pathlib
import threading
import time
import urllib.parse

CONNECTIONS=threading.local()


def make_request(scheduled, endpoint, target, headers, data, deadline):
    actual=time.monotonic()
    if actual-scheduled>deadline:
        return None,actual,"driver_late"
    try:
        cache=getattr(CONNECTIONS,"values",None)
        if cache is None:
            cache=CONNECTIONS.values={}
        if endpoint.netloc not in cache:
            kind=http.client.HTTPSConnection if endpoint.scheme=="https" else http.client.HTTPConnection
            cache[endpoint.netloc]=kind(endpoint.hostname,endpoint.port,timeout=15)
        client=cache[endpoint.netloc]
        client.request("POST",target,data,headers)
        response=client.getresponse()
        body=response.read()
        try:
            value=json.loads(body)
        except (UnicodeError,json.JSONDecodeError):
            value={}
        return response.status,actual,value.get("id",value.get("code",""))
    except (OSError,http.client.HTTPException) as error:
        if endpoint.netloc in cache:
            cache.pop(endpoint.netloc).close()
        return None,actual,type(error).__name__


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("plan",type=pathlib.Path,help="JSON Lines with at_seconds, cell, authority, rows, request_key and either file or pointer")
    parser.add_argument("targets",type=pathlib.Path,help="JSON mapping cell to origin and token_env")
    parser.add_argument("output",type=pathlib.Path)
    parser.add_argument("--workers",type=int,default=16)
    parser.add_argument("--send-lag-ms",type=int,default=250)
    parser.add_argument("--max-rows",type=int,required=True,help="Explicit offered-row ceiling")
    parser.add_argument("--max-seconds",type=float,required=True,help="Explicit schedule horizon")
    args=parser.parse_args()
    if args.workers<1 or args.max_rows<1 or args.max_seconds<=0:
        parser.error("Worker count, row ceiling and schedule horizon must be positive")
    plan=[json.loads(line) for line in args.plan.read_text().splitlines() if line]
    targets=json.loads(args.targets.read_text())
    if not plan or sum(int(item["rows"]) for item in plan)>args.max_rows:
        parser.error("Plan exceeds the authorized offered-row ceiling or is empty")
    row_offsets=[item["at_seconds"] for item in plan]
    if row_offsets!=sorted(row_offsets) or row_offsets[0]<0 or row_offsets[-1]>args.max_seconds:
        parser.error("Plan timestamps are unsorted or outside the run horizon")
    start=time.monotonic()+0.5
    base_wall=time.time()+0.5
    future_to_row={}
    with args.output.open("x") as output, concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        for row in plan:
            target=targets[row["cell"]]
            address=urllib.parse.urlsplit(target["url"])
            if address.scheme!="https" and address.hostname not in ("127.0.0.1","localhost","::1"):
                parser.error("Remote benchmark targets require HTTPS")
            path=address.path.rstrip("/")+"/v1/imports?"+urllib.parse.urlencode({"authority":row["authority"]})
            if "pointer" in row:
                body=json.dumps(row["pointer"]).encode()
                media_type="application/vnd.settlement.evidence+json"
            else:
                file=args.plan.parent/pathlib.Path(row["file"])
                if file.stat().st_size>32*1024*1024:
                    raise RuntimeError("Input batch exceeds 32 MiB")
                body=file.read_bytes()
                media_type="application/octet-stream"
            headers={"Authorization":"Bearer "+os.environ[target["token_env"]],
                     "Idempotency-Key":row["request_key"],"Content-Type":media_type}
            instant=start+row["at_seconds"]
            if time.monotonic()<instant:
                time.sleep(instant-time.monotonic())
            while len(future_to_row)>=args.workers*2:
                finished,_=concurrent.futures.wait(future_to_row,return_when=concurrent.futures.FIRST_COMPLETED)
                for future in finished:
                    save(output,future_to_row.pop(future),future.result(),start,base_wall)
            future=pool.submit(make_request,instant,address,path,headers,body,args.send_lag_ms/1000)
            future_to_row[future]=row
        for future in concurrent.futures.as_completed(future_to_row):
            save(output,future_to_row[future],future.result(),start,base_wall)


def save(output,row,result,start,base_wall):
    status,actual,metadata=result
    second=row["at_seconds"]
    output.write(json.dumps(dict(cell=row["cell"],rows=row["rows"],request_key=row["request_key"],
        minute=math.floor(second/60),scheduled_epoch=base_wall+second,
        send_lag_ms=1000*(actual-start-second),status=status,manifest_or_error=metadata))+"\n")
    output.flush()


if __name__=="__main__":
    main()
