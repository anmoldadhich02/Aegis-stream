"""Collect optional Kafka and Delta observations plus a local HTTP scaling benchmark."""
import argparse
import json
import os
import statistics
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from urllib.request import urlopen


def collect(args):
    path = args.output
    result = json.loads(path.read_text()) if path.exists() else {}
    observed = datetime.now(UTC).isoformat()
    if args.kafka:
        cmd = [args.kafka_cli,"--bootstrap-server",args.kafka,"--all-groups","--describe"]
        report = subprocess.run(cmd,check=True,capture_output=True,text=True,timeout=40)
        rows = []
        for line in report.stdout.splitlines():
            parts = line.split()
            if len(parts)>=6 and parts[2].isdigit():
                rows.append(dict(Group=parts[0],Topic=parts[1],Partition=int(parts[2]),
                                 Lag=int(parts[5]) if parts[5].isdigit() else None,Observed=observed))
        result["Kafka consumer lag"] = rows
    if args.delta:
        from deltalake import DeltaTable
        result["Lakehouse tables"] = [{"Table":str(folder),"Rows":DeltaTable(str(folder)).to_pyarrow_dataset().count_rows(),
                                       "Observed":observed} for folder in args.delta]
    if args.url:
        results, costs = [], []
        def query(_):
            start = perf_counter()
            with urlopen(args.url,timeout=15) as response:
                response.read()
            return 1000*(perf_counter()-start)
        for workers in (1,2,4):
            start = perf_counter()
            with ThreadPoolExecutor(workers) as pool:
                times = list(pool.map(query,range(24)))
            elapsed = perf_counter()-start
            results.append({"Endpoint":args.url,"Concurrent clients":workers,"Queries":len(times),
                            "Requests/s":round(len(times)/elapsed,2),"Median ms":round(statistics.median(times),2),
                            "Max ms":round(max(times),2),"Observed":observed})
            if args.hourly_usd is not None:
                costs.append({"Concurrent clients":workers,"Configured USD/hour":args.hourly_usd,
                              "Estimated USD per 1M queries":round(args.hourly_usd*elapsed/3600*1e6/len(times),4),
                              "Observed":observed})
        result["Scaling measurements"] = results
        if costs:
            result["Cost results"] = costs
    with tempfile.NamedTemporaryFile(mode="w",dir=path.parent,delete=False) as out:
        json.dump(result,out)
        name = out.name
    os.replace(name,path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    parser.add_argument("--url",help="Read-only HTTP endpoint to benchmark")
    parser.add_argument("--kafka",help="Kafka bootstrap server")
    parser.add_argument("--kafka-cli",default="kafka-consumer-groups.sh")
    parser.add_argument("--delta",nargs="+",type=Path,help="Delta table directories (requires deltalake and pyarrow)")
    parser.add_argument("--hourly-usd",type=float,help="User-supplied hourly compute rate")
    collect(parser.parse_args())
