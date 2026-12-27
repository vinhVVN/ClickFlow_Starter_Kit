"""Read-only connectivity check, intended to run INSIDE the Master VM.

No credentials, service starts, network reconfiguration or table writes.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import socket
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler

import yaml


def probe(config):
    targets = {"superset": config["endpoints"]["superset"],
               "thrift": "thrift://" + config["endpoints"]["thrift"],
               "metastore": config["catalog"]["metastore_uri"]}
    report = {"timestamp": datetime.now(timezone.utc).isoformat(), "hostname": socket.gethostname(),
              "scope": "connectivity_only_not_cluster_acceptance", "checks": []}
    for name, url in targets.items():
        endpoint = urlsplit(url)
        if endpoint.username or endpoint.password or not endpoint.hostname or not endpoint.port:
            raise ValueError("Endpoint phải có host/port và không chứa credentials")
        result = {"service": name, "host": endpoint.hostname, "port": endpoint.port}
        try:
            result["resolved_addresses"] = sorted({info[4][0] for info in socket.getaddrinfo(
                endpoint.hostname, endpoint.port, type=socket.SOCK_STREAM)})
            with socket.create_connection((endpoint.hostname, endpoint.port), timeout=3):
                pass
            if name == "superset":
                # Do not send private-cluster requests through a machine-wide proxy.
                with build_opener(ProxyHandler({})).open(url.rstrip("/") + "/health", timeout=5) as response:
                    if response.status != 200:
                        raise RuntimeError("Health endpoint not HTTP 200")
            result["status"] = "PASS"
        except Exception as exc:
            result.update(status="BLOCKED", error_type=type(exc).__name__)
        report["checks"].append(result)
    report["status"] = "PASS" if all(c["status"] == "PASS" for c in report["checks"]) else "BLOCKED"
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/cluster.yaml")
    parser.add_argument("--output", type=Path, default=Path("results/ml15_ml16/preflight"))
    args = parser.parse_args()
    with open(args.config) as handle:
        config = yaml.safe_load(handle)
    report = probe(config)
    args.output.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    path = args.output / ("connectivity_" + stamp + ".json")
    path.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    print("EVIDENCE", path)
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
