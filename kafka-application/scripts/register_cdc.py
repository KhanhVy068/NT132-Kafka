"""Register the connector idempotently and wait for its PostgreSQL task."""

import json
from pathlib import Path
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


URL = "http://connect:8083/connectors/nt132-inventory"
CONFIG = Path(__file__).resolve().parents[1] / "config" / "products-connector.json"


def register():
    request = Request(URL + "/config", CONFIG.read_bytes(), method="PUT",
                      headers={"Content-Type": "application/json"})
    deadline = monotonic() + 180
    while monotonic() < deadline:
        try:
            if request.method == "PUT":
                with urlopen(request, timeout=20) as response:
                    response.read()
                request = Request(URL + "/status", method="GET")
            with urlopen(request, timeout=10) as response:
                status = json.load(response)
            states = [status["connector"]["state"], *(t["state"] for t in status["tasks"])]
            if "FAILED" in states:
                raise RuntimeError(f"Connector/task FAILED. Inspect {URL}/status and connect logs")
            if states == ["RUNNING", "RUNNING"]:
                print("nt132-inventory connector and task 0 RUNNING")
                return
        except HTTPError as error:
            if error.code not in (404, 409, 500, 502, 503, 504):
                raise
            print(f"Connect returned HTTP {error.code}, retrying", flush=True)
        except (TimeoutError, URLError) as error:
            print(f"Connect unavailable ({type(error).__name__}), retrying", flush=True)
        sleep(2)
    raise TimeoutError("nt132-inventory did not reach RUNNING within 180 seconds")


if __name__ == "__main__":
    register()
