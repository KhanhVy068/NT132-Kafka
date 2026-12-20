"""UC03 host CLI. Only Docker CLI and Python standard library are needed here."""
import argparse
import json
import os
from pathlib import Path
import re
from queue import Queue, Empty
import subprocess
from threading import Thread
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
FILES = ("docker-compose.yml", "docker-compose.local.yml", "docker-compose.cdc.yml",
         "docker-compose.cdc.local.yml")


def run(*args):
    return subprocess.run(args, cwd=ROOT, check=True, capture_output=True, text=True,
                          encoding="utf8", timeout=90).stdout


class Control:
    def __init__(self, session=None):
        project = os.environ.get("COMPOSE_PROJECT_NAME", "")
        if not re.fullmatch(r"nt132-kafka-test-[a-z0-9-]+", project):
            raise ValueError("Set COMPOSE_PROJECT_NAME to an isolated nt132-kafka-test-* project")
        self.project = project
        env = os.environ["STACK_ENV"]
        if not re.fullmatch(r"\.env\.[a-zA-Z0-9_-]+", env) or not (ROOT / env).is_file():
            raise ValueError("Use a project-specific STACK_ENV")
        self.compose = ["docker", "compose", "-p", project, "--env-file", env]
        for file in FILES:
            self.compose.extend(["-f", file])
        self.compose.extend(["--profile", "inventory"])
        config = json.loads(run(*self.compose, "config", "--format", "json"))
        if config["name"] != project or config["networks"]["default"]["name"] != project+"_default":
            raise ValueError("Unexpected Compose network")
        dependencies = ("broker", "inventory-postgres", "stock-view-postgres")
        infos = json.loads(run("docker", "inspect", *(project+"-"+s+"-1" for s in dependencies)))
        if len(infos) != len(dependencies):
            raise ValueError("Missing dependency")
        for service, info in zip(dependencies, infos):
            labels = info["Config"]["Labels"]
            path = "/var/lib/kafka/data" if service == "broker" else "/var/lib/postgresql/data"
            volumes = [m["Name"] for m in info["Mounts"] if m["Type"] == "volume"
                       and m["Destination"] == path]
            if (labels["com.docker.compose.project"] != project
                    or labels["com.docker.compose.service"] != service
                    or not info["State"]["Running"] or not volumes
                    or any(not v.startswith(project+"_") for v in volumes)
                    or list(info["NetworkSettings"]["Networks"]) != [project+"_default"]):
                raise ValueError("Unexpected stack scope or stopped dependency")
        self.session = session or uuid4().hex
        self.proc = None

    def __enter__(self):
        self.proc = subprocess.Popen([*self.compose, "run", "--rm", "--no-deps", "-T",
                                      "--entrypoint", "python", "uc02", "-Bu", "-m", "demo.observer"],
                                     cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     text=True, encoding="utf8")
        self.responses = Queue()
        Thread(target=self._read, daemon=True).start()
        return self

    def _read(self):
        for line in self.proc.stdout:
            self.responses.put(line)
        self.responses.put(None)

    def __exit__(self, *_):
        self.proc.stdin.close()
        self.proc.wait(timeout=30)
        self.proc.stdout.close()

    def request(self, op, **fields):
        self.proc.stdin.write(json.dumps(dict(session=self.session, op=op, **fields))+"\n")
        self.proc.stdin.flush()
        try:
            line = self.responses.get(timeout=40)
        except Empty as exc:
            raise TimeoutError("Observer timed out") from exc
        if not line:
            raise RuntimeError("Observer unavailable. Check setup, schema and network")
        return json.loads(line)

    def containers(self):
        ids = run("docker", "ps", "-aq", "--no-trunc", "--filter",
                  "label=com.docker.compose.project="+self.project,
                  "--filter", "label=com.docker.compose.service=inventory",
                  "--filter", "label=com.docker.compose.oneoff=False").split()
        rows = {}
        for info in json.loads(run("docker", "inspect", *ids)) if ids else []:
            labels = info["Config"]["Labels"]
            name = "inventory-" + labels["com.docker.compose.container-number"]
            if (labels["com.docker.compose.project"] != self.project or
                    labels["com.docker.compose.service"] != "inventory" or
                    info["Name"] != "/"+self.project+"-"+name or
                    info["HostConfig"]["NetworkMode"] != self.project+"_default"):
                raise ValueError("Container outside project")
            state = info["State"]
            status = state["Status"].upper()
            if status == "EXITED":
                status = "ERROR" if state["ExitCode"] else "STOPPED"
            rows[name] = dict(name=name, id=info["Id"], container_status=status,
                              client_id="inventory-"+info["Config"]["Hostname"],
                              started=state["StartedAt"], exit_code=state["ExitCode"])
        return rows

    def status(self):
        return self.request("status", containers=list(self.containers().values()))

    def action(self, op, name):
        if op not in ("start", "stop", "restart", "kill"):
            raise ValueError("Unsupported operation")
        row = self.containers().get(name)
        if not row:
            raise ValueError("Unknown Inventory replica")
        self.request("action", action=op, name=name, client=row["client_id"])
        run("docker", op, row["id"])
        current = self.containers().get(name)
        if current and current["id"] == row["id"]:
            self.request("docker", name=name, client=row["client_id"],
                         state=current["container_status"], code=current["exit_code"])

    def scale(self, count):
        if type(count) is not int or not 0 <= count <= 8:
            raise ValueError("Demo supports 0..8 replicas")
        rows = self.containers()
        self.request("action", action=f"scale {count}")
        if count and count != len(rows):
            run(*self.compose, "up", "-d", "--no-deps", "--no-build", "--no-recreate",
                "--scale", f"inventory={count}", "inventory")
            rows = self.containers()
            if len(rows) != count:
                raise RuntimeError("Unexpected replica count after Compose scale")
        for name, row in rows.items():
            if (row["container_status"] == "RUNNING") != bool(count):
                self.action("start" if count else "stop", name)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--session")
    commands = parser.add_subparsers(dest="command", required=True)
    for op in ("status", "list", "watch", "assignment", "stop-all"):
        commands.add_parser(op)
    for op in ("stop", "start", "restart"):
        commands.add_parser(op).add_argument("--consumer", required=True)
    commands.add_parser("scale").add_argument("--count", required=True, type=int)
    commands.add_parser("history").add_argument("--limit", default=50, type=int)
    args = parser.parse_args()
    with Control(args.session) as control:
        op = args.command
        if op == "history":
            control.session = args.session
            data = control.request("history", limit=max(1, min(args.limit, 1000)))
        else:
            if op in ("scale", "stop-all"):
                control.scale(0 if op == "stop-all" else args.count)
            elif op in ("start", "stop", "restart"):
                control.action(op, args.consumer)
            while True:
                data = control.status()
                if op != "watch":
                    break
                print(json.dumps(data), flush=True)
                time.sleep(1)
            if op == "list":
                data = data["consumers"]
            elif op == "assignment":
                data = data["topics"]
        print(json.dumps(data, indent=2))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
