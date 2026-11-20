#!/usr/bin/env python3
"""Exercise the M1 unprivileged registration handshake and procfs root anchors."""

import argparse
from contextlib import ExitStack
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import uuid

from m1_tools import tool_matches


BEACON_KEYS = ("EPOCH_SESSION_ID", "EPOCH_PRINCIPAL_ID", "EPOCH_SESSION_TOKEN")


@dataclass(frozen=True)
class ProcStat:
    pid: int
    comm: str
    ppid: int
    starttime_ticks: int


def read_stat(pid):
    text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
    start, end = text.index("("), text.rindex(")")
    fields = text[end + 1 :].split()
    return ProcStat(pid, text[start + 1 : end], int(fields[1]), int(fields[19]))


def publish_json(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value) + "\n", encoding="utf-8")
    temp.replace(path)


def command_wrapper(registry, principal, command, *, env_beacon=True):
    if not registry.is_dir():
        raise ValueError(f"registry must be an existing directory: {registry}")
    session = uuid.uuid4().hex
    read_fd, write_fd = os.pipe()
    try:
        child = os.fork()
    except OSError:
        os.close(read_fd)
        os.close(write_fd)
        raise
    if child == 0:
        os.close(write_fd)
        try:
            ack = os.read(read_fd, 1)
            os.close(read_fd)
            if ack != b"1":
                os._exit(125)
            env = os.environ.copy()
            for key in BEACON_KEYS:
                env.pop(key, None)
            if env_beacon:
                env["EPOCH_SESSION_ID"] = session
                env["EPOCH_PRINCIPAL_ID"] = principal
                env["EPOCH_SESSION_TOKEN"] = session
            os.execvpe(command[0], command, env)
        except OSError as error:
            os.write(2, f"{command[0]}: {error}\n".encode(errors="replace"))
            os._exit(127 if isinstance(error, FileNotFoundError) else 126)

    def forward(signum, _frame):
        try:
            os.kill(child, signum)
        except ProcessLookupError:
            pass

    os.close(read_fd)
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, forward)
    try:
        manifest = {"session_id": session, "principal_id": principal,
                    "anchors": [{**asdict(read_stat(os.getpid())), "role": "wrapper"},
                                {**asdict(read_stat(child)), "role": "child"}]}
        publish_json(registry / f"{session}.json", manifest)
        os.write(write_fd, b"1")
    finally:
        os.close(write_fd)
        _, status = os.waitpid(child, 0)
    code = os.waitstatus_to_exitcode(status)
    return code if code >= 0 else 128 - code


def resolve(registry, pid):
    by_instance = {}
    for path in registry.glob("*.json"):
        try:
            session = json.loads(path.read_text(encoding="utf-8"))
            owner = (session["principal_id"], session["session_id"])
            anchors = [((root["pid"], root["starttime_ticks"]), root.get("role", "child" if i else "wrapper"))
                       for i, root in enumerate(session["anchors"])]
            if not all(isinstance(value, str) and value for value in owner) or not all(
                type(key[0]) is int and type(key[1]) is int and role in ("wrapper", "child")
                for key, role in anchors
            ):
                continue
        except (OSError, ValueError, TypeError, KeyError):
            continue
        for key, role in anchors:
            by_instance.setdefault(key, {}).setdefault(role, set()).add(owner)

    chain = []
    seen = set()
    while pid > 0 and pid not in seen and len(chain) < 128:
        seen.add(pid)
        try:
            process = read_stat(pid)
        except (OSError, ValueError, IndexError):
            break
        if chain and process.starttime_ticks > chain[-1].starttime_ticks:
            break
        chain.append(process)
        owners_by_role = by_instance.get((process.pid, process.starttime_ticks))
        if owners_by_role is not None:
            # A nested launcher's wrapper is also the outer launcher's first child.
            owners = owners_by_role.get("wrapper") or owners_by_role["child"]
            if len(owners) != 1:
                break
            principal, session = next(iter(owners))
            return {"principal_id": principal, "session_id": session,
                    "source": "ProcStatRootAnchor", "chain": [asdict(item) for item in chain]}
        pid = process.ppid
    return {"principal_id": "UNKNOWN_SESSION", "session_id": None, "source": "unknown",
            "chain": [asdict(item) for item in chain]}


def hold_tools(ready):
    commands = {"git": ["git", "hash-object", "--stdin"],
                "python3": [sys.executable, "-c", "import sys; sys.stdin.buffer.read()"]}
    with ExitStack() as processes:
        children = {
            tool: processes.enter_context(subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL))
            for tool, command in commands.items()
        }
        publish_json(ready, {tool: child.pid for tool, child in children.items()})
        sys.stdin.buffer.read()
        for child in children.values():
            child.communicate(timeout=10)
        return 0 if all(child.returncode == 0 for child in children.values()) else 1


def cgroup_probe():
    root = Path("/sys/fs/cgroup")
    if not (root / "cgroup.controllers").is_file():
        return {"status": "unavailable", "reason": "cgroup v2 is not mounted"}
    current = next((line[3:] for line in Path("/proc/self/cgroup").read_text().splitlines()
                    if line.startswith("0::")), "/")
    parent = root / current.lstrip("/")
    group = parent / f"epochfs-m1-{uuid.uuid4().hex}"
    try:
        group.mkdir()
    except OSError as error:
        return {"status": "unavailable", "operation": "mkdir", "errno": error.errno, "reason": error.strerror}
    report = {}
    try:
        code = ("import sys, subprocess; sys.stdin.read(); "
                "subprocess.run([sys.executable, '-c', 'print(open(\"/proc/self/cgroup\").read(), end=\"\")'], check=True)")
        with subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, text=True, start_new_session=True) as worker:
            try:
                (group / "cgroup.procs").write_text(f"{worker.pid}\n", encoding="ascii")
                inherited, _ = worker.communicate("", timeout=10)
            except BaseException:
                try:
                    os.killpg(worker.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                worker.wait()
                raise
        if worker.returncode != 0 or not inherited.rstrip().endswith(f"/{group.name}"):
            report.update(status="unavailable", reason="child cgroup inheritance was not observed")
        else:
            report.update(status="delegated", inheritance_verified=True)
    except (OSError, subprocess.SubprocessError) as error:
        report.update(status="unavailable", operation="move_or_read", reason=str(error))
    finally:
        try:
            group.rmdir()
        except OSError as error:
            report["cleanup_error"] = str(error)
    return report


def stop_workload(process):
    if process.stdin is not None and not process.stdin.closed:
        process.stdin.close()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()


def observe(registry, workload):
    cases = []
    for item in workload["tools"]:
        tool, pid = item["tool"], item["pid"]
        resolved = resolve(registry, pid)
        observed_tool = resolved["chain"][0]["comm"] if resolved["chain"] else None
        matched = resolved["principal_id"] == item["expected_principal"] and tool_matches(tool, observed_tool)
        cases.append({**item, **resolved, "observed_tool": observed_tool, "process_session": os.getsid(pid),
                      "matched": matched})

    proc_access = {}
    sibling = workload["probe_pid"]
    for name in ("stat", "environ", "fd"):
        path = Path(f"/proc/{sibling}/{name}")
        try:
            if name == "fd":
                with os.scandir(path) as entries:
                    next(entries, None)
            else:
                with path.open("rb") as stream:
                    stream.read(1)
            proc_access[name] = {"readable": True}
        except OSError as error:
            proc_access[name] = {"readable": False, "errno": error.errno}
    return {"cases": cases, "unregistered": resolve(registry, os.getpid()), "proc_access": proc_access,
            "observer_pid": os.getpid(), "observer_session": os.getsid(0)}


def verify(workdir):
    if os.geteuid() == 0:
        raise ValueError("run the Mode-Minimal probe as an ordinary user")
    script = Path(__file__).resolve()
    principals = ("user:dev", "agent:a", "agent:b")
    env = {key: value for key, value in os.environ.items() if key not in BEACON_KEYS}
    with tempfile.TemporaryDirectory(prefix="epochfs-attribution-", dir=workdir) as temp:
        root = Path(temp)
        registry = root / "registry"
        registry.mkdir(mode=0o700)
        workers = []
        with ExitStack() as cleanup:
            for index, principal in enumerate(principals):
                ready = root / f"ready-{index}.json"
                process = subprocess.Popen(
                    [sys.executable, script, "run", "--no-env-beacon", "--registry", registry,
                     "--principal", principal, "--",
                     sys.executable, script, "hold-tools", ready],
                    stdin=subprocess.PIPE, start_new_session=True, env=env,
                )
                cleanup.callback(stop_workload, process)
                workers.append((principal, process, ready))

            end = time.monotonic() + 10
            workload = {"tools": [], "probe_pid": workers[0][1].pid}
            for principal, process, ready in workers:
                while not ready.is_file():
                    if process.poll() is not None or time.monotonic() > end:
                        raise RuntimeError(f"workload did not become ready: {principal}")
                    time.sleep(0.01)
                tools = json.loads(ready.read_text(encoding="utf-8"))
                for tool, pid in tools.items():
                    workload["tools"].append({"expected_principal": principal, "tool": tool, "pid": pid})
            observation = subprocess.run(
                [sys.executable, script, "observe", registry], input=json.dumps(workload), text=True,
                stdout=subprocess.PIPE, check=True, timeout=10, start_new_session=True, env=env,
            )
            report = json.loads(observation.stdout)
        child_status = [process.returncode for _, process, _ in workers]

    cases = report["cases"]
    matched = sum(case["matched"] for case in cases)
    worker_sessions = {case["process_session"] for case in cases}
    separate_sessions = len(worker_sessions) == len(principals) and report["observer_session"] not in worker_sessions
    report.update(mode="Mode-Minimal", prototype=True, uid=os.geteuid(), total=len(cases), matched=matched,
                  controller_pid=os.getpid(), separate_process_sessions=separate_sessions,
                  cgroup_probe=cgroup_probe(), workload_exit_codes=child_status)
    print(json.dumps(report))
    passed = matched == len(principals) * 2 and child_status == [0] * len(principals) and separate_sessions
    return 0 if passed and report["unregistered"]["principal_id"] == "UNKNOWN_SESSION" else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    run = sub.add_parser("run", help="register a root before starting a command")
    run.add_argument("--registry", required=True, type=Path)
    run.add_argument("--principal", required=True)
    run.add_argument("--no-env-beacon", action="store_true", help="exercise only the procfs root anchor")
    run.add_argument("command", nargs=argparse.REMAINDER)
    observer = sub.add_parser("resolve", help="resolve a PID from a separate observer")
    observer.add_argument("--registry", required=True, type=Path)
    observer.add_argument("--pid", required=True, type=int)
    probe = sub.add_parser("verify", help="exercise three isolated sessions with real tools")
    probe.add_argument("--workdir", required=True, type=Path)
    worker = sub.add_parser("hold-tools", help="internal workload entry point")
    worker.add_argument("ready", type=Path)
    inspection = sub.add_parser("observe", help="internal independent observation entry point")
    inspection.add_argument("registry", type=Path)
    args = parser.parse_args()
    if args.action == "run":
        command = args.command[1:] if args.command[:1] == ["--"] else args.command
        if not command or not args.principal:
            parser.error("run needs a principal and a command")
        return command_wrapper(args.registry, args.principal, command, env_beacon=not args.no_env_beacon)
    if args.action == "resolve":
        print(json.dumps(resolve(args.registry, args.pid)))
        return 0
    if args.action == "verify":
        return verify(args.workdir)
    if args.action == "observe":
        print(json.dumps(observe(args.registry, json.load(sys.stdin))))
        return 0
    return hold_tools(args.ready)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"probe_attribution: {error}", file=sys.stderr)
        raise SystemExit(1)
