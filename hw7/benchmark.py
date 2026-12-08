import argparse
import csv
import hashlib
import http.client
import json
import os
import platform
import re
import socket
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from statistics import mean, median, quantiles
from threading import Barrier, Event
from time import perf_counter, sleep


MODEL = "Qwen2.5-0.5B-Instruct"
REVISION = "9217f5db79a29953eb74d5343926648285ec7e67"
CONFIGS = (("Q4_K_M", "f16"), ("Q4_K_M", "q8_0"), ("Q8_0", "f16"))
SLOTS = 3
SHORT, LONG = 100, 3072
GRID = (
    ("base", SHORT, 128, 1),
    ("output_512", SHORT, 512, 1),
    ("parallel_2", SHORT, 128, 2),
    ("parallel_3", SHORT, 128, 3),
)
LONG_GRID = (("long", LONG, 128, 1), ("long_warm_2", LONG, 128, 1),
             ("long_warm_3", LONG, 128, 1))
GENERATION = {
    "temperature": 0, "seed": 42, "ignore_eos": True, "stream": True,
    "return_tokens": True, "cache_prompt": True,
}
RSS_INTERVAL = 0.05
REQUEST_METRICS = ("ttft_ms", "tpot_ms", "latency_ms", "output_tok_s")
BATCH_METRICS = ("batch_tok_s", "rss_before_mib", "rss_peak_mib")
LOG_DETAILS = re.compile(r"offloaded \d+/\d+ layers|flash_attn\s*=|KV buffer size|"
                         r"llama_kv_cache:.*size =|n_ctx_slot =")


def api(port, path, payload=None):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=120)) as conn:
        conn.request("GET" if payload is None else "POST", path,
                     None if payload is None else json.dumps(payload),
                     {"Content-Type": "application/json"})
        response = conn.getresponse()
        data = json.load(response)
        if response.status != 200:
            raise RuntimeError(f"{path}: HTTP {response.status}: {data}")
        return data


@contextmanager
def server(binary, model, kv_type):
    with tempfile.TemporaryDirectory(prefix="hw7-") as directory:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        flags = [
            "--host", "127.0.0.1", "--port", str(port),
            "-c", "12288", "-np", str(SLOTS), "-ngl", "all",
            "-fa", "on", "-ctk", kv_type, "-ctv", kv_type, "-t", "8", "-tb", "8",
            "-b", "2048", "-ub", "512", "-cb", "--no-kv-unified", "--no-context-shift",
            "--cache-ram", "0", "--no-cache-idle-slots", "--slot-save-path", directory,
            "-lv", "4",
        ]
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("LLAMA_ARG_")}
        command = [str(binary), "-m", str(model), *flags]
        log = Path(directory) / "server.log"
        with log.open("wb") as output:
            process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT, env=env)
        try:
            deadline = perf_counter() + 120
            while process.poll() is None and perf_counter() < deadline:
                try:
                    if api(port, "/health")["status"] == "ok":
                        break
                except (OSError, RuntimeError):
                    pass
                sleep(0.2)
            else:
                raise RuntimeError("llama-server did not become ready")
            slots = api(port, "/slots")
            if [slot["n_ctx"] for slot in slots] != [4096] * SLOTS:
                raise RuntimeError(f"Unexpected server slots: {slots}")
            flags[flags.index(directory)] = "<slot_dir>"
            details = [line.split(" ", 2)[-1].strip() for line in log.read_text(encoding="utf-8").splitlines()
                       if LOG_DETAILS.search(line)]
            yield port, process.pid, {
                "command": [binary.name, "-m", model.name, *flags],
                "startup": details,
            }
        except Exception:
            with log.open("rb") as output:
                output.seek(max(0, log.stat().st_size - 6000))
                print(output.read().decode(errors="replace"), flush=True)
            raise
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def make_prompts(port):
    places = ("coast", "valley", "forest", "lake", "plateau")
    weather = ("cloudy", "sunny", "foggy", "windy", "rainy")
    notes = "".join(
        f"Day {day}: the {places[day % 5]} station reported {weather[day * 3 % 5]} "
        f"weather, {12 + day * 7 % 19} degrees and winds at {3 + day * 11 % 30} km/h.\n"
        for day in range(1, 180)
    )
    instruction = "\nBased on the log, write a numbered list of field observations.\n1."

    def tokenize(content):
        return api(port, "/tokenize", {"content": content, "parse_special": False})["tokens"]

    prefix, suffix = tokenize(notes), tokenize(instruction)
    return {length: prefix[:length - len(suffix)] + suffix for length in (SHORT, LONG)}


def completion(port, prompt, max_tokens, slot, barrier):
    payload = json.dumps({**GENERATION, "prompt": prompt, "n_predict": max_tokens,
                          "id_slot": slot})
    first = last = final = None
    streamed = 0
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=120)) as conn:
        barrier.wait(timeout=10)
        start = perf_counter()
        conn.request("POST", "/completion", payload, {"Content-Type": "application/json"})
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"/completion: HTTP {response.status}: {response.read()!r}")
        for line in response:
            arrival = perf_counter()
            if not line.startswith(b"data: "):
                continue
            event = json.loads(line[6:])
            if event.get("tokens"):
                if first is None:
                    first = arrival
                last = arrival
                streamed += len(event["tokens"])
            if event.get("stop"):
                final = event
                end = arrival
                break
    if (final is None or final["id_slot"] != slot or final["truncated"]
            or final["tokens_evaluated"] != len(prompt)
            or final["stop_type"] != "limit" or final["tokens_predicted"] != max_tokens
            or streamed != max_tokens):
        raise RuntimeError(f"Unexpected completion for slot {slot}: {final}")
    timings = final["timings"]
    return start, first, end, {
        "slot": slot,
        "cached_prompt_tokens": timings["cache_n"],
        "processed_prompt_tokens": timings["prompt_n"],
        "server_prefill_ms": timings["prompt_ms"],
        "ttft_ms": (first - start) * 1000,
        "tpot_ms": (last - first) * 1000 / (max_tokens - 1),
        "latency_ms": (end - start) * 1000,
        "output_tok_s": max_tokens / (end - start),
    }


def rss(pid):
    return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)])) / 1024


def watch_rss(pid, done, peak):
    while not done.wait(RSS_INTERVAL):
        peak = max(peak, rss(pid))
    return max(peak, rss(pid))


def batch(port, pid, prompt, max_tokens, concurrency):
    before = rss(pid)
    done = Event()
    barrier = Barrier(concurrency)
    with ThreadPoolExecutor(concurrency + 1) as pool:
        memory = pool.submit(watch_rss, pid, done, before)
        pending = [pool.submit(completion, port, prompt, max_tokens, slot, barrier)
                   for slot in range(concurrency)]
        try:
            results = [future.result() for future in pending]
        finally:
            done.set()
        peak = memory.result()
    starts, first_tokens, ends, rows = zip(*results)
    if max(first_tokens) >= min(ends):
        raise RuntimeError("The requests did not generate concurrently")
    elapsed = max(ends) - min(starts)
    return rows, {"batch_ms": elapsed * 1000, "batch_tok_s": concurrency * max_tokens / elapsed,
                  "rss_before_mib": before, "rss_peak_mib": peak}


def run_grid(port, pid, prompts, conditions, repeats, requests, batches):
    batch(port, pid, prompts[SHORT], 32, SLOTS)
    batch(port, pid, prompts[SHORT], 32, 1)
    for cases in (GRID, LONG_GRID):
        for repeat in range(1, repeats + 1):
            for case, input_tokens, output_tokens, concurrency in cases:
                warm = case.startswith("long_warm")
                if not warm:
                    for slot in range(concurrency):
                        api(port, f"/slots/{slot}?action=erase", {})
                rows, metrics = batch(port, pid, prompts[input_tokens], output_tokens, concurrency)
                common = {**conditions, "case": case, "input_tokens": input_tokens,
                          "output_tokens": output_tokens, "concurrency": concurrency,
                          "repeat": repeat}
                expected_cache = input_tokens - 1 if warm else 0
                for row in rows:
                    if (row["cached_prompt_tokens"] != expected_cache
                            or row["processed_prompt_tokens"] != input_tokens - expected_cache):
                        raise RuntimeError(f"Unexpected cache usage: {common}, {row}")
                    requests.append({**common, **row})
                batches.append({**common, **metrics})
                print(conditions["weights"], conditions["kv"], case, repeat,
                      f'{metrics["batch_ms"]:.0f} ms', flush=True)


def summarize(requests, batches):
    keys = ("weights", "kv", "case", "input_tokens", "output_tokens", "concurrency")
    groups = {}
    for row in batches:
        group = tuple(row[key] for key in keys)
        groups.setdefault(group, ([], []))[1].append(row)
    for row in requests:
        groups[tuple(row[key] for key in keys)][0].append(row)
    for group, (req, batch_rows) in groups.items():
        summary = dict(zip(keys, group), repeats=len(batch_rows), requests=len(req))
        for rows, metrics in ((req, REQUEST_METRICS), (batch_rows, BATCH_METRICS)):
            for metric in metrics:
                values = [row[metric] for row in rows]
                summary[f"{metric}_mean"] = mean(values)
                summary[f"{metric}_median"] = median(values)
        for metric in REQUEST_METRICS[:3]:
            p = quantiles([row[metric] for row in req], n=100, method="inclusive")
            summary.update({f"{metric}_p50": p[49], f"{metric}_p95": p[94]})
        yield summary


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: round(value, 6) if isinstance(value, float) else value
                             for key, value in row.items()})


def hardware():
    info = {"os": platform.platform(), "logical_cpus": os.cpu_count(),
            "python": platform.python_version()}
    if platform.system() == "Darwin":
        info["cpu"] = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"],
                                              text=True).strip()
        info["ram_bytes"] = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"]))
        displays = json.loads(subprocess.check_output(["system_profiler", "-json", "-detailLevel",
                                                       "mini", "SPDisplaysDataType"]))
        info["gpus"] = [
            {"model": gpu.get("sppci_model", gpu.get("_name")),
             "cores": int(gpu["sppci_cores"]) if "sppci_cores" in gpu else None}
            for gpu in displays["SPDisplaysDataType"]
        ]
    return info


def sha256(path):
    with path.open("rb") as file:
        digest = hashlib.sha256()
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--models", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 3:
        parser.error("--repeats must be at least 3")

    binary = args.server.resolve()
    models = {weights: args.models.resolve() / f"{MODEL.lower()}-{weights.lower()}.gguf"
              for weights, _ in CONFIGS}
    run = {
        "started_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "engine": subprocess.check_output([str(binary), "--version"], stderr=subprocess.STDOUT,
                                          text=True).strip(),
        "hardware": hardware(),
        "model": MODEL,
        "models": {weights: {"file": model.name, "size_bytes": model.stat().st_size,
                             "sha256": sha256(model),
                             "url": f"https://huggingface.co/Qwen/{MODEL}-GGUF/resolve/"
                                    f"{REVISION}/{model.name}"}
                   for weights, model in models.items()},
        "generation": GENERATION,
        "repeats": args.repeats,
        "rss_interval_s": RSS_INTERVAL,
        "configurations": [],
    }
    requests, batches = [], []
    fixed_prompts = None
    for weights, kv in CONFIGS:
        with server(binary, models[weights], kv) as (port, pid, details):
            prompts = make_prompts(port)
            if fixed_prompts is not None and prompts != fixed_prompts:
                raise RuntimeError("The model tokenizers produced different prompts")
            fixed_prompts = prompts
            conditions = {"weights": weights, "kv": kv}
            run["configurations"].append({**conditions, **details})
            run_grid(port, pid, prompts, conditions, args.repeats, requests, batches)

    run["prompt_sha256"] = {length: hashlib.sha256(json.dumps(tokens).encode()).hexdigest()
                            for length, tokens in fixed_prompts.items()}
    args.out.mkdir(parents=True, exist_ok=True)
    write_csv(args.out / "requests.csv", requests)
    write_csv(args.out / "batches.csv", batches)
    write_csv(args.out / "summary.csv", list(summarize(requests, batches)))
    (args.out / "run.json").write_text(json.dumps(run, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
