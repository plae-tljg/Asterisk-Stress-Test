#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Direct GPU-service load generator (isolates ASR / embedding search).

Hammers the GPU server (13.114) HTTP endpoints directly with N concurrent
workers — no engine, no FastAGI — to find each service's saturation curve:

  - ASR :9999  POST /transcribe-with-language (distinct wavs per request)
  - RAG :8081  POST /api/search

Every request is timed and appended as one JSON line to --out (with
latency, audio duration, RTF, and size). Each finished call is also
printed to stdout as `[ASR w=<id>] <wav> <status> <ms>ms audio=<s>s
rtf=<r>`. The summary reports latency + RTF percentiles, throughput,
error rate, and status counts.

Usage:
    python scripts/stress/gpu_isolator.py --asr-concurrency 10 --duration 60 \
        --asr-wav /tmp/opencode/corpus/out --machine doc_260723_023334 \
        --out logs/isolator.jsonl
"""
import argparse
import glob
import json
import os
import random
import threading
import time
import wave

ASR_URL = "http://192.168.13.114:9999/transcribe-with-language"
SEARCH_URL = "http://192.168.13.114:8081/api/search"


def wav_info(path):
    """Return (duration_s, size_bytes) for a wav file; (0.0, size) on failure."""
    dur = 0.0
    try:
        with wave.open(path, "rb") as w:
            dur = w.getnframes() / max(w.getframerate(), 1)
    except Exception:
        pass
    try:
        size = os.path.getsize(path)
    except Exception:
        size = 0
    return round(dur, 3), size


def asr_once(wav, timeout):
    t0 = time.time()
    try:
        import requests
        with open(wav, "rb") as fh:
            r = requests.post(ASR_URL, files={"file": (os.path.basename(wav), fh,
                                                      "audio/wav")},
                              timeout=timeout)
        return r.status_code, int((time.time() - t0) * 1000)
    except Exception as e:
        return "ERR", int((time.time() - t0) * 1000)


def search_once(text, machine, timeout):
    t0 = time.time()
    try:
        import requests
        r = requests.post(SEARCH_URL,
                          json={"text": text, "dbname": "ai_db2",
                                "machine_id": machine, "threshold": 0.4},
                          timeout=timeout)
        return r.status_code, int((time.time() - t0) * 1000)
    except Exception as e:
        return "ERR", int((time.time() - t0) * 1000)


def worker_asr(wid, wavs, duration, timeout, out_fh, lock, stats):
    end = time.time() + duration
    n = 0
    while time.time() < end:
        wav = random.choice(wavs)
        t0 = time.time()
        status, ms = asr_once(wav, timeout)
        audio_dur, size = wav_info(wav)
        rtf = round(ms / 1000.0 / audio_dur, 3) if audio_dur > 0 else 0.0
        ok = isinstance(status, int) and status == 200
        wall = round(time.time(), 3)
        with lock:
            out_fh.write(json.dumps({"type": "asr", "worker": wid, "status": str(status),
                                     "latency_ms": ms, "audio_dur_s": audio_dur,
                                     "rtf": rtf, "size_kb": round(size / 1024, 1),
                                     "wav": os.path.basename(wav),
                                     "wall": wall,
                                     "t": round(time.time() - t0, 3)}) + "\n")
            out_fh.flush()
            stats["asr"].append(ms if ok else -1)
            stats["asr_rtf"].append(rtf if ok else -1.0)
            stats["status_counts"][str(status)] = stats["status_counts"].get(str(status), 0) + 1
            if not ok:
                stats["asr_err"] += 1
        print(f"[ASR w={wid}] {os.path.basename(wav)} {status} {ms}ms "
              f"audio={audio_dur}s rtf={rtf}", flush=True)
        n += 1
    stats["asr_done"].append(n)


def worker_search(wid, texts, machine, duration, timeout, out_fh, lock, stats):
    end = time.time() + duration
    n = 0
    while time.time() < end:
        text = random.choice(texts)
        t0 = time.time()
        status, ms = search_once(text, machine, timeout)
        with lock:
            out_fh.write(json.dumps({"type": "search", "worker": wid, "status": str(status),
                                     "latency_ms": ms, "t": round(time.time() - t0, 3)}) + "\n")
            out_fh.flush()
            stats["search"].append(ms if isinstance(status, int) and status == 200 else -1)
            if not (isinstance(status, int) and status == 200):
                stats["search_err"] += 1
        n += 1
    stats["search_done"].append(n)


def main():
    ap = argparse.ArgumentParser(description="GPU service isolator")
    ap.add_argument("--asr-concurrency", type=int, default=0)
    ap.add_argument("--search-concurrency", type=int, default=0)
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--asr-wav", default="/tmp/opencode/corpus/out")
    ap.add_argument("--machine", default="doc_260723_023334")
    ap.add_argument("--timeout", type=int, default=120)
    ap.add_argument("--out", default="logs/isolator.jsonl")
    args = ap.parse_args()

    if not args.asr_concurrency and not args.search_concurrency:
        print("need --asr-concurrency and/or --search-concurrency")
        return 1

    wavs = sorted(glob.glob(os.path.join(args.asr_wav, "*.wav")))
    texts = ["我想查下有關家務嘅資料", "點樣慳力啲做家務", "保護關節有咩要注意",
             "超市送貨服務點用", "姿勢正確有咩好處", "點樣減少壓力",
             "家務有妙法", "量力而為", "多謝你幫手", "唔該晒"]

    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    out_fh = open(args.out, "w")
    lock = threading.Lock()
    stats = {"asr": [], "search": [], "asr_err": 0, "search_err": 0,
             "asr_done": [], "search_done": [],
             "asr_rtf": [], "status_counts": {}}

    threads = []
    for i in range(args.asr_concurrency):
        t = threading.Thread(target=worker_asr, args=(i, wavs, args.duration,
                                                      args.timeout, out_fh, lock, stats))
        t.start()
        threads.append(t)
    for i in range(args.search_concurrency):
        t = threading.Thread(target=worker_search, args=(i, texts, args.machine,
                                                         args.duration, args.timeout,
                                                         out_fh, lock, stats))
        t.start()
        threads.append(t)

    for t in threads:
        t.join()
    out_fh.close()

    def pct(vals, p):
        ok = [v for v in vals if v >= 0]
        if not ok:
            return "n/a"
        ok.sort()
        return ok[min(len(ok) - 1, int(len(ok) * p / 100))]

    def mean(vals):
        ok = [v for v in vals if v >= 0]
        if not ok:
            return "n/a"
        return round(sum(ok) / len(ok), 1)

    print("\n=== isolator summary ===")
    for kind in ("asr", "search"):
        if stats[kind]:
            reqs = len(stats[kind])
            errs = stats[kind + "_err"]
            print(f"{kind}: reqs={reqs} errs={errs} "
                  f"err_rate={errs/max(reqs,1)*100:.1f}% "
                  f"p50={pct(stats[kind], 50)}ms p95={pct(stats[kind], 95)}ms "
                  f"p99={pct(stats[kind], 99)}ms "
                  f"max={max([v for v in stats[kind] if v >= 0], default='n/a')}ms "
                  f"mean={mean(stats[kind])}ms "
                  f"throughput={reqs/args.duration:.1f} req/s")
            if kind == "asr" and stats["asr_rtf"]:
                print(f"  asr_rtf (latency/audio_dur): "
                      f"p50={pct(stats['asr_rtf'], 50)} p95={pct(stats['asr_rtf'], 95)} "
                      f"p99={pct(stats['asr_rtf'], 99)} "
                      f"max={max([v for v in stats['asr_rtf'] if v >= 0], default='n/a')} "
                      f"mean={mean(stats['asr_rtf'])}")
            if stats["status_counts"]:
                print(f"  status_counts: {dict(sorted(stats['status_counts'].items()))}")
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())
