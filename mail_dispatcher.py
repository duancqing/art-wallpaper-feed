#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""常驻自接力“叫号”程序（运行于公开仓库 GitHub Actions，标准 runner 分钟免费不限量）。

职责边界：
- 本程序不发送邮件、不接触 GMAIL_APP_PASSWORD / SMTP；
- 只按北京时间在到点（含 15 分钟补发窗口）调用 GitHub 官方 workflow_dispatch API，
  触发私有仓库 duancqing/daily-art-mail 的对应发信工作流（传 auto_relay=true 去重）；
- 每棒默认运行 300 分钟后通过 workflow_dispatch 启动同一工作流的下一棒再退出，实现 7×24 自接力；
- 两条独立链（A、B）同时常驻：链 A 准点叫号，链 B 错后 STAGGER_SECONDS 秒兜底叫号；
  私有仓库发信工作流自带并发串行 + 远端最新状态去重守卫，绝不重复发信。
- --watchdog 模式：检查两条链是否仍有活跃运行，若某条链已死则立即重新拉起（供定时 cron / 手动调用）。
"""
import argparse
import datetime
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

BJ_TZ = datetime.timezone(datetime.timedelta(hours=8), name="Asia/Shanghai")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

TARGET_REPO = os.environ.get("TARGET_REPO", "duancqing/daily-art-mail")
SELF_REPO = os.environ.get("SELF_REPO", "duancqing/art-wallpaper-feed")

# (北京时刻, 任务名, 私有仓库工作流文件, 额外 inputs)
SCHEDULE = [
    ("11:30", "art", "daily.yml", {"slot": "11:30"}),
    ("12:00", "meditation", "meditation.yml", {}),
    ("16:30", "exercise", "exercise.yml", {}),
    ("17:30", "art", "daily.yml", {"slot": "17:30"}),
    ("20:00", "poems", "poems.yml", {}),
    ("20:20", "boil_egg", "boil-egg.yml", {}),
]

CHAINS = [("a", "mail-chain-a.yml"), ("b", "mail-chain-b.yml")]


def now_bj():
    return datetime.datetime.now(BJ_TZ)


def log(msg):
    print(f"[{now_bj().strftime('%Y-%m-%d %H:%M:%S')} BJ] {msg}", flush=True)


def api(method, url, payload=None, token="", retries=5, timeout=30):
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    last_err = ""
    for attempt in range(1, retries + 1):
        req = urllib.request.Request(
            url, data=body, method=method,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
                "User-Agent": "PublicMailDispatcher/1.0",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.read().decode("utf-8", errors="ignore")
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", errors="ignore")[:200]
            last_err = f"HTTP {e.code}: {detail}"
            # 4xx（除 429 外）重试意义不大，但 409/422 偶发分支保护竞争可重试
            if e.code in (401, 403, 404, 422) and e.code != 429:
                log(f"API 错误（不重试）：{last_err}")
                return e.code, detail
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
        log(f"API {method} 第 {attempt}/{retries} 次未成功（{last_err}），稍后重试…")
        time.sleep(min(20, 3 * attempt))
    return -1, last_err


def dispatch_workflow(repo, workflow_file, token, inputs):
    url = f"https://api.github.com/repos/{repo}/actions/workflows/{workflow_file}/dispatches"
    status, _ = api("POST", url, {"ref": "main", "inputs": inputs}, token=token)
    ok = status in (200, 201, 204)
    log(f"dispatch {repo}/{workflow_file} inputs={inputs} -> HTTP {status} ({'OK' if ok else 'FAIL'})")
    return ok


def load_chain_state(chain_id):
    path = os.path.join(BASE_DIR, f"dispatch_state_{chain_id}.json")
    try:
        with open(path, "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d.get("fired"), dict):
            return path, d
    except Exception:
        pass
    return path, {"fired": {}}


def save_and_push_state(path, state):
    state["updated_at_bj"] = now_bj().strftime("%Y-%m-%d %H:%M:%S")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
        f.write("\n")
    subprocess.run(["git", "config", "user.name", "github-actions[bot]"], cwd=BASE_DIR, check=False)
    subprocess.run(["git", "config", "user.email", "github-actions[bot]@users.noreply.github.com"], cwd=BASE_DIR, check=False)
    fn = os.path.basename(path)
    subprocess.run(["git", "add", fn], cwd=BASE_DIR, check=False)
    diff = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=BASE_DIR, check=False)
    if diff.returncode == 0:
        return
    subprocess.run(["git", "commit", "-m", f"chore: dispatcher state {fn} [skip ci]"], cwd=BASE_DIR, check=False)
    for attempt in range(1, 4):
        subprocess.run(["git", "pull", "--rebase", "origin", "main"], cwd=BASE_DIR, check=False)
        r = subprocess.run(["git", "push", "origin", "HEAD:main"], cwd=BASE_DIR, check=False)
        if r.returncode == 0:
            return
        time.sleep(2 * attempt)


def prune(state, today):
    cutoff = (datetime.datetime.strptime(today, "%Y-%m-%d") - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    state["fired"] = {k: v for k, v in state.get("fired", {}).items() if k.split("|")[0] >= cutoff}


def run_daemon(chain_id, wf_file, stagger_sec, max_minutes, catchup_minutes, dry_run):
    token = os.environ.get("DISPATCH_PAT", "").strip()
    if not token:
        log("错误：缺少 Secret DISPATCH_PAT")
        return 2

    path, state = load_chain_state(chain_id)
    today = now_bj().strftime("%Y-%m-%d")
    prune(state, today)
    save_and_push_state(path, state)

    log(f"叫号链 {chain_id.upper()} 启动：max_minutes={max_minutes}，catchup={catchup_minutes}分，错峰={stagger_sec}秒，dry_run={dry_run}")
    started_mono = time.monotonic()
    handoff_done = False
    last_attempt = {}  # 失败重试节流：每槽 60 秒最多重试一次

    while True:
        now = now_bj()
        today = now.strftime("%Y-%m-%d")
        prune(state, today)

        for hhmm, kind, wf, extra in SCHEDULE:
            h, m = map(int, hhmm.split(":"))
            target = now.replace(hour=h, minute=m, second=0, microsecond=0) + datetime.timedelta(seconds=stagger_sec)
            diff = (now - target).total_seconds()
            key = f"{today}|{hhmm}"
            if 0 <= diff <= catchup_minutes * 60 and key not in state["fired"]:
                if time.monotonic() - last_attempt.get(key, 0) < 60:
                    continue
                last_attempt[key] = time.monotonic()
                log(f"链 {chain_id.upper()} 到点叫号：{hhmm} -> {kind} ({wf})")
                if dry_run:
                    ok = True
                    log(f"[DRY-RUN] 模拟叫号 {hhmm} {kind}，不实际触发私有仓库工作流")
                else:
                    inputs = dict(extra)
                    inputs["auto_relay"] = True
                    ok = dispatch_workflow(TARGET_REPO, wf, token, inputs)
                if ok:
                    state["fired"][key] = now.strftime("%Y-%m-%d %H:%M:%S")
                    save_and_push_state(path, state)

        elapsed_min = (time.monotonic() - started_mono) / 60.0
        if elapsed_min >= max_minutes and not handoff_done:
            log(f"链 {chain_id.upper()} 已运行 {elapsed_min:.1f} 分钟，准备自我接力…")
            if dispatch_workflow(SELF_REPO, wf_file, token, {"max_minutes": str(max_minutes), "dry_run": dry_run}):
                handoff_done = True
                save_and_push_state(path, state)
                log(f"链 {chain_id.upper()} 接力请求已成功发出，本棒退出交给下一棒。")
                time.sleep(10)
                return 0
            log("接力请求暂未成功，60 秒后重试（进程不退出）")
            started_mono = time.monotonic() - (max_minutes - 1) * 60

        time.sleep(10)


def run_watchdog(dry_run=False):
    token = os.environ.get("DISPATCH_PAT", "").strip()
    if not token:
        log("错误：缺少 DISPATCH_PAT，无法执行看门狗检查")
        return 2
    for chain_id, wf in CHAINS:
        active = []
        for st in ("in_progress", "queued", "waiting"):
            url = f"https://api.github.com/repos/{SELF_REPO}/actions/workflows/{wf}/runs?status={st}&per_page=10"
            code, txt = api("GET", url, token=token, retries=3)
            if code == 200 and txt:
                try:
                    active += json.loads(txt).get("workflow_runs", [])
                except Exception:
                    pass
        ids = sorted({x["id"] for x in active})
        log(f"看门狗检查链 {chain_id.upper()}（{wf}）：当前活跃运行数 {len(ids)} -> {ids}")
        if not ids:
            log(f"链 {chain_id.upper()} 无活跃运行，立即拉起！")
            if not dry_run:
                dispatch_workflow(SELF_REPO, wf, token, {"max_minutes": "300", "dry_run": False})
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--watchdog", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    chain_id = os.environ.get("CHAIN_ID", "a").strip() or "a"
    wf_file = os.environ.get("WORKFLOW_FILE", f"mail-chain-{chain_id}.yml").strip()
    stagger = int(os.environ.get("STAGGER_SECONDS", "0"))
    max_minutes = max(1, min(330, int(float(os.environ.get("MAX_MINUTES", "300")))))
    catchup = max(0, min(60, int(float(os.environ.get("CATCHUP_MINUTES", "15")))))

    if args.watchdog:
        return run_watchdog(dry_run=args.dry_run)
    return run_daemon(chain_id, wf_file, stagger, max_minutes, catchup, args.dry_run)


if __name__ == "__main__":
    sys.exit(main() or 0)
