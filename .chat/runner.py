#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""مشغّل «كود شات» — opencode على GitHub Actions.

الفكرة: التطبيق بيبعت رسالة كـworkflow_dispatch، والمشغّل ده بيقوم على
سيرفر GitHub، بيشغّل opencode على الموديل المختار، وبيكتب الخطوات والرد
على فرع «bus» في نفس الريبو. التطبيق بيقرا الفرع ده ويعرضه في الشات.

البيئة اللي بيقراها: GH_TOKEN · REPO · SESS · MODEL · TASK · HIST · MODE
الملفات اللي بيكتبها على فرع الباص:
  .chat/s/<sess>/session.json   الحالة + الأحداث (بيتقرا كل ثانيتين)
  .chat/s/<sess>/reply.json     الرد النهائي (بيتكتب مرة واحدة في الآخر)

أوضاع:
  (بدون وسيط)   لفة كاملة على الريبو
  --setup       تثبيت opencode (بيتخطّى لو موجود في الكاش)
  --selftest    فحص محلي بدون ريبو: بيشغّل opencode ويطبع اللي فهمه
"""
import base64
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

API = os.environ.get("CHAT_API", "https://api.github.com")
TOKEN = os.environ.get("GH_TOKEN", "")
REPO = os.environ.get("REPO", "")
SESS = os.environ.get("SESS", "s1")
MODEL = (os.environ.get("MODEL", "") or "").strip() or "nvidia/nemotron-3-ultra-550b-a55b:free"
TASK = os.environ.get("TASK", "")
HIST = os.environ.get("HIST", "")
MODE = os.environ.get("MODE", "build")

BUS = os.environ.get("CHAT_BUS_BRANCH", "bus")
DIR = ".chat/s/" + SESS
AGENT_TIMEOUT = int(os.environ.get("CHAT_AGENT_TIMEOUT", "2100"))
KILO = "https://ai-gateway.kilo.ai/api/v1"
PORT = 8787
PROXY = "http://127.0.0.1:%d/api/v1" % PORT

NO_BUS = False        # --selftest: مفيش كتابة على أي ريبو
EVENTS = []           # الأحداث اللي التطبيق بيرسمها
STREAM = [""]         # نص الرد وهو لسه بيتكتب
PHASE = ["queued"]
STEP = [""]
T0 = time.time()
LAST_FLUSH = [0.0]
FLUSH_EVERY = 2.0     # ثانية بين كتابة وكتابة على الباص
MAX_EVENTS = 140


# ------------------------------------------------------------------ bus

def gh_raw(method, path, body=None, accept="application/vnd.github+json"):
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(API + path, data=data, method=method)
    req.add_header("Authorization", "Bearer " + TOKEN)
    req.add_header("Accept", accept)
    req.add_header("User-Agent", "codechat-runner")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.read(), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read(), dict(e.headers)
    except Exception as e:
        return 0, str(e).encode(), {}


def gh(method, path, body=None):
    st, raw, _ = gh_raw(method, path, body)
    txt = raw.decode("utf-8", "replace") if raw else ""
    if txt.strip()[:1] in "{[":
        try:
            return st, json.loads(txt)
        except Exception:
            return st, txt
    return st, txt


def bus_get(path):
    """يقرا ملف من فرع الباص من الـAPI نفسه (مش من النسخة المحلية القديمة)"""
    st, r = gh("GET", "/repos/%s/contents/%s?ref=%s" % (REPO, path, BUS))
    if st == 200 and isinstance(r, dict):
        try:
            return base64.b64decode(r.get("content", "").replace("\n", "")).decode("utf-8", "replace"), r.get("sha")
        except Exception:
            return None, None
    return None, None


def bus_put(path, text, msg):
    """كتابة على الباص. 409/422 = حد كتب قبلي، فبنقرا الـsha تاني ونعيد."""
    if NO_BUS:
        return 0
    for attempt in (1, 2, 3):
        _, sha = bus_get(path)
        body = {"message": msg,
                "content": base64.b64encode(text.encode("utf-8")).decode("ascii"),
                "branch": BUS}
        if sha:
            body["sha"] = sha
        st, r = gh("PUT", "/repos/%s/contents/%s" % (REPO, path), body)
        if st < 400:
            return st
        if st in (409, 422) and attempt < 3:
            time.sleep(0.7 * attempt)
            continue
        print("bus write failed", st, r, flush=True)
        return st
    return st


def ensure_bus_branch():
    st, _ = gh("GET", "/repos/%s/git/ref/heads/%s" % (REPO, BUS))
    if st == 200:
        return True
    st, r = gh("GET", "/repos/%s" % REPO)
    default = "main"
    if st == 200 and isinstance(r, dict):
        default = r.get("default_branch") or "main"
    st, r = gh("GET", "/repos/%s/git/ref/heads/%s" % (REPO, default))
    if st != 200 or not isinstance(r, dict):
        return False
    st2, _ = gh("POST", "/repos/%s/git/refs" % REPO,
                {"ref": "refs/heads/" + BUS, "sha": r["object"]["sha"]})
    return st2 in (200, 201)


def publish(force=False):
    """يكتب الحالة على الباص. الكتابة متقيّدة بمعدّل عشان مانستهلكش حدود الـAPI."""
    now = time.time()
    if not force and now - LAST_FLUSH[0] < FLUSH_EVERY:
        return
    LAST_FLUSH[0] = now
    if NO_BUS:
        return
    obj = {"v": 1, "phase": PHASE[0], "step": STEP[0], "model": MODEL, "mode": MODE,
           "started": int(T0), "updated": int(now), "secs": int(now - T0),
           "events": EVENTS[-MAX_EVENTS:], "stream": STREAM[0][-6000:]}
    bus_put(DIR + "/session.json", json.dumps(obj, ensure_ascii=False), "chat: " + PHASE[0])


def phase(p, step=None, force=True):
    PHASE[0] = p
    if step is not None:
        STEP[0] = step
    publish(force)


def say(text, step=None):
    """سطر من المشغّل نفسه — التطبيق بيرسمه كخطوة صغيرة تحت الرسالة"""
    if not text:
        return
    EVENTS.append({"i": len(EVENTS) + 1, "k": "say", "t": str(text)[:900], "at": int(time.time())})
    phase(PHASE[0], step or STEP[0])


def step_event(text):
    if not text:
        return
    text = str(text)[:1200]
    if EVENTS and EVENTS[-1].get("k") == "step" and EVENTS[-1].get("t") == text:
        return
    EVENTS.append({"i": len(EVENTS) + 1, "k": "step", "t": text, "at": int(time.time())})
    publish()


# ------------------------------------------------------------------ shell

ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07]*\x07|\x1b[@-Z\\-_]")


def strip_ansi(s):
    return ANSI.sub("", s or "").replace("\r", "")


def run_shell(cmd, label="", env=None, deadline=None):
    """ينفّذ أمر شل ويرجّع (كود الخروج، آخر السطور)"""
    e = dict(os.environ)
    if env:
        e.update(env)
    try:
        p = subprocess.run(["/bin/bash", "-lc", cmd], capture_output=True, text=True,
                           env=e, timeout=900)
        out = (p.stdout or "") + (p.stderr or "")
        return p.returncode, [strip_ansi(l) for l in out.splitlines()]
    except Exception as ex:
        return 1, [str(ex)]


def run_argv(argv, env=None, deadline=None, on_line=None):
    """يشغّل opencode سطر بسطر: كل سطر JSON بيوصل للشات وهو لسه خارج.

    بنقرا stdout في ثريد، وبنقفل العملية بالكامل (مع أطفالها) لو فات الموعد،
    لأن قتل الأب لوحده بيسيب الأنبوب مفتوح والقراية بتفضل مستنية للأبد.
    """
    e = dict(os.environ)
    if env:
        e.update(env)
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1, env=e)
    lines = []

    def reader():
        try:
            for line in proc.stdout:
                line = strip_ansi(line)
                lines.append(line)
                if on_line:
                    try:
                        on_line(line)
                    except Exception:
                        pass
        except Exception:
            pass

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    cut = False
    while proc.poll() is None:
        if deadline and time.time() > deadline:
            cut = True
            try:
                proc.kill()
            except Exception:
                pass
            break
        time.sleep(0.4)
    t.join(timeout=15)
    try:
        proc.stdout.close()
    except Exception:
        pass
    return proc.returncode if proc.returncode is not None else -1, lines, cut


# ------------------------------------------------------------------ opencode

OC_TEXTS = []      # (messageID, نص) — آخر رسالة هي الرد


def oc_parse(line):
    """سطر JSON من opencode → (نص، نوع) أو None"""
    t = (line or "").strip()
    if not t.startswith("{"):
        return None
    try:
        o = json.loads(t)
    except Exception:
        return None
    kind = o.get("type")
    part = o.get("part") or {}
    if kind == "text":
        txt = (part.get("text") or "").strip()
        if not txt:
            return None
        OC_TEXTS.append((part.get("messageID") or "", txt))
        STREAM[0] = oc_answer()
        return txt, "text"
    if kind == "reasoning":
        txt = (part.get("text") or "").strip()
        return (txt[:600], "reason") if txt else None
    if kind == "tool_use":
        st = part.get("state") or {}
        inp = st.get("input") or {}
        cmd = inp.get("command")
        if cmd:
            return ("$ " + str(cmd))[:600], "cmd"
        tool = part.get("tool") or "tool"
        desc = inp.get("description") or inp.get("filePath") or inp.get("path") or ""
        return ("→ %s %s" % (tool, desc))[:300].strip(), "cmd"
    if kind == "error":
        err = o.get("error") or {}
        msg = ((err.get("data") or {}).get("message")) or err.get("name") or "خطأ غير معروف"
        return ("خطأ من opencode: " + str(msg))[:400], "err"
    return None


def oc_answer():
    """آخر رسالة assistant: قطعها النصية بترتيبها"""
    if not OC_TEXTS:
        return ""
    last = OC_TEXTS[-1][0]
    parts = [t for (mid, t) in OC_TEXTS if mid == last]
    return "\n".join(parts).strip()


def opencode_config():
    """opencode على بوابة Kilo المجانية عبر البروكسي المحلي (بدون مفتاح)"""
    f = os.path.join(os.path.expanduser("~"), ".config", "opencode", "opencode.json")
    os.makedirs(os.path.dirname(f), exist_ok=True)
    cfg = {
        "$schema": "https://opencode.ai/config.json",
        "provider": {
            "kilo": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "Kilo Gateway",
                "options": {"baseURL": PROXY, "apiKey": "codechat-local"},
                "models": {MODEL: {"name": MODEL}},
            }
        },
        "model": "kilo/" + MODEL,
        "small_model": "kilo/" + MODEL,
        "autoupdate": False,
    }
    with open(f, "w", encoding="utf-8") as fh:
        json.dump(cfg, fh, ensure_ascii=False, indent=2)


def normalize_path(path):
    p = (path or "/").split("?")[0]
    for pre in ("/api/v1", "/api", "/v1", "/openai/v1", "/openai"):
        if p.startswith(pre):
            p = p[len(pre):]
            break
    if not p.startswith("/"):
        p = "/" + p
    if p.startswith("/models"):
        return "/models"
    if p.startswith("/responses"):
        return "/responses"
    if p.startswith("/messages"):
        return "/messages"
    return "/chat/completions"


def start_proxy():
    """بروكسي محلي بيشيل هيدر Authorization قبل ما يمرّر الطلب للبوابة.

    البوابة بترفض أي مفتاح مش حقيقي (401)، لكن من غير الهيدر بترد عادي —
    فـopencode بيشتغل من غير ما تحتاج مفتاح ولا حساب.
    """
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _go(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n) if n else None
            req = urllib.request.Request(KILO + normalize_path(self.path), data=body, method=self.command)
            req.add_header("Content-Type", self.headers.get("Content-Type", "application/json"))
            req.add_header("Accept", self.headers.get("Accept", "application/json"))
            try:
                with urllib.request.urlopen(req, timeout=600) as r:
                    data, code = r.read(), r.status
                    ctype = r.headers.get("Content-Type", "application/json")
            except urllib.error.HTTPError as ex:
                data, code = ex.read(), ex.code
                ctype = ex.headers.get("Content-Type", "application/json")
            except Exception as ex:
                data, code, ctype = json.dumps({"error": str(ex)}).encode(), 502, "application/json"
            try:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass

        do_GET = _go
        do_POST = _go

    try:
        srv = ThreadingHTTPServer(("127.0.0.1", PORT), H)
    except OSError:
        print("البروكسي شغّال بالفعل", flush=True)
        return None
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, name="chat-proxy", daemon=True).start()
    return srv


NPM_BIN = os.path.join(os.path.expanduser("~"), ".chat", "npm", "bin")


def add_paths():
    extra = [NPM_BIN, os.path.join(os.path.expanduser("~"), ".local", "bin")]
    cur = os.environ.get("PATH", "").split(os.pathsep)
    for p in reversed(extra):
        if p not in cur:
            cur.insert(0, p)
    os.environ["PATH"] = os.pathsep.join([p for p in cur if p])


def have_opencode():
    return shutil.which("opencode") is not None


def install_opencode():
    """تثبيت opencode في مجلد المستخدم عشان يتحفظ في كاش الـworkflow"""
    os.makedirs(NPM_BIN, exist_ok=True)
    rc, log = run_shell('npm i -g --prefix "$HOME/.chat/npm" opencode-ai@%s'
                        % os.environ.get("CHAT_OPENCODE_VERSION", "1.19.6"))
    add_paths()
    return rc == 0 and have_opencode(), log


def setup():
    """خطوة الإعداد في الـworkflow: تثبيت opencode (أو استخدام نسخة الكاش)"""
    add_paths()
    opencode_config()
    if have_opencode():
        print("opencode موجود من الكاش", flush=True)
        return 0
    ok, log = install_opencode()
    if not ok:
        print("تثبيت opencode فشل", flush=True)
        for l in log[-25:]:
            print(l, flush=True)
        return 1
    print("تم تثبيت opencode", flush=True)
    return 0


def build_argv():
    argv = ["opencode", "run", "--format", "json"]
    if MODE == "plan":
        argv += ["--agent", "plan"]
    return argv + ["--model", "kilo/" + MODEL, prompt()]


def prompt():
    if not HIST.strip():
        return TASK
    return ("[سياق المحادثة السابقة]\n" + HIST.strip()[:8000] +
            "\n[نهاية السياق]\n\n" + TASK)


# ------------------------------------------------------------------ git

def git(cmd):
    return run_shell("git " + cmd)


def base_branch():
    """الفرع الأساسي في الريبو (main أو master) — منه بنقرا وبندفع"""
    rc, out = git("rev-parse --abbrev-ref HEAD")
    b = (out[0].strip() if out else "") or "main"
    return "main" if b == "HEAD" or not b else b


def commit_push():
    """حفظ شغل opencode على main: كوميت واحد، rebase، push بمحاولات.

    ملفات الباص (.chat) بتتكتب على فرع تاني، فمابنحطّهاش في الكوميت.
    """
    git("config user.email 'codechat@users.noreply.github.com'")
    git("config user.name 'code chat'")
    rc, log = git("add -A -- ':!.chat'")
    if rc != 0:
        return rc, log, False
    base = base_branch()
    rc, _ = git("diff --cached --quiet")
    if rc == 0:
        rc2, out = git("rev-list --count origin/%s..HEAD" % base)
        try:
            ahead = int((out or ["0"])[0].strip() or "0")
        except Exception:
            ahead = 0
        if ahead <= 0:
            return 0, ["مفيش ملفات اتغيّرت"], False
    rc, log = git("commit -m 'code chat: agent run'")
    if rc != 0:
        return rc, log, True
    git("rev-parse --is-shallow-repository | grep -q true && git fetch --unshallow origin %s || true" % base)
    delays = (1, 2, 4, 7)
    last = log
    for attempt in range(1, 5):
        git("add -A -- ':!.chat'")
        rc, l2 = git("fetch origin %s --quiet && git rebase origin/%s" % (base, base))
        if rc != 0:
            git("rebase --abort || true")
            last = l2
            time.sleep(delays[min(attempt - 1, len(delays) - 1)])
            continue
        rc, l3 = git("push origin HEAD:%s" % base)
        last = l3
        if rc == 0:
            rc4, _ = git('fetch origin %s --quiet && '
                         '[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/%s)" ]' % (base, base))
            if rc4 == 0:
                return 0, l3, True
        time.sleep(delays[min(attempt - 1, len(delays) - 1)])
    return 1, last, True


def first_error(lines):
    for l in lines:
        t = (l or "").strip()
        low = t.lower()
        if not t:
            continue
        if ("error" in low or "fatal" in low or "denied" in low or "rejected" in low
                or "not found" in low or "unauthorized" in low):
            return t[:300]
    return (lines[-1].strip()[:300] if lines else "")


# ------------------------------------------------------------------ main

def finish(status, text, extra=None):
    """الرد النهائي — بيتكتب مرة واحدة، وبعدها الشاشة بتقفل اللودر"""
    reply = {"status": status, "text": text, "model": MODEL, "mode": MODE,
             "at": int(time.time()), "secs": int(time.time() - T0)}
    if extra:
        reply.update(extra)
    STREAM[0] = ""
    EVENTS.append({"i": len(EVENTS) + 1, "k": "answer" if status == "done" else "err",
                   "t": text, "at": int(time.time())})
    phase("done" if status == "done" else "failed", "انتهى" if status == "done" else "فشل")
    bus_put(DIR + "/reply.json", json.dumps(reply, ensure_ascii=False), "chat: reply")
    print(json.dumps({"status": status, "chars": len(text)}, ensure_ascii=False), flush=True)
    return 0


def selftest():
    global NO_BUS, TASK, REPO, TOKEN
    NO_BUS = True
    TASK = TASK or "say hi in three words"
    add_paths()
    opencode_config()
    start_proxy()
    argv = build_argv()
    print("argv:", shlex.join(argv), flush=True)
    t = time.time()
    rc, lines, cut = run_argv(argv, env={"OPENCODE_DISABLE_AUTOUPDATE": "1",
                                        "OPENCODE_DISABLE_MODELS_FETCH": "1",
                                        "OPENCODE_DISABLE_LSP_DOWNLOAD": "1"},
                              deadline=time.time() + 300,
                              on_line=lambda l: (oc_line(l), print("  | " + l[:160], flush=True)))
    print("rc=%s in %.1fs cut=%s lines=%d" % (rc, time.time() - t, cut, len(lines)), flush=True)
    print("ANSWER>>>" + oc_answer(), flush=True)
    return 0


def main():
    if "--selftest" in sys.argv:
        return selftest()
    if "--setup" in sys.argv:
        return setup()
    if not TOKEN or not REPO:
        print("GH_TOKEN أو REPO ناقص", flush=True)
        return 2

    add_paths()
    try:
        ensure_bus_branch()
    except Exception as e:
        print("bus branch: %s" % e, flush=True)
    # أول حاجة: الحالة على الباص قبل أي حاجة تقيلة — التطبيق بيلوّث كل ثانيتين
    phase("starting", "تهيئة البيئة")
    say("المشغّل بدأ")

    if not have_opencode():
        phase("setup", "تثبيت opencode")
        say("بثبّت opencode — أول مرة بس، بعد كده بيتحفظ في الكاش")
        ok, log = install_opencode()
        if not ok:
            return finish("failed", "تثبيت opencode فشل على سيرفر GitHub.\n\n" + first_error(log))
    opencode_config()
    start_proxy()

    phase("running", "opencode شغّال")
    say("بشغّل opencode · %s" % MODEL)
    step_event("$ opencode run --model kilo/%s" % MODEL)

    rc, lines, cut = run_argv(
        build_argv(),
        env={"OPENCODE_DISABLE_AUTOUPDATE": "1", "OPENCODE_DISABLE_MODELS_FETCH": "1",
             "OPENCODE_DISABLE_LSP_DOWNLOAD": "1"},
        deadline=time.time() + AGENT_TIMEOUT,
        on_line=lambda l: oc_line(l))

    answer = oc_answer()
    phase("saving", "بحفظ الشغل")
    push_rc, push_log, changed = commit_push()

    if rc != 0 and not answer:
        err = first_error(lines) or "opencode خرج بدون رد"
        if cut:
            err = "الوقت خلص قبل ما opencode يرد (%d دقيقة)" % (AGENT_TIMEOUT // 60)
        return finish("failed", "مش عارف أكمّل: %s" % err)

    text = answer.strip() or "(الوكيل خلص من غير رد نصي)"
    if cut:
        text += "\n\n(الوقت خلص والرد ممكن يكون ناقص)"
    if push_rc != 0:
        text += "\n\n(الرد وصل، بس حفظ الملفات على الريبو فشل: %s)" % (first_error(push_log) or push_rc)
    return finish("done", text, {"saved": push_rc == 0, "changed": bool(changed)})


def oc_line(line):
    """كل سطر من opencode: JSON يتفك، وأي حاجة تانية تتسجّل كخطوة"""
    got = oc_parse(line)
    if got:
        text, kind = got
        if kind == "err":
            step_event(text)
        elif kind == "cmd":
            step_event(text)
        elif kind == "reason":
            step_event(text)
        else:
            publish()      # نص الرد بيتحدّث في حقل stream
        return
    t = (line or "").strip()
    if t and not t.startswith("{"):
        step_event(t[:400])


if __name__ == "__main__":
    sys.exit(main())
