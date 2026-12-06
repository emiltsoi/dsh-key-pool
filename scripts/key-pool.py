#!/usr/bin/env python3
"""key-pool.py — durable round-robin selector for dsh's pooled key slots.

WHY THIS EXISTS
    dsh execs a FRESH Node process per invocation. A router that keeps its
    cursor in memory restarts at slot 1 on every dispatch, looking implemented
    while doing nothing. So the cursor lives on disk, and every mutation happens
    under an exclusive flock() because concurrent dispatches are normal.

WHAT IT NEVER DOES
    It never emits a key value, prefix, or length. Only slot NAMES leave this
    process. The shell runner still greps the credential file itself.

SLOT NAMES ARE NOT HARDCODED
    Explicit ordered list wins:   --slots NAME1,NAME2   (or $DSH_KEY_POOL_SLOTS)
    Otherwise slots are DISCOVERED: every key in the credential file whose name
                                  starts with --prefix (or $DSH_KEY_POOL_SLOT_PREFIX,
                                  default "KEY_POOL_API_KEY_"), in file order.
    Nothing assumes a fixed numeric family, so keys minted under any other prefix
    (e.g. KEY_POOL_API_KEY_1..5) rotate with zero code change.

SUBCOMMANDS
    pick         --env-file PATH      -> chosen slot NAME on stdout, exit 0
                                         exit 4 if no slot is usable
    cooldown     --slot NAME --reason RATE|AUTH|CREDIT|PROVIDER
    note-failure --slot NAME --exit-code N --stderr-file PATH
                                         classify + cool/record in one locked op
    status       [--env-file PATH] [--json]

CLASSIFICATION (order matters: provider evidence WINS over our own aborts)
    0                     -> NONE
    auth evidence         -> AUTH      (cooldown 3600s)
    credit evidence       -> CREDIT    (cooldown 900s)
    429 / rate evidence   -> RATE      (cooldown 60s)
    5xx / gateway evidence-> PROVIDER  (cooldown 120s)
    124|130|137|143       -> ABORT     (NO cooldown; failure memory only)
    anything else         -> NONE

    A 124 whose stderr says 429 is a RATE limit, not an abort: the provider
    evidence is tested first.  An ABORT is OUR side stopping the work and says
    nothing about the credential, so it must never cool a key — but it IS
    recorded on the slot (abort_count / last_abort_*) so a slot that keeps
    hitting the wall is visible in the state file instead of being re-tried
    forever at 1-in-N.

STATE FILE  (default $DSH_HOME/key-pool-state.json, i.e. ~/.dsh/...;
             override with --state or $KEY_POOL_STATE — used by tests)
    {
      "version": 1,
      "seq": 6,                        # monotonic pick counter (ordering truth)
      "last_picked": "KEY_POOL_API_KEY_3",
      "updated_at": 1762000000,
      "slots": {
        "KEY_POOL_API_KEY_1": {
          "last_seq": 4,               # last pick ordinal; 0 = never picked
          "last_picked_at": 1761999000,
          "disabled_until": 0,         # epoch seconds; 0/absent = usable
          "last_reason": null,
          "disabled_set_at": 0,
          "failure_count": 2,          # every classified failure, all classes
          "last_failure_at": 1761999000,
          "last_failure_reason": "RATE",
          "last_failure_exit": 124,
          "abort_count": 1,            # ABORT only; survives cooldown windows
          "last_abort_at": 1761999000,
          "last_abort_exit": 124
        }, ...
      }
    }

SELECTION RULE
    eligible = slot exists in the credential file AND is non-empty AND
               disabled_until <= now
    pick     = eligible slot with the LOWEST last_seq (ties -> first in the
               resolved order)
    all cooled = pick the slot with the EARLIEST disabled_until and warn loudly

    last_seq (not wall-clock) is the ordering key: two picks in the same second
    would tie on a timestamp and break round-robin under load.

Stdlib only.
"""

import argparse
import contextlib
import errno
import json
import os
import re
import sys
import tempfile
import time

if os.name == "nt":
    import msvcrt
else:
    import fcntl

DEFAULT_PREFIX = "KEY_POOL_API_KEY_"
NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Cooldown TTLs, seconds. Keys are the reason tokens the runner passes.
# ABORT is deliberately absent: our own abort never cools a credential.
TTL = {"RATE": 60, "CREDIT": 900, "AUTH": 3600, "PROVIDER": 120}

# Exit codes that mean OUR side stopped the work. They are classified ABORT
# only when no provider evidence is present; provider evidence is tested first.
ABORT_EXITS = {124, 130, 137, 143}

AUTH_PAT = re.compile(
    r"MISSING_CREDENTIAL"
    r"|\b401\b|\b403\b"
    r"|authentication_error|unauthorized|invalid[_ -]?api[_ -]?key"
    r"|invalid_token|forbidden|no credential",
    re.I,
)
# NB: deliberately NOT a bare "credit" — dsh's own MISSING_CREDENTIAL text
# contains "credential", which a loose /credit/ would misread as a billing stop.
CREDIT_PAT = re.compile(
    r"insufficient[ _-]?quota|insufficient[ _-]?credit|out of credit"
    r"|credit balance|no credits?\b|billing|payment required|\b402\b"
    r"|quota exceeded|exceeded your quota",
    re.I,
)
RATE_PAT = re.compile(
    r"\b429\b|too many requests|rate[ _-]?limit|ratelimit|slow down|throttl",
    re.I,
)
# 5xx is the provider refusing/failing the request, not us aborting it.
# \b5\d{2}\b cannot match inside 1500 or 5000 because both edges are digits.
PROVIDER_PAT = re.compile(
    r"\b5\d{2}\b"
    r"|internal[ _-]?server[ _-]?error|bad[ _-]?gateway"
    r"|service[ _-]?unavailable|gateway[ _-]?time[ _-]?out"
    r"|server[ _-]?error|\boverloaded\b|upstream[ _-]?(?:error|failure)",
    re.I,
)


# ── paths ────────────────────────────────────────────────────────────────────
def state_path(args):
    if getattr(args, "state", None):
        return os.path.abspath(os.path.expanduser(args.state))
    env = os.environ.get("KEY_POOL_STATE")
    if env:
        return os.path.abspath(os.path.expanduser(env))
    home = os.environ.get("DSH_HOME") or os.path.join(os.path.expanduser("~"), ".dsh")
    return os.path.join(os.path.abspath(os.path.expanduser(home)), "key-pool-state.json")


def env_path(args):
    for cand in (getattr(args, "env_file", None), os.environ.get("KEY_POOL_ENV")):
        if cand:
            return os.path.abspath(os.path.expanduser(cand))
    return None


# ── state ────────────────────────────────────────────────────────────────────
def blank_state():
    return {"version": 1, "seq": 0, "last_picked": None, "updated_at": 0, "slots": {}}


def _slot_entry(st, name):
    slots = st.setdefault("slots", {})
    entry = slots.get(name)
    if not isinstance(entry, dict):
        entry = {}
        slots[name] = entry
    entry.setdefault("last_seq", 0)
    entry.setdefault("last_picked_at", 0)
    entry.setdefault("disabled_until", 0)
    entry.setdefault("last_reason", None)
    entry.setdefault("disabled_set_at", 0)
    entry.setdefault("failure_count", 0)
    entry.setdefault("last_failure_at", 0)
    entry.setdefault("last_failure_reason", None)
    entry.setdefault("last_failure_exit", 0)
    entry.setdefault("abort_count", 0)
    entry.setdefault("last_abort_at", 0)
    entry.setdefault("last_abort_exit", 0)
    for field in ("last_seq", "last_picked_at", "disabled_until", "disabled_set_at",
                  "failure_count", "last_failure_at", "last_failure_exit",
                  "abort_count", "last_abort_at", "last_abort_exit"):
        try:
            entry[field] = int(entry[field] or 0)
        except (TypeError, ValueError):
            entry[field] = 0
    return entry


def load_state(path):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = fh.read()
    except FileNotFoundError:
        return blank_state()
    except OSError as exc:
        print("key-pool: WARNING cannot read state %s: %s — starting empty"
              % (path, exc.strerror), file=sys.stderr)
        return blank_state()
    try:
        st = json.loads(raw)
        if not isinstance(st, dict):
            raise ValueError("top level is not an object")
    except ValueError as exc:
        # Never silently reset: say exactly what happened, keep the evidence.
        aside = "%s.corrupt-%d" % (path, int(time.time()))
        try:
            os.replace(path, aside)
            note = "moved aside to %s" % aside
        except OSError:
            note = "could not move it aside"
        print("key-pool: WARNING state %s was not valid JSON (%s) — %s; starting empty"
              % (path, exc, note), file=sys.stderr)
        return blank_state()
    st.setdefault("version", 1)
    st.setdefault("seq", 0)
    st.setdefault("last_picked", None)
    st.setdefault("updated_at", 0)
    if not isinstance(st.get("slots"), dict):
        st["slots"] = {}
    try:
        st["seq"] = int(st["seq"] or 0)
    except (TypeError, ValueError):
        st["seq"] = 0
    return st


def save_state(path, st):
    """Atomic replace: readers never see a half-written file."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    st["updated_at"] = int(time.time())
    fd, tmp = tempfile.mkstemp(prefix=".key-pool-", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(st, fh, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise
    # Durability of the rename itself (best effort; some filesystems refuse).
    with contextlib.suppress(OSError):
        dfd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)


def _lock_fd(fd, exclusive):
    if os.name != "nt":
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        return
    if os.fstat(fd).st_size == 0:
        os.write(fd, b"\0")
    while True:
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise
            time.sleep(0.05)


def _unlock_fd(fd):
    if os.name != "nt":
        fcntl.flock(fd, fcntl.LOCK_UN)
        return
    os.lseek(fd, 0, os.SEEK_SET)
    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)


@contextlib.contextmanager
def locked(path, exclusive=True):
    """Cross-process lock on a SEPARATE lock file.

    Locking the state file itself would be a bug: save_state() replaces it via
    rename, so the next waiter would hold a lock on an unlinked inode and the
    mutual exclusion would evaporate. The .lock path is never replaced. Windows
    has no shared byte-range mode here, so shared access degrades to exclusive.
    """
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    lock_path = path + ".lock"
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        _lock_fd(fd, exclusive)
        yield
    finally:
        with contextlib.suppress(OSError):
            _unlock_fd(fd)
        os.close(fd)


# ── credential-file reading (names + emptiness only; values never leave) ─────
def read_env(path):
    """-> (ordered_names, present) where present[name] = True if non-empty."""
    ordered = []
    present = {}
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.rstrip("\n").rstrip("\r").strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            if key.startswith("export "):
                key = key[len("export "):].strip()
            if not key or not NAME_RE.match(key):
                continue
            if key not in present:
                ordered.append(key)
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            # A later duplicate only wins when it is non-empty.
            present[key] = bool(value) or present.get(key, False)
    return ordered, present


def resolve_names(args, ordered, present):
    """-> (names_in_rotation_order, how_they_were_chosen)."""
    spec = getattr(args, "slots", None)
    if spec is None:
        spec = os.environ.get("DSH_KEY_POOL_SLOTS")
    if spec:
        names = []
        for part in spec.split(","):
            part = part.strip()
            if part and part not in names:
                names.append(part)
        return names, "explicit slot list (DSH_KEY_POOL_SLOTS)"
    prefix = (getattr(args, "prefix", None)
              or os.environ.get("DSH_KEY_POOL_SLOT_PREFIX")
              or DEFAULT_PREFIX)
    return [name for name in ordered if name.startswith(prefix)], "prefix '%s'" % prefix


def _iso(epoch):
    if not epoch:
        return "-"
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(epoch)))


def _fail_no_slots(path, names, present, how):
    print("key-pool: NO USABLE POOLED KEY SLOT in the resolved credential file.", file=sys.stderr)
    print("           file: %s" % path, file=sys.stderr)
    print("           slot set: %s" % how, file=sys.stderr)
    if not names:
        print("           no slot names matched at all", file=sys.stderr)
    for name in names:
        state = "absent" if name not in present else ("empty" if not present[name] else "set")
        print("             %-28s %s" % (name, state), file=sys.stderr)
    print("           Fix: mint dsh-owned keys into that file, or name them explicitly", file=sys.stderr)
    print("                with DSH_KEY_POOL_SLOTS=\"NAME1,NAME2,...\".", file=sys.stderr)
    print("           Refusing to fall back to another profile.", file=sys.stderr)
    sys.exit(4)


# ── commands ─────────────────────────────────────────────────────────────────
def cmd_pick(args):
    path = env_path(args)
    if not path:
        print("key-pool: pick needs --env-file (or KEY_POOL_ENV) to know which slots exist.",
              file=sys.stderr)
        sys.exit(4)
    try:
        ordered, present = read_env(path)
    except OSError as exc:
        print("key-pool: cannot read %s: %s" % (path, exc.strerror), file=sys.stderr)
        sys.exit(4)

    names, how = resolve_names(args, ordered, present)
    index = {name: i for i, name in enumerate(names)}
    usable = [n for n in names if present.get(n)]
    if not usable:
        _fail_no_slots(path, names, present, how)

    def order_key(name):
        return index.get(name, 10 ** 6)

    spath = state_path(args)
    with locked(spath, exclusive=True):
        st = load_state(spath)
        now = time.time()

        def disabled_until(name):
            return float(_slot_entry(st, name)["disabled_until"] or 0)

        eligible = [n for n in usable if disabled_until(n) <= now]
        if eligible:
            chosen = min(
                eligible,
                key=lambda n: (_slot_entry(st, n)["last_seq"] or 0, order_key(n)),
            )
        else:
            # Every usable slot is cooling. A cooled key may have recovered
            # early, so still attempt — but say so, loudly, on one line.
            chosen = min(usable, key=lambda n: (disabled_until(n), order_key(n)))
            print(
                "key-pool: WARNING all %d pooled slots are cooled — attempting '%s' anyway "
                "(earliest recovery %s)" % (len(usable), chosen, _iso(disabled_until(chosen))),
                file=sys.stderr,
            )

        st["seq"] = int(st.get("seq") or 0) + 1
        entry = _slot_entry(st, chosen)
        entry["last_seq"] = st["seq"]
        entry["last_picked_at"] = int(now)
        st["last_picked"] = chosen
        save_state(spath, st)

    print(chosen)
    return 0


def _record_failure(spath, slot, reason, exit_code=0, quiet=False):
    """Record one classified failure; cool the slot only for provider reasons.

    ABORT gets failure memory but NO disabled_until: a wall-kill says the task
    outlived the budget, not that the credential is bad. Keeping abort_count on
    the slot makes a repeatedly-aborted slot visible in the state file.
    """
    if not NAME_RE.match(slot or ""):
        print("key-pool: refusing to record malformed slot name '%s'" % slot, file=sys.stderr)
        sys.exit(2)
    if reason not in TTL and reason != "ABORT":
        print("key-pool: unknown reason '%s' (want RATE|CREDIT|AUTH|PROVIDER|ABORT)"
              % reason, file=sys.stderr)
        sys.exit(2)
    now = int(time.time())
    with locked(spath, exclusive=True):
        st = load_state(spath)
        entry = _slot_entry(st, slot)
        entry["failure_count"] = int(entry["failure_count"] or 0) + 1
        entry["last_failure_at"] = now
        entry["last_failure_reason"] = reason
        entry["last_failure_exit"] = int(exit_code or 0)
        if reason == "ABORT":
            entry["abort_count"] = int(entry["abort_count"] or 0) + 1
            entry["last_abort_at"] = now
            entry["last_abort_exit"] = int(exit_code or 0)
            final = 0
            count = entry["abort_count"]
        else:
            ttl = TTL[reason]
            until = now + ttl
            # Never shorten an existing cooldown.
            entry["disabled_until"] = max(int(entry["disabled_until"] or 0), until)
            entry["last_reason"] = reason
            entry["disabled_set_at"] = now
            final = entry["disabled_until"]
            count = 0
        save_state(spath, st)
    if not quiet:
        if reason == "ABORT":
            print("key-pool: exit %s classified ABORT on %s — abort #%d recorded, "
                  "no cooldown (our side stopped the work)"
                  % (exit_code, slot, count), file=sys.stderr)
        else:
            print("key-pool: cooled %s reason=%s ttl=%ds until=%s"
                  % (slot, reason, TTL[reason], _iso(final)))
    return 0


def _apply_cooldown(spath, slot, reason, quiet=False):
    return _record_failure(spath, slot, reason, 0, quiet=quiet)


def cmd_cooldown(args):
    return _apply_cooldown(state_path(args), args.slot, args.reason.upper())


def classify(exit_code, text):
    """-> RATE | CREDIT | AUTH | PROVIDER | ABORT | NONE.

    Provider evidence is tested BEFORE the abort exits. A wall-kill whose
    stderr says 429 is a rate limit and must cool the slot; only an abort with
    no provider signature is our own ABORT. Conservative on everything else.
    """
    if exit_code == 0:
        return "NONE"
    if AUTH_PAT.search(text):
        return "AUTH"
    if CREDIT_PAT.search(text):
        return "CREDIT"
    if RATE_PAT.search(text):
        return "RATE"
    if PROVIDER_PAT.search(text):
        return "PROVIDER"
    if exit_code in ABORT_EXITS:
        return "ABORT"
    return "NONE"


def cmd_note_failure(args):
    text = ""
    if args.stderr_file:
        try:
            with open(args.stderr_file, "r", encoding="utf-8", errors="replace") as fh:
                text = fh.read()[-65536:]
        except OSError as exc:
            print("key-pool: cannot read stderr file %s: %s — no record"
                  % (args.stderr_file, exc.strerror), file=sys.stderr)
            return 0
    reason = classify(int(args.exit_code), text)
    if reason == "NONE":
        print("key-pool: exit %s unclassified — no cooldown on %s"
              % (args.exit_code, args.slot), file=sys.stderr)
        return 0
    return _record_failure(state_path(args), args.slot, reason, int(args.exit_code))


def cmd_status(args):
    spath = state_path(args)
    present = None
    names = []
    how = "state file only"
    epath = env_path(args)
    if epath:
        try:
            ordered, present = read_env(epath)
            names, how = resolve_names(args, ordered, present)
        except OSError as exc:
            print("key-pool: cannot read %s: %s" % (epath, exc.strerror), file=sys.stderr)

    if not os.path.exists(spath):
        print("state: %s (absent — no pick has run yet)" % spath)
        with locked(spath, exclusive=False):
            st = blank_state()
    else:
        with locked(spath, exclusive=False):
            st = load_state(spath)
        print("state: %s (seq=%s last_picked=%s updated=%s)"
              % (spath, st["seq"], st["last_picked"] or "-", _iso(st["updated_at"])))

    if present is not None:
        print("slots: %d resolved from %s via %s" % (len(names), epath, how))
    for name in sorted(st.get("slots", {})):
        if name not in names:
            names.append(name)

    now = time.time()
    rows = []
    for name in names:
        entry = _slot_entry(st, name)
        du = int(entry["disabled_until"] or 0)
        remaining = max(0, du - int(now)) if du > now else 0
        env_state = "-"
        if present is not None:
            env_state = "set" if present.get(name) else ("empty" if name in present else "absent")
        rows.append(
            {
                "slot": name,
                "env": env_state,
                "last_seq": entry["last_seq"],
                "last_picked_at": entry["last_picked_at"],
                "cooldown_remaining_s": remaining,
                "cooldown_until": du or 0,
                "last_reason": entry["last_reason"],
                "failure_count": entry["failure_count"],
                "last_failure_at": entry["last_failure_at"],
                "last_failure_reason": entry["last_failure_reason"],
                "last_failure_exit": entry["last_failure_exit"],
                "abort_count": entry["abort_count"],
                "last_abort_at": entry["last_abort_at"],
                "last_abort_exit": entry["last_abort_exit"],
            }
        )

    if args.json:
        print(json.dumps({"state_path": spath, "seq": st["seq"],
                          "last_picked": st["last_picked"], "slots": rows}, indent=2))
        return 0

    print("%-28s %-7s %-6s %-21s %-7s %s"
          % ("SLOT", "ENV", "SEQ", "LAST_PICKED", "ABORTS", "COOLDOWN"))
    for row in rows:
        cd = "-"
        if row["cooldown_remaining_s"]:
            cd = "%ds left (%s, %s)" % (
                row["cooldown_remaining_s"], row["last_reason"], _iso(row["cooldown_until"]))
        print("%-28s %-7s %-6s %-21s %-7s %s"
              % (row["slot"], row["env"], row["last_seq"] or "-",
                 _iso(row["last_picked_at"]), row["abort_count"], cd))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="key-pool.py",
        description="durable round-robin selector for dsh's pooled key slots")
    parser.add_argument("--state", help="state file (default $DSH_HOME/key-pool-state.json)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_pick = sub.add_parser("pick", help="choose the next slot NAME")
    p_pick.add_argument("--env-file")
    p_pick.add_argument("--state")
    p_pick.add_argument("--slots", help="explicit ordered list NAME1,NAME2,...")
    p_pick.add_argument("--prefix", help="discovery prefix (default KEY_POOL_API_KEY_)")
    p_pick.set_defaults(func=cmd_pick)

    p_cool = sub.add_parser("cooldown", help="cool a slot after a failure")
    p_cool.add_argument("--slot", required=True)
    p_cool.add_argument("--reason", required=True,
                        choices=["RATE", "CREDIT", "AUTH", "PROVIDER",
                                 "rate", "credit", "auth", "provider"])
    p_cool.add_argument("--state")
    p_cool.set_defaults(func=cmd_cooldown)

    p_nf = sub.add_parser("note-failure", help="classify a failure and cool if warranted")
    p_nf.add_argument("--slot", required=True)
    p_nf.add_argument("--exit-code", required=True)
    p_nf.add_argument("--stderr-file")
    p_nf.add_argument("--state")
    p_nf.set_defaults(func=cmd_note_failure)

    p_st = sub.add_parser("status", help="dump slots and cooldowns (names only)")
    p_st.add_argument("--env-file")
    p_st.add_argument("--state")
    p_st.add_argument("--slots")
    p_st.add_argument("--prefix")
    p_st.add_argument("--json", action="store_true")
    p_st.set_defaults(func=cmd_status)

    args = parser.parse_args(argv)
    return args.func(args) or 0


if __name__ == "__main__":
    sys.exit(main())
