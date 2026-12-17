#!/usr/bin/env python3
"""Smoke-test an installed retp wheel: import it and exercise the compiled code.

    python scripts/wheel-smoke.py

Run it from outside the source tree, in a clean virtual environment that holds
only the wheel and its dependencies, so that the installed module is the one
imported (python.yml does exactly that).

Importing is not a test: a module that imports can still be unable to do its
work. So this script calls into the compiled extension (`retp._core`) and checks
what comes back. It needs no server and no external file.

What the bridge exposes without a server is its connection layer, so that is what
is exercised:

  * the exception tree, as the compiled classes declare it;
  * the refusals `retp.connect` makes before any socket is opened (an HTTP URL
    without `rest=True`, zero requests in flight, a token that is not a bearer
    token, a login without its password), each raised by the Rust code as the
    exception of its kind, and a refused token never echoed in the message;
  * a REST session, which opens nothing: what REST does not do (notifications)
    and what a read-only session does not do (writing) are refused by name;
    a writing one refuses what the bridge cannot convert (a customData value,
    an empty island) and takes a renewed token;
  * `retp.uri`, the canonical URI of an object;
  * `retp.plan_push`, which needs no session: its refusals before any package
    is planned (a package that is not there, an island of no object);
  * one session called from two threads: the second is refused by name
    (`SessionBusy`) while the first request is out, against a loopback server
    that never answers;
  * one real connection attempt, to a loopback port nothing listens on, which
    must fail with an exception of the retp tree (the native WebSocket
    transport and the error mapping run).

The hand-written type stubs (`retp/*.pyi`, `py.typed`) are checked against the
installed module: every public name of `retp._core` is declared in `_core.pyi`, every
class and function the stub declares exists, the keywords of each function are the ones
the module accepts (keyword-only where it says so), and the `__all__` of the other stubs
equal the modules'. The checker is first run on stubs made to be wrong, so that it is
shown able to fail.

What it does not exercise, because the bridge offers it only over a session:
reading and writing objects and arrays (and so the HDF5 backend the wheel carries).
"""

import ast
import inspect
import os
import socket
import sys
import threading
import types

import retp

failures = []


def check(ok: bool, what: str) -> None:
    print(("ok    " if ok else "FAIL  ") + what)
    if not ok:
        failures.append(what)


def raised(call, *exceptions):
    """The exception `call` raises if it is one of `exceptions`, else None."""
    try:
        call()
    except exceptions as err:
        return err
    except BaseException as err:  # another class: reported by the caller as a miss
        print(f"      unexpected {type(err).__name__}: {err}")
        return None
    print("      no exception raised")
    return None



# --- The type stubs -------------------------------------------------------------------


def _is_typed_dict(node):
    return any(isinstance(base, ast.Name) and base.id == "TypedDict" for base in node.bases)


def _exception_classes(classes):
    """The classes of the stub that derive, however far, from `Exception`."""
    known = {"Exception"}
    changed = True
    while changed:
        changed = False
        for name, node in classes.items():
            if name not in known and any(isinstance(b, ast.Name) and b.id in known for b in node.bases):
                known.add(name)
                changed = True
    known.discard("Exception")
    return known


def _is_property(fn):
    return any(isinstance(d, ast.Name) and d.id == "property" for d in fn.decorator_list)


def _stub_parameters(fn):
    """`{name: "positional" | "keyword"}` of a stub function, without self."""
    out = {}
    for arg in fn.args.posonlyargs + fn.args.args:
        out[arg.arg] = "positional"
    for arg in fn.args.kwonlyargs:
        out[arg.arg] = "keyword"
    out.pop("self", None)
    out.pop("cls", None)
    return out


def _module_parameters(obj):
    """The same, read from the object itself; None when Python cannot tell."""
    try:
        signature = inspect.signature(obj)
    except (ValueError, TypeError):
        return None
    out = {}
    for param in signature.parameters.values():
        if param.kind in (param.POSITIONAL_ONLY, param.POSITIONAL_OR_KEYWORD):
            out[param.name] = "positional"
        elif param.kind is param.KEYWORD_ONLY:
            out[param.name] = "keyword"
    out.pop("self", None)
    out.pop("cls", None)
    return out


def check_core_stub(source, module):
    """What is wrong between a stub's text and a module: `(problems, signatures_checked)`."""
    problems = []
    checked = 0
    tree = ast.parse(source)
    classes = {n.name: n for n in tree.body if isinstance(n, ast.ClassDef)}
    exceptions = _exception_classes(classes)
    declared = set()

    def compare(fn, obj, label):
        nonlocal checked
        wanted = _stub_parameters(fn)
        actual = _module_parameters(obj)
        if actual is None:
            return
        checked += 1
        if wanted != actual:
            problems.append(f"{label}: the stub says {wanted}, the module accepts {actual}")

    for node in tree.body:
        if isinstance(node, ast.ClassDef) and not _is_typed_dict(node):
            declared.add(node.name)
            cls = getattr(module, node.name, None)
            if cls is None:
                problems.append(f"class {node.name} is in the stub and not in the module")
                continue
            if node.name in exceptions:
                continue
            members = set()
            for item in node.body:
                if not isinstance(item, ast.FunctionDef):
                    continue
                members.add(item.name)
                if not hasattr(cls, item.name):
                    problems.append(f"{node.name}.{item.name} is in the stub and not in the module")
                elif not item.name.startswith("_") and not _is_property(item):
                    compare(item, getattr(cls, item.name), f"{node.name}.{item.name}")
            for name in dir(cls):
                if not name.startswith("_") and name not in members:
                    problems.append(f"{node.name}.{name} is in the module and not in the stub")
        elif isinstance(node, ast.FunctionDef):
            declared.add(node.name)
            if not hasattr(module, node.name):
                problems.append(f"function {node.name} is in the stub and not in the module")
            else:
                compare(node, getattr(module, node.name), node.name)
    for name in dir(module):
        if not name.startswith("_") and name not in declared:
            problems.append(f"{name} is in the module and not in the stub")
    return problems, checked


def stub_all(source):
    """The list `__all__` of a stub, or None."""
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets):
            return ast.literal_eval(node.value)
    return None


# The checker is shown to fail before it is trusted: a module, and stubs that are wrong in
# one way each.
_fake = types.ModuleType("fake")
exec(
    "class Thing:\n"
    "    def go(self, a, *, b=1):\n"
    "        pass\n"
    "def f(x):\n"
    "    pass\n"
    "def g():\n"
    "    pass\n",
    _fake.__dict__,
)
_right = (
    "class Thing:\n    def go(self, a, *, b=1): ...\n"
    "def f(x): ...\n"
    "def g(): ...\n"
)
_wrong = {
    "a function of the stub missing from the module": _right + "def missing(): ...\n",
    "a keyword the module does not accept": _right.replace("def f(x)", "def f(x, *, y=1)"),
    "a keyword-only parameter given as positional": _right.replace("a, *, b=1", "a, b=1"),
    "a method of the stub missing from the module": _right.replace("def go(self, a, *, b=1): ...", "def go(self, a, *, b=1): ...\n    def run(self): ..."),
    "a public name of the module missing from the stub": _right.replace("def g(): ...\n", ""),
}
_problems, _checked = check_core_stub(_right, _fake)
check(_problems == [] and _checked == 3, f"the stub checker accepts a right stub ({_problems})")
for _what, _stub in _wrong.items():
    check(check_core_stub(_stub, _fake)[0] != [], f"the stub checker catches {_what}")

# The real stubs, against the installed package.
_package = os.path.dirname(retp.__file__)
check(os.path.exists(os.path.join(_package, "py.typed")), "the package ships py.typed")


def _stub_text(name):
    with open(os.path.join(_package, name), encoding="utf-8") as handle:
        return handle.read()


try:
    _core_stub = _stub_text("_core.pyi")
except OSError as err:
    check(False, f"_core.pyi ships with the package ({err})")
else:
    _problems, _checked = check_core_stub(_core_stub, retp._core)
    for _problem in _problems:
        print("      " + _problem)
    check(_problems == [], "_core.pyi and retp._core declare the same names and keywords")
    check(_checked > 0, f"the keywords of {_checked} callable(s) were compared with the module's")

for _name, _module in (("__init__.pyi", retp), ("errors.pyi", retp.errors), ("session.pyi", retp.session)):
    try:
        _declared = stub_all(_stub_text(_name))
    except OSError as err:
        check(False, f"{_name} ships with the package ({err})")
        continue
    check(
        _declared is not None and sorted(_declared) == sorted(_module.__all__),
        f"{_name} has the __all__ of the module it describes",
    )

# The names the package promises.
for name in retp.__all__:
    check(hasattr(retp, name), f"retp.{name} exists")

# The tree of the exceptions, from the base down (retp/errors.py).
for name in (
    "Unsupported",
    "SessionRefused",
    "AuthorizationNeeded",
    "ConnectionLost",
    "NotSent",
    "ServerError",
    "TimedOut",
    "AnswerRefused",
    "LocalError",
    "Incomplete",
    "PushIncomplete",
):
    check(issubclass(getattr(retp, name), retp.RetpError), f"{name} is a RetpError")
check(issubclass(retp.OutcomeUnknown, retp.ConnectionLost), "OutcomeUnknown is a ConnectionLost")
check(issubclass(retp.SessionBusy, retp.NotSent), "SessionBusy is a NotSent")
check(issubclass(retp.PushIncomplete, retp.Incomplete), "PushIncomplete is an Incomplete")
check(hasattr(retp, "Subscription") and hasattr(retp.session, "Subscription"), "Subscription is exported")
check(issubclass(retp.RetpError, Exception), "RetpError is an Exception")

# Refusals made by the Rust code before anything is sent.
REST_URL = "https://etp.example.org/api/reservoir-ddms/v2"
err = raised(lambda: retp.connect(REST_URL), ValueError)
check(err is not None and "rest=True" in str(err), "an HTTP URL without rest=True is refused (ValueError)")

err = raised(lambda: retp.connect("wss://etp.example.org/", user="someone"), ValueError)
check(err is not None and "password" in str(err), "a login without its password is refused (ValueError)")

err = raised(lambda: retp.connect("wss://etp.example.org/", at_once=0), ValueError)
check(err is not None and "at_once" in str(err), "at_once=0 is refused (ValueError)")

err = raised(lambda: retp.connect("wss://etp.example.org/", token="Bearer s3cret value"), ValueError)
check(err is not None and "s3cret" not in str(err), "a bad token is refused without being echoed (ValueError)")

# A URL that carries credentials is refused by name, without repeating them.
err = raised(lambda: retp.connect("wss://someone:pa55word@etp.example.org/"), ValueError)
check(err is not None and "pa55word" not in str(err), "a URL with credentials is refused without echoing them (ValueError)")

# `format=` and the deprecated `json=` together are refused; a path-like is accepted as a path.
import pathlib
err = raised(lambda: retp.plan_push("in.epc", "demo", format="json", json=True), ValueError)
check(err is not None and "format" in str(err), "format= together with json= is refused (ValueError)")
err = raised(lambda: retp.plan_push(pathlib.Path("no-such-package.epc"), "demo"), retp.LocalError)
check(err is not None and "no-such-package.epc" in str(err), "plan_push takes a path-like (LocalError for a missing package)")

# Wave 3: refusals made before any socket is opened.
err = raised(lambda: retp.connect("wss://etp.example.org/", headers={"bad name": "v"}), ValueError)
check(err is not None, "a malformed header name is refused (ValueError)")

err = raised(lambda: retp.connect("wss://etp.example.org/", server="somewhere"), ValueError)
check(err is not None and "server" in str(err), "a URL together with a server name is refused (ValueError)")

err = raised(lambda: retp.connect(), ValueError)
check(err is not None and "server" in str(err), "neither a URL nor a server name is refused (ValueError)")

err = raised(lambda: retp.connect("wss://etp.example.org/", confirm="x"), ValueError)
check(err is not None and "confirm" in str(err), "confirm without server is refused (ValueError)")

err = raised(lambda: retp.connect("wss://etp.example.org/", token="t", token_source=lambda ask: "t"), ValueError)
check(err is not None and "token source" in str(err), "a token and a token source together are refused (ValueError)")

err = raised(lambda: retp.probe(REST_URL), ValueError)
check(err is not None and "WebSocket" in str(err), "a probe of an HTTP URL is refused (ValueError)")

# A REST session opens nothing; what it cannot do is refused by name.
try:
    session = retp.connect(REST_URL, rest=True)
except BaseException as err:
    check(False, f"a REST session did not open: {type(err).__name__}: {err}")
else:
    check(isinstance(session, retp.Session), "a REST session opens without a network")
    err = raised(lambda: session.subscribe("eml:///"), retp.Unsupported)
    check(err is not None, "a REST session refuses notifications (Unsupported)")
    err = raised(lambda: session.put_dataspaces(["demo"]), retp.Unsupported)
    check(err is not None and "writing=True" in str(err), "a read-only session refuses to write (Unsupported)")
    err = raised(lambda: session.start_transaction(["demo"]), retp.Unsupported)
    check(err is not None, "a read-only session opens no transaction (Unsupported)")
    session.close()

# A writing REST session still opens nothing: the conversions of the bridge run,
# and refuse, before any request leaves; a renewed token is taken as it is.
try:
    session = retp.connect(REST_URL, token="t0", rest=True, writing=True)
except BaseException as err:
    check(False, f"a writing REST session did not open: {type(err).__name__}: {err}")
else:
    err = raised(lambda: session.put_dataspaces(["demo"], custom_data={"owners": 3}), ValueError)
    check(err is not None and "list of strings" in str(err), "a customData value of another kind is refused (ValueError)")
    err = raised(lambda: session.push_epc("in.epc", "demo", objects_per_island=0), ValueError)
    check(err is not None and "objects" in str(err), "an island of no object is refused (ValueError)")
    err = raised(lambda: session.push_epc("in.epc", "demo", split="sideways"), ValueError)
    check(err is not None and "halve" in str(err), "a split of another word is refused (ValueError)")
    err = raised(lambda: session.push_epc("in.epc", "demo", reconnect=1, reconnect_pause=-1.0), ValueError)
    check(err is not None and "pause" in str(err), "a negative reconnect pause is refused (ValueError)")
    err = raised(lambda: session.push_epc("in.epc", "demo", resume_session=True), ValueError)
    check(err is not None and "reconnect" in str(err), "resume_session without reconnect is refused (ValueError)")
    err = raised(lambda: session.push_epc("in.epc", "demo", journal=""), ValueError)
    check(err is not None and "journal" in str(err), "a journal that names no file is refused (ValueError)")
    check(session.reauthorize("t1") is None, "a REST session takes a renewed token")
    err = raised(lambda: session.reauthorize("s3cret token"), ValueError)
    check(err is not None and "s3cret" not in str(err), "a bad renewed token is refused without being echoed (ValueError)")
    session.close()

# The canonical URI of an object (ETP v1.2 section 25.3.7), typed here as the
# specification spells it: a quote written twice (section 25.3.10), the uuid in
# lower case.
check(
    retp.uri("carl's", "resqml20.obj_HorizonInterpretation", "421A7A05-033A-450D-BCEF-051352023578")
    == "eml:///dataspace('carl''s')/resqml20.obj_HorizonInterpretation(421a7a05-033a-450d-bcef-051352023578)",
    "retp.uri spells the canonical URI",
)
err = raised(lambda: retp.uri("demo", "resqml20.obj_HorizonInterpretation", "not-a-uuid"), ValueError)
check(err is not None, "retp.uri refuses what is not a uuid (ValueError)")

# The plan of a push, with no session: refusals the Rust code makes before any
# package is planned. No package ships with this script, so the plan itself is
# tested in Rust (energyml-etp-store's push tests, retp-python's tests/push.rs).
err = raised(lambda: retp.plan_push("no-such-package.epc", "demo"), retp.LocalError)
check(err is not None and "no-such-package.epc" in str(err), "plan_push of a missing package is a LocalError")
err = raised(lambda: retp.plan_push("in.epc", "demo", objects_per_island=0), ValueError)
check(err is not None and "objects" in str(err), "plan_push refuses an island of no object (ValueError)")

# One session, two threads: a REST request goes to a loopback server that takes
# the connection and never answers, so the first thread holds the session; the
# second is refused by name at once (`SessionBusy`), not by pyo3's "Already
# borrowed". The server's accept says the first request is out.
listener = socket.socket()
listener.bind(("127.0.0.1", 0))
listener.listen(1)
port = listener.getsockname()[1]
accepted = threading.Event()
held = []


def serve_silently() -> None:
    try:
        connection, _ = listener.accept()
    except OSError:
        return
    held.append(connection)
    accepted.set()


threading.Thread(target=serve_silently, daemon=True).start()
try:
    session = retp.connect(f"http://127.0.0.1:{port}/api/reservoir-ddms/v2", token="t0", rest=True)
except BaseException as err:
    check(False, f"a REST session on the loopback did not open: {type(err).__name__}: {err}")
else:
    first = threading.Thread(target=lambda: raised(session.dataspaces, retp.RetpError), daemon=True)
    first.start()
    if not accepted.wait(30):
        check(False, "the first request did not reach the loopback server")
    else:
        err = raised(session.dataspaces, retp.SessionBusy)
        check(
            err is not None and "one request at a time" in str(err),
            "a second thread on a busy session gets SessionBusy",
        )
        check(session.url.startswith("http://127.0.0.1"), "the getters answer while a request is out")
    for connection in held:
        connection.close()
    listener.close()
    first.join(30)
    check(not first.is_alive(), "the first request ends once its connection is closed")

# One real attempt: nothing listens on port 1 of the loopback interface.
# TODO(verify): which subclass of RetpError this gives on each platform; only the
# family is asserted here, and the class is printed.
try:
    retp.connect("ws://127.0.0.1:1/")
except retp.RetpError as err:
    check(
        not isinstance(err, retp.Unsupported),
        f"a refused connection raises a RetpError ({type(err).__name__})",
    )
except BaseException as err:
    check(False, f"a refused connection raised {type(err).__name__}, not a RetpError: {err}")
else:
    check(False, "a connection to a closed port did not raise")

print(f"retp imported from {retp.__file__}")
if failures:
    print(f"wheel-smoke: {len(failures)} check(s) failed", file=sys.stderr)
    sys.exit(1)
print("wheel-smoke: all checks passed")
