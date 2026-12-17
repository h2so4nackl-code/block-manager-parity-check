import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

from parity import Invalid, decide, endpoint

SCRIPT = Path(__file__).resolve().parents[1] / "parity.py"


def block(idnum, order, transactions):
    return {"id": f"{idnum:064x}", "chain_order": f"{order:06x}", "tr_count": transactions}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send(self, code, body=None, location=None):
        self.send_response(code)
        if location:
            self.send_header("Location", location)
        self.end_headers()
        if body is not None:
            self.wfile.write(json.dumps(body).encode())

    def do_POST(self):
        node = self.server
        obj = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        node.requests.append(obj)
        if node.code != 200:
            self.send(node.code, location=node.redirect)
            return
        if "finalizedTimestamp" in obj["query"]:
            node.round += 1
            index = min(node.round, len(node.watermarks)-1)
            data = {"finalizedTimestamp": node.watermarks[index]}
        else:
            if node.bad_schema:
                self.send(200, {"errors": [{"message": "schema mismatch"}]})
                return
            after = obj["variables"]["after"]
            index = min(node.round, len(node.histories)-1)
            rows = [x for x in node.histories[index] if after is None or x["chain_order"] > after]
            selected = rows[:node.page_size]
            data = {"blocks": {
                "edges": [{"cursor": x["chain_order"], "node": x} for x in selected],
                "pageInfo": {"hasNextPage": len(rows) > len(selected),
                             "endCursor": "broken" if node.bad_cursor else
                             (selected[-1]["chain_order"] if selected else None)}}}
        self.send(200, {"data":{"blockchain":data}})


class CLI(unittest.TestCase):
    def fixture(self, marks=(200,), pages=None, code=200):
        server = ThreadingHTTPServer(("127.0.0.1",0), Handler)
        server.url = f"http://127.0.0.1:{server.server_port}/graphql"
        server.watermarks, server.round, server.requests = marks, -1, []
        server.histories = pages if pages is not None else [[block(1,1,1),block(2,2,2)]]
        server.code = code
        server.bad_schema = server.bad_cursor = False
        server.redirect = None
        server.page_size = 1
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .025}, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def cli(self, a, b, status=0, samples=1, **opts):
        p = subprocess.run([sys.executable,str(SCRIPT),"--network","local-fixture",
                            "--a",a.url,"--b",b.url,"--start",str(opts.get("start",100)),
                            "--end",str(opts.get("end",110)),"--samples",str(samples),"--interval","1",
                            *opts.get("extra", ())],
                            capture_output=True,text=True,timeout=12)
        self.assertEqual(p.returncode,status,p.stderr+p.stdout)
        return json.loads(p.stdout)

    def capture_path(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        return Path(directory.name) / "trace.json"

    def replay(self, path, status, extra=()):
        p = subprocess.run([sys.executable,str(SCRIPT),"--replay",str(path),*extra],
                           capture_output=True,text=True,timeout=12)
        self.assertEqual(p.returncode,status,p.stderr+p.stdout)
        return json.loads(p.stdout) if p.stdout else p.stderr

    def test_capture_reader_rejects_non_utf8(self):
        from parity_capture import load
        with tempfile.TemporaryDirectory() as work:
            capture = Path(work) / "wrong-encoding.json"
            capture.write_bytes("{}".encode("utf-16"))
            with self.assertRaises(UnicodeError):
                load(capture)

    def test_batch_keeps_captures_independent_and_reports_invalid_input(self):
        a,b=self.fixture(),self.fixture()
        good=self.capture_path()
        self.cli(a,b,extra=("--capture",str(good)))
        invalid=good.with_name("invalid.json")
        invalid.write_text("{}")
        before=(len(a.requests),len(b.requests))
        cmd=[sys.executable,str(SCRIPT),"--replay-batch"]
        p=subprocess.run(cmd+[str(good),str(invalid)],capture_output=True,text=True,timeout=12)
        self.assertEqual(p.returncode,2)
        report=json.loads(p.stdout)
        self.assertEqual([x["exit_code"] for x in report["captures"]],[0,2])
        self.assertEqual((len(a.requests),len(b.requests)),before)
        p=subprocess.run(cmd+[str(good),"--network","shellnet"],capture_output=True,timeout=12)
        self.assertEqual(p.returncode,2)
        p=subprocess.run(cmd+[str(good)]*17,capture_output=True,timeout=12)
        self.assertEqual(p.returncode,2)

    def test_persistent_mismatch_capture_and_replay_same_exit_offline(self):
        a,b = self.fixture(),self.fixture(pages=[[block(1,1,9),block(3,3,7)]])
        path = self.capture_path()
        live = self.cli(a,b,status=1,samples=2,extra=("--capture",str(path)))
        before = (len(a.requests),len(b.requests))
        self.assertNotIn(a.url,path.read_text())
        self.assertNotIn(b.url,path.read_text())
        self.assertNotIn("persistent_mismatch",path.read_text())
        replay = self.replay(path,1)
        self.assertIn("offline",replay.pop("input_mode"))
        self.assertEqual(replay,live)
        self.assertEqual((len(a.requests),len(b.requests)),before)
        self.assertIn("new file",self.cli(a,b,status=2,extra=("--capture",str(path)))["reason"])
        self.assertEqual((len(a.requests),len(b.requests)),before)

    def test_capture_block_read_failure_replays_as_inconclusive(self):
        a,b = self.fixture(),self.fixture()
        b.bad_schema = True
        path = self.capture_path()
        live = self.cli(a,b,status=2,samples=3,extra=("--capture",str(path)))
        recorded = json.loads(path.read_text())
        self.assertEqual(recorded["measurements"][0]["failure"]["phase"],"blocks")
        replay = self.replay(path,2)
        replay.pop("input_mode")
        self.assertEqual(replay,live)

    def test_replay_recomputes_match_and_rejects_malformed_or_live_options(self):
        a,b = self.fixture(),self.fixture(marks=(109,200))
        path = self.capture_path()
        self.cli(a,b,samples=2,extra=("--capture",str(path)))
        self.assertEqual(self.replay(path,0)["result"],"caught_up_and_matched")
        self.assertIn("cannot be combined",self.replay(path,2,("--start","100")))
        doc = json.loads(path.read_text())
        doc["measurements"][0]["watermarks"]["b"] = 200
        path.write_text(json.dumps(doc))
        self.assertIn("coverage",self.replay(path,2)["reason"])
        path.write_text('{"schema":1,"schema":1}')
        self.assertIn("duplicate JSON key",self.replay(path,2)["reason"])
        path.write_bytes(b"x"*(1024*1024+1))
        self.assertIn("size limit",self.replay(path,2)["reason"])

    def test_paginated_match_and_fixed_window(self):
        a,b = self.fixture(),self.fixture()
        r = self.cli(a,b)
        self.assertEqual(r["result"],"match")
        self.assertFalse(r["network_identity_verified"])
        self.assertEqual(r["observations"][0]["counts"],{"a":2,"b":2,"shared":2})
        for n in (a,b):
            self.assertEqual(len(n.requests),3)
            self.assertIn("start:100,end:110",n.requests[1]["query"])
            self.assertEqual(n.requests[2]["variables"]["after"],"000001")

    def test_lag_not_a_persistent_mismatch(self):
        a,b = self.fixture(),self.fixture(marks=(109,))
        r=self.cli(a,b,status=2)
        self.assertEqual(r["result"],"indexer_behind")
        self.assertEqual(r["observations"][0]["below_window_end"],["b"])
        self.assertEqual(len(a.requests),1)
        self.assertEqual(len(b.requests),1)

    def test_caught_up_and_matched(self):
        a,b = self.fixture(),self.fixture(marks=(109,200))
        r=self.cli(a,b,samples=2)
        self.assertEqual(r["result"],"caught_up_and_matched")
        self.assertEqual([x["status"] for x in r["observations"]],["indexer_behind","match"])

    def test_persistent_mismatch_requires_consecutive_same_diff(self):
        a,b=self.fixture(),self.fixture(pages=[[block(1,1,9),block(3,3,7)]])
        r=self.cli(a,b,status=1,samples=2)
        self.assertEqual(r["result"],"persistent_mismatch")
        self.assertEqual(r["observations"][0]["difference_sha256"],r["observations"][1]["difference_sha256"])
        x=r["observations"][1]["differences"]
        self.assertEqual(x["only_a"],[f"{2:064x}"])
        self.assertEqual(x["only_b"],[f"{3:064x}"])
        self.assertEqual(x["changed_shared"][0]["b"]["tr_count"],9)

    def test_changing_mismatch_not_called_persistent(self):
        a,b=self.fixture(),self.fixture(pages=[[block(1,1,9)],[block(1,1,7)]])
        self.assertEqual(self.cli(a,b,status=2,samples=2)["result"],"unconfirmed_mismatch")

    def test_no_anchor_inconclusive_even_if_empty(self):
        a=self.fixture(pages=[[]])
        b=self.fixture(pages=[[]])
        self.assertEqual(self.cli(a,b,status=2)["result"],"inconclusive")

    def test_unavailable_not_retried_or_called_mismatch(self):
        a,b=self.fixture(),self.fixture(code=403)
        r=self.cli(a,b,status=2,samples=3)
        self.assertEqual(r["result"],"inconclusive")
        self.assertEqual(r["observations"][0]["reason"],"HTTP 403")
        self.assertEqual(len(b.requests),1)

    def test_redirect_is_not_followed(self):
        a,b=self.fixture(code=307),self.fixture()
        a.redirect=b.url
        r=self.cli(a,b,status=2,samples=3)
        self.assertEqual(r["observations"][0]["reason"],"HTTP 307")
        self.assertEqual(len(b.requests),0)

    def test_bad_cursor_is_inconclusive(self):
        a,b=self.fixture(),self.fixture()
        b.bad_cursor=True
        r=self.cli(a,b,status=2)
        self.assertIn("cursor",r["observations"][0]["reason"])

    def test_window_page_cap_is_inconclusive(self):
        a,b=self.fixture(pages=[[block(i,i,1) for i in range(1,8)]]),self.fixture()
        r=self.cli(a,b,status=2)
        self.assertIn("exceeded 4 pages",r["observations"][0]["reason"])

    def test_same_url_and_invalid_window_never_query(self):
        a,b=self.fixture(),self.fixture()
        self.assertIn("distinct",self.cli(a,a,status=2)["reason"])
        self.assertIn("window duration",self.cli(a,b,status=2,end=221)["reason"])
        self.assertEqual(a.requests+b.requests,[])

    def test_schema_refusal_inconclusive(self):
        a,b=self.fixture(),self.fixture()
        a.bad_schema=True
        self.assertIn("unsupported schema",self.cli(a,b,status=2)["observations"][0]["reason"])


class Policy(unittest.TestCase):
    def test_endpoint_restrictions(self):
        for url in ("http://example.org:8080/graphql","http://localhost:9000/graphql",
                    "https://example.org/graphql?api_key=secret","https://user@a.example/graphql"):
            with self.subTest(url=url),self.assertRaises(Invalid):
                endpoint(url)

    def test_both_behind_has_own_result(self):
        self.assertEqual(decide([{"status":"both_behind"}]),"both_behind")
