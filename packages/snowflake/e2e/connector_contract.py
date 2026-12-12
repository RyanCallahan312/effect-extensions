"""Validate real loopback HTTP at the server boundary, without retaining payloads."""

import gzip
import re
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection, RemoteDisconnected
from pathlib import Path
from urllib.parse import urlsplit

import requests
import yaml
from openapi_core import OpenAPI
from openapi_core.contrib.requests import RequestsOpenAPIRequest
from openapi_core.templating.paths.finders import APICallPathFinder
from werkzeug.datastructures import Headers

from connector_chunks import Handler, serve


SPEC = Path(__file__).resolve().parents[1] / "protocol" / "connector.openapi.yaml"


class StrictLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise ValueError(f"duplicate YAML key near line {node.start_mark.line + 1}")
        return mapping


API = OpenAPI.from_dict(yaml.load(SPEC.read_text(encoding="utf-8"), Loader=StrictLoader))
DOCUMENT = API.spec.contents()


@dataclass
class Received:
    status_code: int
    headers: Headers
    content_type: str
    data: bytes


@contextmanager
def checked_server(upstream, *, passthrough=(), cancelled_requests=(), expected_failures=(),
                   observe_request=None, observe_response=None):
    """Forward to one fixed loopback server. Fail even when a client ignores a bad logout."""
    assert urlsplit(upstream).hostname == "127.0.0.1"
    failures = []
    completed = Counter()

    class Checked(Handler):
        protocol_version = "HTTP/1.0"

        def exchange(self):
            path = urlsplit(self.path).path
            checked = not any(path == prefix or path.startswith(prefix + "/") for prefix in passthrough)
            phase, operation = "request", "route"
            try:
                wire = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                headers = dict(self.headers)
                if checked:
                    body = gzip.decompress(wire) if self.headers.get("Content-Encoding") == "gzip" else wire
                    request = RequestsOpenAPIRequest(requests.Request(
                        self.command, upstream + self.path, headers=headers, data=body,
                    ))
                    op = APICallPathFinder(API.spec).find(request.method, upstream + path).operation.contents()
                    operation = op["operationId"]
                    API.validate_request(request)
                    if body and "requestBody" not in op:
                        raise ValueError("unexpected body")
                    # OpenAPI apiKey checks presence. Check the connector's quoted wire syntax too.
                    for requirement in op.get("security", DOCUMENT["security"]):
                        for name in requirement:
                            scheme = DOCUMENT["components"]["securitySchemes"][name]
                            if not re.fullmatch(scheme["x-value-pattern"], self.headers.get(scheme["name"], "")):
                                raise ValueError("credential syntax")
                    if observe_request is not None:
                        observe_request(operation, body, self.headers.get("Authorization"))

                phase = "upstream"
                connection = HTTPConnection("127.0.0.1", urlsplit(upstream).port, timeout=15)
                try:
                    connection.request(self.command, self.path, headers=headers, body=wire)
                    response = connection.getresponse()
                    payload = response.read()
                finally:
                    connection.close()
                if checked:
                    phase = "response"
                    data = gzip.decompress(payload) if response.getheader("Content-Encoding") == "gzip" else payload
                    API.validate_response(request, Received(
                        response.status, Headers(response.getheaders()), response.getheader("Content-Type", ""), data,
                    ))
                    if observe_response is not None:
                        observe_response(operation, data)
                    completed[operation] += 1
                phase = "forward"
                self.send_response(response.status)
                for key, value in response.getheaders():
                    if key.lower() not in ("content-length", "transfer-encoding", "connection", "date", "server"):
                        self.send_header(key, value)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except (RemoteDisconnected, BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
                # A cancelled caller can close its own socket before the
                # validated cancellation response is forwarded. Never excuse
                # an upstream failure or an unrelated downstream disconnect.
                interrupted = (phase == "forward" and operation in ("submitQuery", "pollResult")
                               and (self.command, self.path) in cancelled_requests)
                if not interrupted:
                    failures.append((phase, operation, type(exc).__name__))
                self.close_connection = True
            except Exception as exc:
                # Library error messages may include SQL, tokens, URLs, or complete response bodies.
                failures.append((phase, operation, type(exc).__name__))
                self.send_error(422, "Connector contract failure")

        do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = do_HEAD = exchange

    try:
        with serve(Checked) as origin:
            yield origin, completed
    finally:
        observed = [(phase, op) for phase, op, _ in failures]
        if observed != list(expected_failures):
            raise AssertionError(f"Connector contract failures (stage, operation, class): {failures}") from None


def check_rejections():
    """Exercise request and response rejection across HTTP with dummy credentials."""
    forwarded = []

    class Malformed(Handler):
        def do_GET(self):
            forwarded.append(True)
            self.send_json({"queries": [{"status": 17}]})

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            forwarded.append(True)
            if urlsplit(self.path).path == "/session":
                self.close_connection = True
            elif self.path.startswith("/queries/"):
                self.send_json({"queryId": "fixture", "queryResultFormat": "arrow",
                                "chunks": [{"rowCount": -1, "url": "https://fixture.invalid/chunk"}]})
            else:
                self.send_json({"token": 17})

    failures = [("request", "login"), ("response", "login"), ("request", "submitQuery"), ("request", "submitQuery"),
                ("response", "submitQuery"), ("request", "cancelByRequestId"),
                ("request", "getQueryStatus"), ("request", "getQueryStatus"), ("response", "getQueryStatus"),
                ("upstream", "logout")]
    with serve(Malformed) as backend, checked_server(backend, expected_failures=failures) as (origin, _):
        with requests.Session() as session:
            session.trust_env = False
            login = origin + "/session/v1/login-request"
            data = {"ACCOUNT_NAME": "fixture", "CLIENT_APP_ID": "fixture", "CLIENT_APP_VERSION": "1",
                    "AUTHENTICATOR": "OAUTH", "TOKEN": 17}
            assert session.post(login, json={"data": data}, timeout=5).status_code == 422
            data["TOKEN"] = "fixture"
            assert session.post(login, json={"data": data}, timeout=5).status_code == 422
            query = origin + "/queries/v1/query-request?requestId=00000000-0000-4000-8000-000000000001"
            session.headers["Authorization"] = "Bearer fixture"
            assert session.post(query, json={"sqlText": "SELECT 1"}, timeout=5).status_code == 422
            session.headers["Authorization"] = 'Snowflake Token="fixture"'
            invalid_tag = {"sqlText": "SELECT 1", "parameters": {"QUERY_TAG": 123}}
            assert session.post(query, json=invalid_tag, timeout=5).status_code == 422
            assert session.post(query, json={"sqlText": "SELECT 1"}, timeout=5).status_code == 422
            assert session.post(origin + "/queries/v1/abort-request", json={}, timeout=5).status_code == 422
            monitor = origin + "/monitoring/queries/"
            query_id = "00000000-0000-4000-8000-000000000001"
            assert session.get(monitor + "invalid", timeout=5).status_code == 422
            assert session.get(monitor + query_id, data=b"unexpected", timeout=5).status_code == 422
            assert session.get(monitor + query_id, timeout=5).status_code == 422
            try:
                session.post(origin + "/session?delete=true&requestId=" + query_id, timeout=5)
            except requests.ConnectionError:
                pass
            else:
                raise AssertionError("A lost logout response was forwarded as a success")
    assert forwarded == [True, True, True, True]

