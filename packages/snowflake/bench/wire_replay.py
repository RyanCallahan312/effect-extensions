"""Replay Fakesnow's HTTP responses for the read-only benchmark queries."""

import gzip
import json
from urllib.parse import parse_qs

_SQL_API = "/api/v2/statements"
_NATIVE = "/queries/v1/query-request"
_WORKLOADS = {
    "SELECT ID, PAYLOAD FROM BENCH_ROWS WHERE N = 1",
    "SELECT ID, PAYLOAD FROM BENCH_ROWS ORDER BY N",
    "SELECT ID, EXACT_INT FROM BENCH_TYPED_ROWS ORDER BY N",
    "SELECT ID AS ROW_ID, SUBSTR(PAYLOAD, 1, 8) AS TEXT_PART_1, SUBSTR(PAYLOAD, 9, 8) AS TEXT_PART_2, SUBSTR(PAYLOAD, 17, 8) AS TEXT_PART_3, SUBSTR(PAYLOAD, 25, 8) AS TEXT_PART_4, SUBSTR(PAYLOAD, 33, 8) AS TEXT_PART_5, SUBSTR(PAYLOAD, 41, 8) AS TEXT_PART_6, SUBSTR(PAYLOAD, 49, 8) AS TEXT_PART_7, SUBSTR(PAYLOAD, 57, 8) AS TEXT_PART_8 FROM BENCH_ROWS ORDER BY N",
    "SELECT ID, EXACT_INT, EXACT_DECIMAL, NULLABLE_TEXT, BYTES FROM BENCH_TYPED_ROWS ORDER BY N",
}


class WireReplay:
    def __init__(self, app):
        self.app = app
        self.responses = {}

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        path = scope["path"]
        method = scope["method"]
        headers = dict(scope["headers"])
        query = parse_qs(scope["query_string"].decode("ascii"))
        encoding = headers.get(b"accept-encoding")
        if method == "POST" and path in {_SQL_API, _NATIVE}:
            original_receive = receive
            fragments = []
            request = await original_receive()
            while request["type"] == "http.request":
                fragments.append(request.get("body", b""))
                if not request.get("more_body", False):
                    break
                request = await original_receive()
            body = b"".join(fragments)
            sent = False

            async def receive():
                nonlocal sent
                if sent:
                    return await original_receive()
                sent = True
                return {"type": "http.request", "body": body}

            payload = json.loads(
                gzip.decompress(body) if headers.get(b"content-encoding") == b"gzip" else body
            )
            if path == _NATIVE:
                sql = payload.get("sqlText")
                if (
                    sql not in _WORKLOADS
                    or payload.get("describeOnly")
                    or payload.get("bindings")
                ):
                    return await self.app(scope, receive, send)
                key = (path, sql, encoding)
            else:
                if (
                    payload.get("statement") not in _WORKLOADS
                    or query.get("async") == ["true"]
                ):
                    return await self.app(scope, receive, send)
                key = (path, json.dumps(payload, sort_keys=True), encoding)
        elif (
            method == "GET"
            and path.startswith(f"{_SQL_API}/")
            and "partition" in query
        ):
            key = (path, tuple(query["partition"]), encoding)
        else:
            return await self.app(scope, receive, send)

        if key in self.responses:
            scope["bench_wire_replay"] = True
            for message in self.responses[key]:
                await send(message.copy())
            return

        messages = []

        async def capture(message):
            messages.append(message.copy())
            if (
                message["type"] == "http.response.body"
                and not message.get("more_body", False)
                and messages[0].get("status") == 200
            ):
                if path == _NATIVE:
                    data = json.loads(b"".join(part.get("body", b"") for part in messages))["data"]
                    if data.get("queryResultFormat") != "arrow" or not data.get("rowsetBase64"):
                        raise ValueError("Native ADBC fixture did not return inline Arrow")
                if method == "GET":
                    response_headers = dict(messages[0]["headers"])
                    if response_headers.get(b"content-encoding") != b"gzip":
                        raise ValueError("SQL API fixture partition is not gzip-compressed")
                self.responses[key] = tuple(messages)
            await send(message)

        await self.app(scope, receive, capture)
