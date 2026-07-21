import json
import logging
import os
import random

import requests
from flask import Flask, Response, request
from waitress import serve

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

MONOLITH_URL = os.getenv("MONOLITH_URL", "http://localhost:8080")
MOVIES_SERVICE_URL = os.getenv("MOVIES_SERVICE_URL", "http://localhost:8081")
EVENTS_SERVICE_URL = os.getenv("EVENTS_SERVICE_URL", "http://localhost:8082")
GRADUAL_MIGRATION = os.getenv("GRADUAL_MIGRATION", "true").lower() == "true"
MOVIES_MIGRATION_PERCENT = int(os.getenv("MOVIES_MIGRATION_PERCENT", "50"))

HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
}


def should_route_to_movies() -> bool:
    if not GRADUAL_MIGRATION:
        return True
    return random.randint(1, 100) <= MOVIES_MIGRATION_PERCENT


def resolve_target(path: str) -> str | None:
    if path.startswith("/api/events"):
        return EVENTS_SERVICE_URL
    if path.startswith("/api/movies"):
        if should_route_to_movies():
            return MOVIES_SERVICE_URL
        return MONOLITH_URL
    if path.startswith("/api/"):
        return MONOLITH_URL
    return None


def forward_request(target_base: str) -> Response:
    url = f"{target_base}{request.path}"
    if request.query_string:
        url = f"{url}?{request.query_string.decode('utf-8')}"

    headers = {
        key: value
        for key, value in request.headers
        if key.lower() not in HOP_BY_HOP_HEADERS
    }

    try:
        upstream = requests.request(
            method=request.method,
            url=url,
            headers=headers,
            data=request.get_data(),
            cookies=request.cookies,
            allow_redirects=False,
            timeout=10,
        )
    except requests.RequestException as exc:
        logger.error("Upstream request failed for %s: %s", url, exc)
        return Response(
            json.dumps({"error": str(exc)}),
            status=502,
            mimetype="application/json",
        )

    response_headers = [
        (name, value)
        for name, value in upstream.headers.items()
        if name.lower() not in HOP_BY_HOP_HEADERS
    ]

    return Response(upstream.content, status=upstream.status_code, headers=response_headers)


@app.route("/health", methods=["GET"])
def health():
    return Response("Strangler Fig Proxy is healthy", status=200, mimetype="text/plain")


@app.route("/api/<path:subpath>", methods=["GET", "POST", "PUT", "DELETE", "PATCH"])
def proxy_api(subpath: str):
    path = f"/api/{subpath}"
    target = resolve_target(path)
    if target is None:
        return Response("Not Found", status=404, mimetype="text/plain")

    logger.info("Routing %s %s -> %s", request.method, path, target)
    return forward_request(target)


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    logger.info("Starting proxy service on port %s", port)
    serve(app, host="0.0.0.0", port=port, threads=8)
