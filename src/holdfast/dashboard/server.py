"""Serves the dashboard and its API.

Whoever can use this can stop runs and approve payments, so:

- Everything but the page itself needs the token, as a header or through a cookie that signing in sets.
- The cookie is `HttpOnly` and `SameSite=Strict`, and each change also has to come from a page of this server
  (`Origin`) and to be JSON. A form on another site can do none of that.
- Requests for other host names are refused, so that no foreign name can be pointed at this server from outside.
- Payloads are other people's data. They are sent as text and never as markup, and the content policy allows no code
  other than our own.
"""

import hashlib
import hmac
import json
from collections.abc import Awaitable, Callable, Iterable
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse, Response
from starlette.routing import Mount, Route
from starlette.staticfiles import StaticFiles
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..client import Holdfast
from ..errors import NotFound, WrongState
from . import views
from .redact import DEFAULT_FIELDS, Redactor

STATIC = Path(__file__).parent / "static"
COOKIE = "holdfast_session"
MAX_BODY = 20_000
LOCAL = ("127.0.0.1", "localhost", "::1", "[::1]")
HEADERS = {
    "content-security-policy": "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; "
    "img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
    "x-content-type-options": "nosniff",
    "referrer-policy": "no-referrer",
    "cross-origin-opener-policy": "same-origin",
    "cross-origin-resource-policy": "same-origin",
}


def dashboard(
    holdfast: Holdfast,
    token: str,
    *,
    hosts: Iterable[str] = LOCAL,
    redact: Iterable[str] = DEFAULT_FIELDS,
) -> Starlette:
    """The dashboard as an ASGI app. `hosts` are further names under which browsers reach it."""
    if len(token) < 16:
        raise ValueError("The token of the dashboard needs at least 16 characters.")
    api = _Api(holdfast, token, Redactor(redact))
    return Starlette(
        routes=[
            Route("/", _page),
            Route("/runs/{run_id}", _page),
            Mount("/assets", StaticFiles(directory=STATIC / "assets", check_dir=False)),
            Route("/api/session", api.sign_in, methods=["POST"]),
            Route("/api/session", api.sign_out, methods=["DELETE"]),
            Route("/api/overview", api.guarded(api.overview)),
            Route("/api/runs", api.guarded(api.runs)),
            Route("/api/runs/{run_id:uuid}", api.guarded(api.run)),
            Route("/api/runs/{run_id:uuid}/{action}", api.guarded(api.act), methods=["POST"]),
        ],
        middleware=[Middleware(_Headers), Middleware(TrustedHostMiddleware, allowed_hosts=[*LOCAL, *hosts])],
        exception_handlers={HTTPException: _problem, NotFound: _problem, WrongState: _problem},
    )


async def _page(request: Request) -> Response:
    page = STATIC / "index.html"
    if not page.exists():
        return Response("The page is not built. Run `npm ci && npm run build` in web/.", 503, media_type="text/plain")
    return FileResponse(page, headers={"cache-control": "no-cache"})


async def _problem(request: Request, error: Exception) -> Response:
    if isinstance(error, HTTPException):
        return JSONResponse({"error": error.detail}, error.status_code)
    return JSONResponse({"error": str(error)}, 404 if isinstance(error, NotFound) else 409)


Handler = Callable[[Request], Awaitable[Response]]


class _Api:
    def __init__(self, holdfast: Holdfast, token: str, redactor: Redactor) -> None:
        self._holdfast = holdfast
        self._token = token.encode()
        # Follows from the token, so sessions outlive a restart and end when the token changes. It does not reveal it.
        self._session = hmac.new(self._token, b"holdfast dashboard session", hashlib.sha256).hexdigest()
        self._redactor = redactor

    # Who may do what

    def guarded(self, handler: Handler) -> Handler:
        async def check(request: Request) -> Response:
            scheme, _, value = request.headers.get("authorization", "").partition(" ")
            if scheme.lower() == "bearer":
                if not hmac.compare_digest(value.encode(), self._token):
                    raise HTTPException(401, "This token is not valid.")
            else:
                if not hmac.compare_digest(request.cookies.get(COOKIE, "").encode(), self._session.encode()):
                    raise HTTPException(401, "Sign in first.")
                if request.method != "GET":
                    _check_origin(request)
            return await handler(request)

        return check

    async def sign_in(self, request: Request) -> Response:
        _check_origin(request)
        body = await _read_json(request)
        if not hmac.compare_digest(str(body.get("token", "")).encode(), self._token):
            raise HTTPException(401, "This token is not valid.")
        response = JSONResponse({"ok": True})
        response.set_cookie(
            COOKIE,
            self._session,
            max_age=30 * 86400,
            httponly=True,
            samesite="strict",
            secure=request.url.scheme == "https",
        )
        return response

    async def sign_out(self, request: Request) -> Response:
        _check_origin(request)
        response = JSONResponse({"ok": True})
        response.delete_cookie(COOKIE)
        return response

    # Reading

    async def overview(self, request: Request) -> Response:
        return _json(request, await self._holdfast.database.run(views.overview))

    async def runs(self, request: Request) -> Response:
        query = request.query_params
        status = query.get("status")
        if status is not None and status not in views.STATUSES:
            raise HTTPException(400, "There is no such status.")
        before = None
        if "before" in query:
            try:
                at, _, last = query["before"].partition("/")
                before = (datetime.fromisoformat(at), UUID(last))
                if before[0].tzinfo is None:
                    raise ValueError
            except ValueError:
                raise HTTPException(400, "This page does not exist.") from None
        search = query.get("search", "").replace("\0", "").strip()[:200]
        found = await self._holdfast.database.run(
            lambda connection: views.runs(
                connection,
                status=status,
                workflow=query.get("workflow", "").replace("\0", "") or None,
                search=search or None,
                approvals="approvals" in query,
                before=before,
            )
        )
        return _json(request, found)

    async def run(self, request: Request) -> Response:
        run_id: UUID = request.path_params["run_id"]
        found = await self._holdfast.database.run(lambda connection: views.run(connection, run_id, self._redactor))
        if found is None:
            raise HTTPException(404, "There is no such run.")
        return _json(request, found)

    # Changing

    async def act(self, request: Request) -> Response:
        run_id: UUID = request.path_params["run_id"]
        body = await _read_json(request)
        by = _text(body, "by")
        match request.path_params["action"]:
            case "cancel":
                await self._holdfast.cancel(run_id, by=by)
            case "retry":
                dropped = await self._holdfast.retry(run_id, by=by)
                return JSONResponse({"ok": True, "dropped": dropped})
            case "decide":
                path, approved = body.get("path"), body.get("approved")
                if not isinstance(approved, bool):
                    raise HTTPException(400, "Say whether it is approved.")
                if not isinstance(path, list) or not path or not all(type(part) is int for part in path):
                    raise HTTPException(400, "Say which approval is meant.")
                await self._holdfast.decide(run_id, approved, path=tuple(path), by=by, note=_text(body, "note"))
            case _:
                raise HTTPException(404, "There is no such action.")
        return JSONResponse({"ok": True})


def _check_origin(request: Request) -> None:
    """Browsers name the page a change comes from, and pages cannot fake that."""
    origin = request.headers.get("origin")
    if origin is None or urlsplit(origin).netloc.lower() != request.headers.get("host", "").lower():
        raise HTTPException(403, "This request did not come from the dashboard.")


async def _read_json(request: Request) -> dict[str, Any]:
    if request.headers.get("content-type", "").partition(";")[0].strip() != "application/json":
        raise HTTPException(415, "Send JSON.")
    content = b""
    async for chunk in request.stream():
        content += chunk
        if len(content) > MAX_BODY:
            raise HTTPException(413, "This is too long.")
    try:
        body = json.loads(content)
    except (ValueError, RecursionError):
        raise HTTPException(400, "This is not valid JSON.") from None
    if not isinstance(body, dict):
        raise HTTPException(400, "Send a JSON object.")
    return body


def _text(body: dict[str, Any], name: str) -> str | None:
    value = body.get(name)
    if value is not None and not isinstance(value, str):
        raise HTTPException(400, f"{name} has to be text.")
    return value or None


def _json(request: Request, value: dict[str, Any]) -> Response:
    """The page asks again every second or so, and mostly nothing has changed."""
    unchanging = {key: item for key, item in value.items() if key != "now"}
    tag = f'"{hashlib.sha256(json.dumps(unchanging).encode()).hexdigest()[:32]}"'
    headers = {"etag": tag, "cache-control": "private, no-cache"}
    if request.headers.get("if-none-match") == tag:
        return Response(status_code=304, headers=headers)
    return JSONResponse(value, headers=headers)


class _Headers:
    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                message["headers"] = [*message["headers"], *((k.encode(), v.encode()) for k, v in HEADERS.items())]
            await send(message)

        await self._app(scope, receive, send_with_headers if scope["type"] == "http" else send)
