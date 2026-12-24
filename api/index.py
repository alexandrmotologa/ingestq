"""Vercel Python ASGI entrypoint wrapping the ingestq FastAPI application."""

from __future__ import annotations

from urllib.parse import parse_qsl, urlencode

from ingestq.server import app as fastapi_app


class _VercelRewritePathMiddleware:
    """Restore original /api/* path when Vercel rewrites to /api/index.py."""

    def __init__(self, inner_app) -> None:
        self.inner_app = inner_app

    async def __call__(self, scope, receive, send) -> None:
        if scope.get("type") == "http":
            raw_qs = scope.get("query_string", b"").decode("latin-1")
            if "__vercel_path=" in raw_qs:
                pairs = parse_qsl(raw_qs, keep_blank_values=True)
                restored_path = None
                remaining = []
                for key, value in pairs:
                    if key == "__vercel_path" and restored_path is None:
                        restored_path = value
                    else:
                        remaining.append((key, value))
                if restored_path:
                    scope = dict(scope)
                    scope["path"] = restored_path
                    scope["raw_path"] = restored_path.encode("latin-1")
                    scope["query_string"] = urlencode(remaining).encode("latin-1")
        await self.inner_app(scope, receive, send)


app = _VercelRewritePathMiddleware(fastapi_app)
__all__ = ["app"]
