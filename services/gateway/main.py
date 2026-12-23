"""Minimal gateway bootstrap; no provider connections are opened on import."""

from fastapi import FastAPI

from services.gateway.auth.dependencies import install_auth_error_handler

app = FastAPI(title="Tomato AI Gateway")
install_auth_error_handler(app)


@app.get("/health/live")
def live() -> dict[str, str]:
    return {"status": "live"}


@app.get("/health/ready")
def ready() -> dict[str, str]:
    # Stage 1.6 readiness covers only this process and its route registration.
    return {"status": "ready", "scope": "bootstrap"}
