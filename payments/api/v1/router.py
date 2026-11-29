"""Versioned API router."""

from __future__ import annotations

from fastapi import APIRouter

from payments.api.v1.routes import admin, ledger, payments, refunds, webhooks

api_router = APIRouter()
api_router.include_router(payments.router)
api_router.include_router(refunds.router)
api_router.include_router(webhooks.router)
api_router.include_router(ledger.router)
api_router.include_router(admin.router)

__all__ = ["api_router"]
