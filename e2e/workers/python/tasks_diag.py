"""Tasks for the diagnostics tests: database errors whose DETAIL and HINT carry a secret, a long
message, and a payload a custom validator quotes. Their secrets must reach no log and no stored
error unless the worker runs with ``--debug-values``.
"""

from __future__ import annotations

import os
from typing import Any

import psycopg
import ripresa
from pydantic import BaseModel, field_validator
from ripresa import Context

from tasks import app

SECRET_SQL = (
    "do $$ begin raise exception using errcode = 'P0001', message = 'safe message',"
    " detail = 'RV_SECRET_DETAIL', hint = 'RV_SECRET_HINT'; end $$"
)


def _db_error() -> None:
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        conn.execute(SECRET_SQL)


@app.task("db_error", queue="diag")
async def db_error(ctx: Context, p: dict[str, Any]) -> None:
    _db_error()


@app.task("chained_db_error", queue="diag")
async def chained_db_error(ctx: Context, p: dict[str, Any]) -> None:
    try:
        _db_error()
    except psycopg.Error as exc:
        raise RuntimeError("wrapped") from exc


@app.task("long_message", queue="diag")
async def long_message(ctx: Context, p: dict[str, Any]) -> None:
    raise ValueError("x" * 5000 + "TAIL")


@app.task("step_db_error", queue="diag")
async def step_db_error(ctx: Context, p: dict[str, Any]) -> str:
    try:
        await ctx.step("query", _db_error)
    except ripresa.StepError as exc:
        return f"StepError: {exc}"
    return "no error"


class Secretive(BaseModel):
    secret: str

    @field_validator("secret")
    @classmethod
    def refuse(cls, value: str) -> str:
        raise ValueError(f"refusing {value}")


@app.task("validator_quotes", queue="diag")
async def validator_quotes(ctx: Context, p: Secretive) -> str:
    return "decoded"
