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


def _inline_db_error() -> None:
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        # One line: a traceback quotes only a statement's first line before Python 3.13.
        conn.execute("do $$ begin raise exception using errcode = 'P0001', message = 'safe message', detail = 'RV_SECRET_INLINE'; end $$")  # fmt: skip


def _decoding_db_error() -> None:
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        conn.execute("select %s::uuid", ("RV_SECRET_UUID",))


@app.task("decoding_db_error", queue="diag")
async def decoding_db_error(ctx: Context, p: dict[str, Any]) -> None:
    """A malformed value on the handler's own connection: PostgreSQL's message (22P02) quotes it."""
    _decoding_db_error()


@app.task("inline_db_error", queue="diag")
async def inline_db_error(ctx: Context, p: dict[str, Any]) -> None:
    """The statement, with its values, is written out on the line that fails, and the database error
    is wrapped: the stored error keeps a traceback, which a database error's alone doesn't."""
    try:
        _inline_db_error()
    except psycopg.Error as exc:
        raise RuntimeError("wrapped inline") from exc


def _secret_line() -> None:
    raise ValueError("boom" + "RV_SECRET_SOURCE"[:0])


@app.task("caught_secret_line", queue="diag")
async def caught_secret_line(ctx: Context, p: dict[str, Any]) -> str:
    """A survived step failure: its record keeps a traceback, whose failing line quotes a value."""
    try:
        await ctx.step("fails", _secret_line)
    except ValueError as exc:
        return str(exc)
    return "no error"


@app.task("keyed_payload", queue="diag")
async def keyed_payload(ctx: Context, p: dict[str, int]) -> str:
    return "decoded"


@app.task("keyed_result", queue="diag")
async def keyed_result(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    return {"fine": 1, "RV_SECRET_KEY": {1, 2}}  # a set: the value profile refuses it


class Lines(BaseModel):
    lines: dict[str, int]


@app.task("keyed_model", queue="diag")
async def keyed_model(ctx: Context, p: Lines) -> str:
    return "decoded"
