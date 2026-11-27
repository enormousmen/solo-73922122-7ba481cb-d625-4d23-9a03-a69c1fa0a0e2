"""图块传输 API（发送侧，按量计费）。

- POST /tiles                       上传图块（<=32 KiB），可申报本次传输额度
- POST /tiles/{id}/topup            按传输 ID 补额度（同一补额编号只入账一次）
- GET  /tiles/{id}/status           查询待补额状态、已用字节、余额及传输状态
- GET  /tiles/{id}/download         传输成功后取回接收端重组出的原图块
"""
import os
import threading
import uuid

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from pydantic import BaseModel, Field

from .sender import LARGE_LIMIT, TransferState, run_transfer

MAX_TILE_BYTES = 32 * 1024  # 一次上传最多 32 KiB
RELAY_ADDR = (os.environ.get("RELAY_HOST", "127.0.0.1"),
              int(os.environ.get("RELAY_PORT", "9999")))
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://127.0.0.1:9001").rstrip("/")
SEND_TIMEOUT_SEC = float(os.environ.get("SEND_TIMEOUT_SEC", "0.5"))

app = FastAPI(title="Tile Transfer API")
_transfers: dict[str, TransferState] = {}


class TopupRequest(BaseModel):
    serial: str = Field(..., min_length=1, description="补额编号，同一编号只入账一次")
    amount: int = Field(..., gt=0, description="补入字节数，必须为正整数")


def _parse_quota(request: Request) -> int | None:
    """从 query/header 解析申报额度（字节）；缺省为不限额。"""
    raw = request.query_params.get("quota_bytes")
    if raw is None:
        raw = request.headers.get("X-Quota-Bytes")
    if raw is None:
        return None
    try:
        quota = int(raw)
    except (TypeError, ValueError):
        raise HTTPException(400, "quota_bytes must be an integer")
    if quota < 0:
        raise HTTPException(400, "quota_bytes must be >= 0")
    return quota


@app.post("/tiles", status_code=201)
async def upload_tile(request: Request):
    body = await request.body()
    if not body:
        raise HTTPException(400, "empty tile body")
    if len(body) > MAX_TILE_BYTES:
        raise HTTPException(413, f"tile too large: {len(body)} bytes > {MAX_TILE_BYTES}")
    quota_bytes = _parse_quota(request)
    tile_id = uuid.uuid4().hex
    state = TransferState(tile_id, len(body), quota_bytes)
    _transfers[tile_id] = state
    threading.Thread(
        target=run_transfer,
        args=(state, body, RELAY_ADDR, SEND_TIMEOUT_SEC),
        daemon=True,
    ).start()
    return {
        "tile_id": tile_id,
        "size": len(body),
        "send_limit": LARGE_LIMIT,
        "quota_bytes": quota_bytes,
        "used_bytes": 0,
        "balance": quota_bytes,
    }


@app.post("/tiles/{tile_id}/topup")
def topup_tile(tile_id: str, payload: TopupRequest):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    if state.status in ("done", "failed"):
        raise HTTPException(409, f"transfer already {state.status}, topup not accepted")
    ok, reason, balance = state.apply_topup(payload.serial, payload.amount)
    if not ok:
        # 同一补额编号只入账一次：返回 409，并回显当前余额便于对账
        raise HTTPException(
            409,
            f"topup serial {payload.serial!r} already applied",
            headers={"X-Balance": str(balance if balance is not None else "")},
        )
    return {
        "tile_id": tile_id,
        "serial": payload.serial,
        "amount": payload.amount,
        "balance": balance,
        "used_bytes": state.used_bytes,
        "state": state.status,
    }


@app.get("/tiles/{tile_id}/status")
def tile_status(tile_id: str):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    snap = state.snapshot()
    receiver = None
    try:
        resp = httpx.get(f"{RECEIVER_URL}/tiles/{tile_id}/status", timeout=2.0)
        if resp.status_code == 200:
            receiver = resp.json()
    except httpx.HTTPError:
        pass
    return {**snap, "receiver": receiver}


@app.get("/tiles/{tile_id}/download")
def tile_download(tile_id: str):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    snap = state.snapshot()
    if snap["state"] != "done":
        # 传输成功才开放原图块下载
        raise HTTPException(409, f"transfer not complete (state={snap['state']})")
    try:
        resp = httpx.get(f"{RECEIVER_URL}/tiles/{tile_id}/download", timeout=5.0)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"receiver unreachable: {exc}")
    if resp.status_code != 200:
        raise HTTPException(502, f"receiver refused download: HTTP {resp.status_code}")
    return Response(content=resp.content, media_type="application/octet-stream")


@app.get("/health")
def health():
    return {"ok": True}
