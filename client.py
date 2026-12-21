"""Tushare Pro 官方 HTTP 客户端 (纯 httpx, 无 SDK 依赖)."""
from __future__ import annotations

from typing import Any

import httpx
import polars as pl

API_URL = "https://api.tushare.pro"


class TushareError(RuntimeError):
    """上游明确失败 (无权限 / 限频 / 参数错); 消息里不含 token。"""


class TushareClient:
    def __init__(self, token: str, timeout: float = 20.0) -> None:
        if not token:
            raise TushareError("未配置 Tushare Token")
        self._token = token
        self._client = httpx.Client(
            timeout=timeout,
            follow_redirects=True,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "tick-stock-panel/tushare-plugin",
            },
        )

    def _post(self, api_name: str, params: dict[str, Any] | None, fields: str) -> tuple[list[str], list[list[Any]]]:
        payload = {"api_name": api_name, "token": self._token, "params": params or {}, "fields": fields}
        try:
            resp = self._client.post(API_URL, json=payload)
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise TushareError(f"{api_name} 请求失败: {type(exc).__name__}") from exc
        try:
            body = resp.json()
        except ValueError as exc:
            raise TushareError(f"{api_name} 响应不是 JSON") from exc
        if body.get("code") != 0:
            msg = str(body.get("msg") or body.get("detail") or "")
            raise TushareError(f"{api_name} 失败: code={body.get('code')} {msg[:180]}")
        data = body.get("data") or {}
        return data.get("fields") or [], data.get("items") or []

    def call(self, api_name: str, params: dict[str, Any] | None = None, fields: str = "") -> list[dict[str, Any]]:
        cols, rows = self._post(api_name, params, fields)
        return [dict(zip(cols, row)) for row in rows]

    def call_frame(self, api_name: str, params: dict[str, Any] | None = None, fields: str = "") -> pl.DataFrame:
        cols, rows = self._post(api_name, params, fields)
        if not cols or not rows:
            return pl.DataFrame()
        return pl.DataFrame(rows, schema=cols, orient="row", infer_schema_length=None)

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:  # noqa: BLE001
            pass
