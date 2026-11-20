#!/usr/bin/env python3
"""items 表结构契约核验接口的端到端自测。

前置条件：
- API 已在 BASE_URL（默认 http://127.0.0.1:8000）运行；
- 可选环境变量 BASE_URL_2：第二个 API 实例（同一数据库）。提供后会
  对两个进程同时发并发请求，验证数据库层面的旧修订保护（不依赖单进程
  的 asyncio.Lock）；
- 可选环境变量 ALLOW_DDL=1（默认 1）：允许对 items 做临时 DDL
  （建/删一个测试索引）以验证“多余索引”检测；无权限时自动跳过。

用法：python3 tests/contract_selftest.py
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import sys

import httpx

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
BASE2 = os.environ.get("BASE_URL_2")
ALLOW_DDL = os.environ.get("ALLOW_DDL", "1") != "0"
PG_DSN = os.environ.get(
    "PG_DSN", "postgresql://app:app@127.0.0.1:5432/demo")

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(f"{name}: {detail}")


def contract_from_actual(actual: dict) -> dict:
    return {
        "columns": [
            {k: c[k] for k in ("name", "type", "nullable", "default")}
            for c in actual["columns"]
        ],
        "indexes": [
            {k: i[k] for k in
             ("name", "columns", "unique", "primary", "method", "where")}
            for i in actual["indexes"]
        ],
    }


def body(contract: dict, revision: int) -> dict:
    return {"revision": revision, **json.loads(json.dumps(contract))}


# ---------------------------------------------------------------- 用例

async def t_actual(client):
    r = await client.get("/schema/actual")
    check("actual: 200", r.status_code == 200, r.text)
    actual = r.json()
    check("actual: items found", actual.get("found") is True, str(actual))
    names = [c["name"] for c in actual["columns"]]
    check("actual: id/name/price present",
          names == ["id", "name", "price"], str(names))
    check("actual: fingerprint present",
          isinstance(actual.get("fingerprint"), str), str(actual))
    types = {c["name"]: c["type"] for c in actual["columns"]}
    check("actual: types", types.get("price") == "numeric(10,2)"
          and types.get("id") == "integer", str(types))
    idx = {i["name"]: i for i in actual["indexes"]}
    check("actual: primary key index",
          idx.get("items_pkey", {}).get("primary") is True
          and idx.get("items_pkey", {}).get("columns") == ["id"], str(idx))
    return actual


async def t_confirm_flow(client, actual):
    contract = contract_from_actual(actual)
    status = (await client.get("/schema/contract/status")).json()
    base = status.get("revision") or 0
    rev = base + 1

    r = await client.post("/schema/contract/verify", json=body(contract, rev))
    data = r.json()
    check("confirm: 200", r.status_code == 200, r.text)
    check("confirm: matched", data.get("matched") is True, r.text)
    check("confirm: outcome confirmed", data.get("outcome") == "confirmed", r.text)
    check("confirm: state_updated", data.get("state_updated") is True, r.text)
    check("confirm: no differences",
          data["differences"] == {"missing": {"columns": [], "indexes": []},
                                  "drift": [],
                                  "extra": {"columns": [], "indexes": []}},
          json.dumps(data["differences"]))
    check("confirm: fingerprint equal",
          data["expected_fingerprint"] == data["actual_fingerprint"], r.text)

    st = (await client.get("/schema/contract/status")).json()
    check("status: confirmed", st.get("confirmed") is True, str(st))
    check("status: revision", st.get("revision") == rev, str(st))
    check("status: contract stored",
          st.get("fingerprint") == data["actual_fingerprint"], str(st))

    # 同一修订重放：不再写入，confirmed_at 不变
    r = await client.post("/schema/contract/verify", json=body(contract, rev))
    replay = r.json()
    check("replay: stale_revision", replay.get("outcome") == "stale_revision",
          r.text)
    check("replay: state not updated", replay.get("state_updated") is False,
          r.text)
    st2 = (await client.get("/schema/contract/status")).json()
    check("replay: confirmed_at unchanged",
          st2.get("confirmed_at") == st.get("confirmed_at"), f"{st} -> {st2}")

    # 更旧修订（内容完全正确）：同样不能覆盖
    if rev - 1 >= 1:
        r = await client.post(
            "/schema/contract/verify", json=body(contract, rev - 1))
        old = r.json()
        check("old: stale_revision", old.get("outcome") == "stale_revision",
              r.text)
        check("old: state not updated", old.get("state_updated") is False,
              r.text)
        st3 = (await client.get("/schema/contract/status")).json()
        check("old: revision unchanged", st3.get("revision") == rev, str(st3))
        check("old: confirmed_at unchanged",
              st3.get("confirmed_at") == st.get("confirmed_at"))
    return rev, contract


async def t_mismatch_keeps_state(client, rev, contract):
    """失败（更高修订）不得改动已确认结果。"""
    before = (await client.get("/schema/contract/status")).json()
    bad = json.loads(json.dumps(contract))
    bad["columns"][0]["type"] = "bigint"                    # 漂移
    bad["columns"].append({"name": "ghost", "type": "text",
                           "nullable": True, "default": None})  # 缺失
    bad["indexes"].append({"name": "ghost_idx",
                           "columns": ["name"]})            # 缺失索引
    r = await client.post(
        "/schema/contract/verify", json=body(bad, rev + 500))
    data = r.json()
    check("mismatch: 200", r.status_code == 200, r.text)
    check("mismatch: matched false", data.get("matched") is False, r.text)
    check("mismatch: outcome mismatch",
          data.get("outcome") == "mismatch", r.text)
    check("mismatch: state_updated false", data.get("state_updated") is False,
          r.text)
    d = data["differences"]
    check("mismatch: drift has column type",
          any(x["object"] == "column" and x["name"] == "id"
              and x["field"] == "type" for x in d["drift"]),
          json.dumps(d["drift"]))
    check("mismatch: missing column ghost",
          [c["name"] for c in d["missing"]["columns"]] == ["ghost"],
          json.dumps(d["missing"]))
    check("mismatch: missing index ghost_idx",
          [i["name"] for i in d["missing"]["indexes"]] == ["ghost_idx"],
          json.dumps(d["missing"]))
    after = (await client.get("/schema/contract/status")).json()
    check("mismatch: state preserved",
          after.get("revision") == before.get("revision")
          and after.get("confirmed_at") == before.get("confirmed_at"),
          f"{before} -> {after}")

    # 多余列 / 多余索引
    extra = json.loads(json.dumps(contract))
    extra["columns"] = [c for c in extra["columns"] if c["name"] != "name"]
    extra["indexes"] = []
    r = await client.post(
        "/schema/contract/verify", json=body(extra, rev + 501))
    d = r.json()["differences"]
    check("extra: column name reported",
          [c["name"] for c in d["extra"]["columns"]] == ["name"],
          json.dumps(d["extra"]))
    check("extra: index pkey reported",
          [i["name"] for i in d["extra"]["indexes"]] == ["items_pkey"],
          json.dumps(d["extra"]))
    after = (await client.get("/schema/contract/status")).json()
    check("extra: state preserved",
          after.get("revision") == before.get("revision"), str(after))


async def t_default_and_nullable(client, rev, contract):
    """字段级漂移：nullable 与 default。"""
    bad = json.loads(json.dumps(contract))
    for c in bad["columns"]:
        if c["name"] == "id":
            c["default"] = None
            c["nullable"] = True
    r = await client.post(
        "/schema/contract/verify", json=body(bad, rev + 502))
    fields = {(x["name"], x["field"]) for x in r.json()["differences"]["drift"]}
    check("drift: default detected", ("id", "default") in fields, str(fields))
    check("drift: nullable detected", ("id", "nullable") in fields, str(fields))


async def t_ddl_extra_index(client, rev, contract):
    """实际结构变化：临时索引应被识别为多余项，删除后恢复一致。

    需要可写数据库连接（PG_DSN，默认 postgresql://app:app@127.0.0.1:5432/demo）
    与 psycopg；不可用时跳过。
    """
    if not ALLOW_DDL:
        print("[SKIP] ddl: ALLOW_DDL=0")
        return
    try:
        import psycopg
    except ImportError:
        print("[SKIP] ddl: 未安装 psycopg（pip install -r tests/requirements.txt）")
        return
    name = "items_contract_test_idx"
    try:
        conn = await psycopg.AsyncConnection.connect(PG_DSN, autocommit=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[SKIP] ddl: 无法连接 {PG_DSN}: {exc}")
        return
    try:
        async with conn.cursor() as cur:
            await cur.execute(f"DROP INDEX IF EXISTS {name}")
            await cur.execute(f"CREATE INDEX {name} ON items (name)")
        try:
            r = await client.post(
                "/schema/contract/verify", json=body(contract, rev + 503))
            d = r.json()["differences"]
            extra = [i["name"] for i in d["extra"]["indexes"]]
            check("ddl: temp index reported extra", name in extra, str(extra))
            check("ddl: still mismatch", r.json()["outcome"] == "mismatch",
                  r.text)
            st = (await client.get("/schema/contract/status")).json()
            check("ddl: state preserved", st.get("revision") == rev, str(st))
        finally:
            async with conn.cursor() as cur:
                await cur.execute(f"DROP INDEX IF EXISTS {name}")
    finally:
        await conn.close()
    r = await client.post("/schema/contract/verify", json=body(contract, rev))
    check("ddl: back to exact -> stale (same revision)",
          r.json()["outcome"] == "stale_revision", r.text)
    r = await client.get("/schema/actual")
    check("ddl: temp index gone",
          name not in [i["name"] for i in r.json()["indexes"]], r.text)


async def t_concurrency(client, rev, contract, base2: str | None):
    """并发核验：最终确认修订 == 成功写入的最大修订；失败/旧修订不覆盖。"""
    clients = [httpx.AsyncClient(base_url=BASE, timeout=60)]
    if base2:
        clients.append(httpx.AsyncClient(base_url=base2, timeout=60))

    start = rev + 1000
    revs = list(range(start, start + 100))
    random.Random(7).shuffle(revs)
    bad = json.loads(json.dumps(contract))
    bad["columns"][0]["type"] = "bigint"

    async def one(i: int, r: int):
        c = clients[i % len(clients)]
        use_bad = (i % 4 == 0)
        resp = await c.post("/schema/contract/verify",
                            json=body(bad if use_bad else contract, r))
        return resp.json(), use_bad

    results = await asyncio.gather(*[one(i, r) for i, r in enumerate(revs)])
    try:
        confirmed = [(d, b) for d, b in results
                     if d.get("outcome") == "confirmed"]
        mismatched = [d for d, b in results if b]
        stale = [d for d, b in results if d.get("outcome") == "stale_revision"]
        check("concurrency: some confirmed", len(confirmed) > 0,
              f"confirmed={len(confirmed)}")
        check("concurrency: all mismatches rejected",
              all(d.get("outcome") == "mismatch"
                  and d.get("state_updated") is False for d in mismatched),
              str([d.get("outcome") for d in mismatched][:5]))
        check("concurrency: confirmed never from bad contract",
              all(not b for _, b in confirmed))
        check("concurrency: confirmed count + stale + mismatch == total",
              len(confirmed) + len(stale) + len(mismatched) == len(results),
              f"{len(confirmed)}+{len(stale)}+{len(mismatched)}"
              f" != {len(results)}")
        st = (await client.get("/schema/contract/status")).json()
        expected = max(revs)
        check("concurrency: final revision == max submitted",
              st.get("revision") == expected,
              f"got {st.get('revision')}, want {expected}")
        check("concurrency: final contract is good",
              st.get("fingerprint")
              == (await client.get("/schema/actual")).json()["fingerprint"],
              str(st))
        # 再提交一个旧修订，状态不变
        before = st
        r = await client.post("/schema/contract/verify",
                              json=body(contract, start - 1))
        check("concurrency: old rejected after race",
              r.json().get("outcome") == "stale_revision", r.text)
        after = (await client.get("/schema/contract/status")).json()
        check("concurrency: state stable",
              after.get("revision") == before.get("revision")
              and after.get("confirmed_at") == before.get("confirmed_at"))
    finally:
        for c in clients:
            await c.aclose()


async def t_validation(client):
    r = await client.post("/schema/contract/verify", json={
        "revision": 0, "columns": [{"name": "id", "type": "integer"}]})
    check("validation: revision 0 -> 422", r.status_code == 422, r.text)
    r = await client.post("/schema/contract/verify", json={
        "revision": 1,
        "columns": [{"name": "id", "type": "integer"},
                    {"name": "id", "type": "text"}]})
    check("validation: duplicate column -> 422", r.status_code == 422, r.text)


async def t_legacy(client):
    """原有查询接口与连接池不回归。"""
    r = await client.post("/query/normal", json={"limit": 2})
    check("legacy: normal query 200", r.status_code == 200, r.text)
    check("legacy: 2 rows", len(r.json().get("rows", [])) == 2, r.text)
    s = (await client.get("/pool/stats")).json()
    check("legacy: pool slots intact",
          s["idle"] + s["in_use"] + s["cleaning"] == s["size"], str(s))
    check("legacy: no extra connections",
          s["opened_connections"] <= s["size"], str(s))

    # 契约读取不应永久占用池连接
    for _ in range(5):
        await client.get("/schema/actual")
    s = (await client.get("/pool/stats")).json()
    check("legacy: pool recovered after schema reads",
          s["idle"] == s["size"] and s["cleaning"] == 0, str(s))


async def t_restart(client, rev):
    """重启后仍可查询：当前状态由数据库持久化，重启前后一致。

    自测无法直接重启 API；这里验证“/schema/contract/status 的返回
    完全来自数据库”：新开的进程（多实例）读到的状态与当前一致。
    """
    if not BASE2:
        print("[SKIP] restart: 未提供 BASE_URL_2，跳过跨进程状态读取检查")
        return
    async with httpx.AsyncClient(base_url=BASE2, timeout=30) as other:
        st = (await other.get("/schema/contract/status")).json()
    mine = (await client.get("/schema/contract/status")).json()
    check("restart: second process sees same state",
          st.get("revision") == mine.get("revision")
          and st.get("confirmed_at") == mine.get("confirmed_at"),
          f"{mine} vs {st}")


# ---------------------------------------------------------------- 入口

async def main() -> int:
    async with httpx.AsyncClient(base_url=BASE, timeout=60) as client:
        for _ in range(60):
            try:
                if (await client.get("/pool/stats")).status_code == 200:
                    break
            except Exception:  # noqa: BLE001
                await asyncio.sleep(1)
        else:
            print(f"API not reachable at {BASE}")
            return 2
        print(f"API up at {BASE}; second instance: {BASE2 or 'none'}")
        actual = await t_actual(client)
        rev, contract = await t_confirm_flow(client, actual)
        await t_mismatch_keeps_state(client, rev, contract)
        await t_default_and_nullable(client, rev, contract)
        await t_ddl_extra_index(client, rev, contract)
        await t_validation(client)
        await t_concurrency(client, rev, contract, BASE2)
        await t_restart(client, rev)
        await t_legacy(client)
    print()
    if failures:
        print(f"{len(failures)} FAILURE(S):")
        for f in failures:
            print(" -", f)
        return 1
    print("ALL CONTRACT TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
