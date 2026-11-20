"""items 表结构契约：读取实际结构、比对期望结构、持久化确认状态。

设计要点：

- 结构读取与契约确认是两件事：读取走原有只读连接池（单条 SQL，
  快照天然一致）；确认状态写入使用一条**独立的、可写**的连接，
  后者不经过只读池，因此不会改变池“只借只读连接”的语义；
- 确认状态持久化在 PostgreSQL 中，重启后仍可查询；
- 并发安全由数据库的 ``INSERT ... ON CONFLICT DO UPDATE ... WHERE``
  原子条件更新保证：较旧修订永远不能覆盖较新修订，多进程/多副本
  同样成立；
- 核验不一致时根本不写库，因此失败绝不改动已确认结果。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from datetime import datetime
from typing import Any, Literal

import psycopg
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field, model_validator

logger = logging.getLogger("contract")

TABLE = "items"
CONTRACT_NAME = "items"
STORE_APP_NAME = "schema-contract-store"

# 列、索引一次查询取回，保证列与索引来自同一个 MVCC 快照。
INTROSPECT_SQL = """
SELECT
  EXISTS (
    SELECT 1
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = current_schema()
      AND c.relname = 'items'
      AND c.relkind IN ('r', 'p')
  ) AS found,
  COALESCE((
    SELECT json_agg(json_build_object(
        'name', a.attname,
        'type', format_type(a.atttypid, a.atttypmod),
        'nullable', NOT a.attnotnull,
        'default', pg_get_expr(d.adbin, d.adrelid)
      ) ORDER BY a.attnum)
    FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE n.nspname = current_schema()
      AND c.relname = 'items'
      AND a.attnum > 0
      AND NOT a.attisdropped
  ), '[]'::json) AS columns,
  COALESCE((
    SELECT json_agg(json_build_object(
        'name', ic.relname,
        'columns', COALESCE((
          SELECT json_agg(
            CASE WHEN k.attnum > 0 THEN a.attname
                 ELSE pg_get_indexdef(ix.indexrelid, k.ord::int, true)
            END ORDER BY k.ord)
          FROM unnest(ix.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
          LEFT JOIN pg_attribute a
            ON a.attrelid = t.oid AND a.attnum = k.attnum
          WHERE k.ord <= ix.indnkeyatts
        ), '[]'::json),
        'unique', ix.indisunique,
        'primary', ix.indisprimary,
        'method', am.amname,
        'where', pg_get_expr(ix.indpred, ix.indrelid)
      ) ORDER BY ic.relname)
    FROM pg_index ix
    JOIN pg_class ic ON ic.oid = ix.indexrelid
    JOIN pg_class t ON t.oid = ix.indrelid
    JOIN pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_am am ON am.oid = ic.relam
    WHERE n.nspname = current_schema()
      AND t.relname = 'items'
  ), '[]'::json) AS indexes
"""

CREATE_STATE_SQL = """
CREATE TABLE IF NOT EXISTS schema_contract_state (
    contract_name text PRIMARY KEY,
    revision      bigint NOT NULL CHECK (revision >= 1),
    fingerprint   text NOT NULL,
    contract      jsonb NOT NULL,
    confirmed_at  timestamptz NOT NULL DEFAULT now()
)
"""

UPSERT_STATE_SQL = """
INSERT INTO schema_contract_state
    (contract_name, revision, fingerprint, contract, confirmed_at)
VALUES (%s, %s, %s, %s, now())
ON CONFLICT (contract_name) DO UPDATE
SET revision     = EXCLUDED.revision,
    fingerprint  = EXCLUDED.fingerprint,
    contract     = EXCLUDED.contract,
    confirmed_at = EXCLUDED.confirmed_at
WHERE schema_contract_state.revision <= EXCLUDED.revision
RETURNING revision
"""

SELECT_STATE_SQL = """
SELECT revision, fingerprint, contract, confirmed_at
FROM schema_contract_state
WHERE contract_name = %s
"""


class StoreUnavailable(Exception):
    """契约确认状态存储不可用。"""


# ---------------------------------------------------------------- 数据模型

class ColumnSpec(BaseModel):
    name: str = Field(..., min_length=1, description="列名")
    type: str = Field(
        ..., min_length=1,
        description="类型，建议直接复制 GET /schema/actual 的 type")
    nullable: bool = Field(True, description="是否允许 NULL")
    default: str | None = Field(
        None, description="默认值表达式；null 表示无默认值")


class IndexSpec(BaseModel):
    name: str = Field(..., min_length=1, description="索引名")
    columns: list[str] = Field(
        ..., min_length=1,
        description="索引键列（顺序敏感）；表达式索引填表达式文本")
    unique: bool = Field(False, description="是否唯一索引")
    primary: bool = Field(False, description="是否主键索引")
    method: str = Field("btree", description="索引方法，如 btree / hash")
    where: str | None = Field(None, description="部分索引的谓词；null 表示非部分索引")


class ContractBody(BaseModel):
    columns: list[ColumnSpec] = Field(
        ..., min_length=1, description="期望的列（顺序不参与比较）")
    indexes: list[IndexSpec] = Field(
        default_factory=list, description="期望的索引（多余索引也算不一致）")

    @model_validator(mode="after")
    def _unique_names(self):
        names = [c.name for c in self.columns]
        if len(names) != len(set(names)):
            raise ValueError("columns 中存在重名列")
        inames = [i.name for i in self.indexes]
        if len(inames) != len(set(inames)):
            raise ValueError("indexes 中存在重名索引")
        return self


class ContractSubmission(ContractBody):
    revision: int = Field(
        ..., ge=1, le=2**63 - 1,
        description="修订号（整数，越大越新）；旧修订不能覆盖新确认")


class ActualSchema(BaseModel):
    table: str
    found: bool
    columns: list[ColumnSpec]
    indexes: list[IndexSpec]
    fingerprint: str | None = Field(
        None, description="实际结构的规范化指纹")


class MissingExtra(BaseModel):
    columns: list[ColumnSpec] = Field(default_factory=list)
    indexes: list[IndexSpec] = Field(default_factory=list)


class DriftItem(BaseModel):
    object: Literal["column", "index"] = Field(..., description="column 或 index")
    name: str
    field: str
    expected: Any
    actual: Any


class Differences(BaseModel):
    missing: MissingExtra = Field(default_factory=MissingExtra)
    drift: list[DriftItem] = Field(default_factory=list)
    extra: MissingExtra = Field(default_factory=MissingExtra)


class ConfirmedState(BaseModel):
    revision: int
    fingerprint: str
    contract: ContractBody
    confirmed_at: datetime


class VerifyResponse(BaseModel):
    table: str
    submitted_revision: int
    actual_table_found: bool = Field(
        ..., description="items 表是否存在（不存在时所有期望列都算缺失）")
    matched: bool = Field(..., description="期望结构是否与实际结构完全一致")
    outcome: Literal["confirmed", "stale_revision", "mismatch"]
    state_updated: bool = Field(
        ..., description="本次请求是否写入了已确认状态（旧修订为 false）")
    state_available: bool = Field(
        True,
        description="是否成功读到确认状态；false 时 confirmed_* 为 null，"
                    "仅可能出现在 mismatch 场景（核验结果本身仍有效）")
    confirmed_revision: int | None = Field(
        None, description="操作结束后持久化的已确认修订号")
    confirmed_at: datetime | None = None
    confirmed_fingerprint: str | None = None
    expected_fingerprint: str
    actual_fingerprint: str | None = None
    differences: Differences
    checked_at: datetime


class StatusResponse(BaseModel):
    table: str
    confirmed: bool
    revision: int | None = None
    confirmed_at: datetime | None = None
    fingerprint: str | None = None
    contract: ContractBody | None = None


# ---------------------------------------------------------------- 规范化

# 括号、逗号、冒号（::）、方括号、点号两侧的空白不参与比较。
_PUNCT = set("(),:[].")


def normalize_sql(text: str | None) -> str | None:
    """规范化类型/默认值/索引谓词文本。

    - 引号外：大小写折叠、连续空白折叠为一个空格、去掉标点两侧空白；
    - 单引号字符串与双引号标识符内部原样保留（包括 ``''`` 转义）。
    """
    if text is None:
        return None
    out: list[str] = []
    i, n = 0, len(text)
    quote: str | None = None
    while i < n:
        ch = text[i]
        if quote is not None:
            out.append(ch)
            if ch == quote:
                if i + 1 < n and text[i + 1] == quote:
                    out.append(text[i + 1])
                    i += 2
                    continue
                quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            out.append(ch)
            i += 1
            continue
        if ch.isspace():
            if out and out[-1] != " ":
                out.append(" ")
            i += 1
            continue
        if ch in _PUNCT:
            while out and out[-1] == " ":
                out.pop()
            out.append(ch)
            i += 1
            while i < n and text[i].isspace():
                i += 1
            continue
        out.append(ch.lower() if ch.isalpha() else ch)
        i += 1
    return "".join(out).strip()


def _canonical_column(col: ColumnSpec) -> dict:
    return {
        "name": col.name,
        "type": normalize_sql(col.type),
        "nullable": col.nullable,
        "default": normalize_sql(col.default),
    }


def _canonical_index(idx: IndexSpec) -> dict:
    return {
        "name": idx.name,
        "columns": [c.strip() for c in idx.columns],
        "unique": idx.unique,
        "primary": idx.primary,
        "method": normalize_sql(idx.method),
        "where": normalize_sql(idx.where),
    }


def canonical_payload(columns: list[ColumnSpec],
                      indexes: list[IndexSpec]) -> dict:
    """用于计算指纹、写入数据库的规范形式。"""
    return {
        "table": TABLE,
        "columns": sorted((_canonical_column(c) for c in columns),
                          key=lambda c: c["name"]),
        "indexes": sorted((_canonical_index(i) for i in indexes),
                          key=lambda i: i["name"]),
    }


def fingerprint(columns: list[ColumnSpec], indexes: list[IndexSpec]) -> str:
    raw = json.dumps(
        canonical_payload(columns, indexes),
        sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------- 差异计算

def compare(contract: ContractBody,
            actual_columns: list[ColumnSpec],
            actual_indexes: list[IndexSpec]) -> Differences:
    """按名字比对列/索引，返回缺失、漂移、多余项。"""
    exp_cols = {c.name: c for c in contract.columns}
    act_cols = {c.name: c for c in actual_columns}
    missing_cols = [c for c in contract.columns if c.name not in act_cols]
    extra_cols = [c for c in actual_columns if c.name not in exp_cols]

    drift: list[DriftItem] = []
    for exp in contract.columns:
        act = act_cols.get(exp.name)
        if act is None:
            continue
        if normalize_sql(exp.type) != normalize_sql(act.type):
            drift.append(DriftItem(
                object="column", name=exp.name, field="type",
                expected=exp.type, actual=act.type))
        if exp.nullable != act.nullable:
            drift.append(DriftItem(
                object="column", name=exp.name, field="nullable",
                expected=exp.nullable, actual=act.nullable))
        if normalize_sql(exp.default) != normalize_sql(act.default):
            drift.append(DriftItem(
                object="column", name=exp.name, field="default",
                expected=exp.default, actual=act.default))

    exp_idx = {i.name: i for i in contract.indexes}
    act_idx = {i.name: i for i in actual_indexes}
    missing_idx = [i for i in contract.indexes if i.name not in act_idx]
    extra_idx = [i for i in actual_indexes if i.name not in exp_idx]

    for exp in contract.indexes:
        act = act_idx.get(exp.name)
        if act is None:
            continue
        exp_c = [c.strip() for c in exp.columns]
        act_c = [c.strip() for c in act.columns]
        if exp_c != act_c:
            drift.append(DriftItem(
                object="index", name=exp.name, field="columns",
                expected=exp.columns, actual=act.columns))
        if exp.unique != act.unique:
            drift.append(DriftItem(
                object="index", name=exp.name, field="unique",
                expected=exp.unique, actual=act.unique))
        if exp.primary != act.primary:
            drift.append(DriftItem(
                object="index", name=exp.name, field="primary",
                expected=exp.primary, actual=act.primary))
        if normalize_sql(exp.method) != normalize_sql(act.method):
            drift.append(DriftItem(
                object="index", name=exp.name, field="method",
                expected=exp.method, actual=act.method))
        if normalize_sql(exp.where) != normalize_sql(act.where):
            drift.append(DriftItem(
                object="index", name=exp.name, field="where",
                expected=exp.where, actual=act.where))

    return Differences(
        missing=MissingExtra(columns=missing_cols, indexes=missing_idx),
        drift=drift,
        extra=MissingExtra(columns=extra_cols, indexes=extra_idx),
    )


def is_exact(diff: Differences) -> bool:
    return not (
        diff.missing.columns or diff.missing.indexes or diff.drift
        or diff.extra.columns or diff.extra.indexes
    )


def parse_actual(row) -> tuple[bool, list[ColumnSpec], list[IndexSpec]]:
    """把 INTROSPECT_SQL 的一行 (found, columns, indexes) 转成模型。"""
    found, columns, indexes = row
    return (
        bool(found),
        [ColumnSpec.model_validate(c) for c in (columns or [])],
        [IndexSpec.model_validate(i) for i in (indexes or [])],
    )


# ---------------------------------------------------------------- 持久化

def _row_to_state(row) -> ConfirmedState | None:
    if row is None:
        return None
    revision, fp, contract, confirmed_at = row
    if isinstance(contract, str):
        contract = json.loads(contract)
    return ConfirmedState(
        revision=revision,
        fingerprint=fp,
        contract=ContractBody.model_validate(contract),
        confirmed_at=confirmed_at,
    )


class ConfirmationStore:
    """用一条独立可写连接保存已确认修订。

    所有访问都在一把 asyncio.Lock 下串行；跨进程则由 SQL 中的
    ``ON CONFLICT ... WHERE revision <= EXCLUDED.revision`` 原子保证。
    """

    def __init__(self, dsn: dict, operation_timeout: float = 5.0):
        self._dsn = dsn
        self._operation_timeout = operation_timeout
        self._conn: psycopg.AsyncConnection | None = None
        self._ready = False
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lock:
            for attempt in (0, 1):
                try:
                    await self._ensure_connection()
                    await self._ensure_table()
                    self._ready = True
                    return
                except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                    await self._discard()
                    if attempt == 1:
                        raise StoreUnavailable(
                            f"contract store unavailable: {exc}") from exc
                    logger.warning("contract store connect failed; retrying")
                except psycopg.Error as exc:
                    # 建表语句失败时会话可能处于失败事务，丢弃连接。
                    await self._discard()
                    raise StoreUnavailable(
                        f"contract store error: {exc}") from exc

    async def close(self) -> None:
        async with self._lock:
            await self._discard()

    async def _connect(self) -> None:
        self._conn = await psycopg.AsyncConnection.connect(
            **self._dsn,
            autocommit=False,
            application_name=STORE_APP_NAME,
            connect_timeout=5,
        )

    async def _discard(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                await asyncio.wait_for(conn.close(), 3)
            except Exception:  # noqa: BLE001
                logger.warning("error closing contract store connection",
                               exc_info=True)

    async def _ensure_connection(self) -> psycopg.AsyncConnection:
        if (self._conn is None or self._conn.closed
                or getattr(self._conn, "broken", False)):
            await self._discard()
            await self._connect()
            assert self._conn is not None
        return self._conn

    async def _ensure_table(self) -> None:
        conn = await self._ensure_connection()
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT to_regclass('schema_contract_state') IS NOT NULL")
                exists = bool((await cur.fetchone())[0])
                if not exists:
                    # 多副本同时启动时串行化建表，避免 IF NOT EXISTS 的竞态。
                    await cur.execute(
                        "SELECT pg_advisory_xact_lock("
                        "hashtext('schema_contract_state_init'))")
                    await cur.execute(CREATE_STATE_SQL)

    async def _execute(self, operation):
        """在锁内执行 operation(conn)，连接失效时重连并重试一次。"""
        async with self._lock:
            for attempt in range(3):
                try:
                    conn = await self._ensure_connection()
                    if not self._ready:
                        await self._ensure_table()
                        self._ready = True
                    return await asyncio.wait_for(
                        operation(conn), self._operation_timeout)
                except asyncio.TimeoutError:
                    # 超时的操作状态未知：丢弃连接，下次重连。
                    await self._discard()
                    raise StoreUnavailable(
                        "contract store operation timed out") from None
                except psycopg.errors.UndefinedTable as exc:
                    # 状态表被外部删除：重建后重试（最多一次）。
                    await self._discard()
                    self._ready = False
                    if attempt >= 1:
                        raise StoreUnavailable(
                            f"contract store error: {exc}") from exc
                    logger.warning("contract state table missing; recreating")
                except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                    await self._discard()
                    if attempt == 2:
                        raise StoreUnavailable(
                            f"contract store unavailable: {exc}") from exc
                    logger.warning("contract store connection lost; retrying")
                except psycopg.Error as exc:
                    # 语句错误可能让会话进入失败事务，丢弃以免污染后续操作。
                    await self._discard()
                    raise StoreUnavailable(
                        f"contract store error: {exc}") from exc

    async def get(self) -> ConfirmedState | None:
        async def op(conn):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(SELECT_STATE_SQL, (CONTRACT_NAME,))
                    row = await cur.fetchone()
            return _row_to_state(row)

        return await self._execute(op)

    async def confirm(self, revision: int, fp: str,
                      contract: dict) -> tuple[bool, ConfirmedState | None]:
        """原子地确认修订；返回 (是否写入, 操作后的当前状态)。

        即使本次未写入（旧修订），也返回数据库中的最新确认状态。
        """
        async def op(conn):
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(UPSERT_STATE_SQL, (
                        CONTRACT_NAME, revision, fp, Jsonb(contract)))
                    updated = await cur.fetchone() is not None
                    await cur.execute(SELECT_STATE_SQL, (CONTRACT_NAME,))
                    row = await cur.fetchone()
            return updated, _row_to_state(row)

        return await self._execute(op)
