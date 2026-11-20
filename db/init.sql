CREATE TABLE IF NOT EXISTS items (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    price numeric(10, 2) NOT NULL
);

INSERT INTO items (name, price)
SELECT 'item-' || g, round((random() * 100)::numeric, 2)
FROM generate_series(1, 20) AS g
WHERE NOT EXISTS (SELECT 1 FROM items);

-- 表结构契约核验的确认状态。API 启动时也会按需创建同一张表；
-- 预建在这里便于 DBA 预先授权（API 只需要该表的 SELECT/INSERT/UPDATE）。
CREATE TABLE IF NOT EXISTS schema_contract_state (
    contract_name text PRIMARY KEY,
    revision      bigint NOT NULL CHECK (revision >= 1),
    fingerprint   text NOT NULL,
    contract      jsonb NOT NULL,
    confirmed_at  timestamptz NOT NULL DEFAULT now()
);
