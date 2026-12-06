CREATE DATABASE IF NOT EXISTS tenant1;

CREATE TABLE IF NOT EXISTS tenant1.condition_data
(
    `assetId` Nullable(Int64),
    `conditionDataId` Nullable(Int64),
    `orgId` Nullable(Int64),
    `createdBy` Nullable(Int64),
    `formItemId` Nullable(Int64),
    `assetType` Nullable(Int64),
    `tag` String,
    `t` DateTime64(3, 'UTC'),
    `v` Float64
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(t)
ORDER BY (tag, t, ifNull(assetId, -1), ifNull(formItemId, -1));

CREATE TABLE IF NOT EXISTS tenant1.digitalset_data
(
    `assetId` Nullable(Int64),
    `conditionDataId` Nullable(Int64),
    `orgId` Nullable(Int64),
    `createdBy` Nullable(Int64),
    `formItemId` Nullable(Int64),
    `assetType` Nullable(Int64),
    `tag` String,
    `t` DateTime64(3, 'UTC'),
    `v` String
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(t)
ORDER BY (tag, t, ifNull(assetId, -1), ifNull(formItemId, -1));
