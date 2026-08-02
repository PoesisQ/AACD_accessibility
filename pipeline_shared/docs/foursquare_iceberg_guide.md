# Foursquare Places OS — Iceberg 数据访问完整指南

> **最后验证日期**: 2026-07-29
> **状态**: Catalog 元数据访问完全打通；S3 数据文件读取需要 AWS 凭证转换（见第 5 节）。
> **引用此文件的代码必须严格遵循本文步骤，不得自行发明替代方案。**

---

## 1. 凭证

Token 位于仓库根目录 `API.md` 的 `API(Iceberg)2:` 条目。

```python
import re
from pathlib import Path

api_md = Path(__file__).resolve().parents[1] / "API.md"  # 从 pipeline_shared/ 向上
content = api_md.read_text(encoding="utf-8")
match = re.search(
    r'API\(Iceberg\)2:\s*\n?\s*'
    r'(eyJ[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+)',
    content,
)
token = match.group(1).strip()  # 355 字符 JWT
```

> **安全规则**: Token 永远不得出现在代码、日志、QA JSON、截图或 commit 中。始终从 `API.md` 动态读取。

---

## 2. 连接参数

| 参数 | 值 |
|------|-----|
| Catalog Base URL | `https://catalog.h3-hub.foursquare.com/iceberg` |
| Warehouse | `places` |
| API 前缀 | `/v1/places/` |
| 认证方式 | `Authorization: Bearer <token>` |
| 数据存储 | `s3://fsq-places-portal-us-east-1/warehouses/places/` |

---

## 3. 已验证可用的操作

### 3.1 Catalog 健康检查

```python
GET https://catalog.h3-hub.foursquare.com/iceberg/v1/config?warehouse=places
Authorization: Bearer <token>
```

返回 warehouses、endpoints 列表、prefix 配置。

### 3.2 列出命名空间

```
GET /v1/places/namespaces
```

返回三个命名空间: `attribute_packs`, `datasets`, `plugins`

### 3.3 列出数据集中的表

```
GET /v1/places/namespaces/datasets/tables
```

返回 `identifiers` 数组，包含 `places_os` 表。

### 3.4 获取表元数据和 Schema

```
GET /v1/places/namespaces/datasets/tables/places_os
```

返回完整的 Iceberg 表元数据，包括：
- `metadata-location`: S3 上的 metadata JSON 文件路径
- `metadata`: 完整元数据对象（format-version, table-uuid, location, schemas, snapshots, refs, properties 等）

**`places_os` 表信息**:
- 格式: Iceberg v2
- 数据位置: `s3://fsq-places-portal-us-east-1/warehouses/places/datasets/places_os`
- 约 1.09 亿条记录（最新快照）
- 25 个数据文件
- 无分区（`partition-specs: [{'fields': []}]`）
- 版本标签: `v2026_03_18`, `v2026_05_14`, `v2026_07_09` 等

### 3.5 Schema（27 列）

| 列名 | 类型 | 必填 | 说明 |
|------|------|:----:|------|
| `id` | string | ✓ | 内部 ID |
| `fsq_place_id` | string | | Foursquare 唯一地点 ID |
| `name` | string | | 地点名称 |
| `latitude` | double | | 纬度 |
| `longitude` | double | | 经度 |
| `address` | string | | 街道地址 |
| `locality` | string | | 城市/地区 |
| `region` | string | | 州/省 |
| `postcode` | string | | 邮政编码 |
| `admin_region` | string | | 行政区 |
| `post_town` | string | | 邮政城镇 |
| `po_box` | string | | 邮政信箱 |
| `country` | string | | 国家 |
| `date_created` | string | | 创建日期 |
| `date_refreshed` | string | | 刷新日期 |
| `date_closed` | string | | 关闭日期 |
| `tel` | string | | 电话 |
| `website` | string | | 网站 |
| `email` | string | | 电子邮件 |
| `facebook_id` | long | | Facebook ID |
| `instagram` | string | | Instagram 账号 |
| `twitter` | string | | Twitter 账号 |
| `fsq_category_ids` | list\<string\> | | Foursquare 分类 ID |
| `fsq_category_labels` | list\<string\> | | Foursquare 分类标签 |
| `placemaker_url` | string | | Placemaker URL |
| `unresolved_flags` | list\<string\> | | 未解决标记 |
| `geom` | binary | | WKB 几何 |
| `bbox` | struct | | 边界框 (xmin, ymin, xmax, ymax) |

---

## 4. ⚠️ 已知陷阱

### 4.1 DuckDB CREATE SECRET ICEBERG 在 Windows + Python 3.9 上崩溃

**症状**: 执行 `CREATE SECRET ... TYPE ICEBERG` 时：
- DuckDB 1.4.5: Python 进程无限挂起（hang）
- DuckDB 1.3.2 / 1.1.3: Python GIL 崩溃
  ```
  Fatal Python error: PyEval_SaveThread: the function must be called
  with the GIL held, but the GIL is released
  ```

**根因**: DuckDB Python bindings 在 Windows 上的 ICEBERG secret 类型实现有线程安全问题。

**状态**: DuckDB 1.1 ~ 1.4 全版本受影响。DuckDB CLI 工具未随 Python 包分发。

**被阻止的操作**:
- `CREATE SECRET ... TYPE ICEBERG` — 崩溃
- `ATTACH ... TYPE iceberg` — 崩溃
- 任何需要 Iceberg secret 的 DuckDB 操作

### 4.2 不要使用 PyIceberg（版本不兼容）

`pyiceberg` 需要 Python >= 3.10，本项目使用 Python 3.9，无法安装。
```
pyiceberg>=0.11.0 depends on Python>=3.10.0
```

### 4.3 Foursquare Catalog 不支持标准 Iceberg Plan API

以下标准 Iceberg REST 端点返回 404：
- `GET /v1/places/namespaces/{ns}/tables/{tbl}/plan` — 无扫描规划
- `GET /v1/places/namespaces/{ns}/tables/{tbl}/manifests` — 无清单 API
- `GET /v1/places/credentials` — 无凭证端点

Foursquare 的 Iceberg catalog 是**只读元数据**实现，不支持数据扫描或 S3 凭证分发。

### 4.4 S3 数据文件不公开

S3 桶 `fsq-places-portal-us-east-1` 返回 HTTP 403（Access Denied），不接受 Bearer token。
S3 需要 AWS SigV4 签名或有效的 AWS 临时凭证。

---

## 5. 🔴 未解决：S3 数据访问

### 问题

Catalog 元数据完整可用，但 Iceberg 表的实际 Parquet 数据文件存储在私有 S3 桶中，需要 AWS 凭证才能读取。

### 数据链路

```
Catalog API (可用)          S3 (被阻止)
─────────────              ──────────
GET table metadata ──►  table location: s3://fsq-places-portal-us-east-1/...
                         │
snapshot.manifest-list ──► s3://.../snap-xxx.avro       ← 403 Access Denied
                         │
                         ├──► manifest files (.avro)     ← 403
                         │
                         └──► data files (.parquet)      ← 403
```

### 理论上的解决路径

1. **在 Linux/Mac 环境运行 DuckDB ATTACH**
   - DuckDB 的 `CREATE SECRET ICEBERG` 在这些平台上工作正常
   - DuckDB 内部将 Iceberg token 转换为 S3 会话凭证
   - 需要验证：在 Linux 虚拟机上测试

2. **获取 AWS 临时凭证**
   - 如果 Foursquare 提供 STS `AssumeRoleWithWebIdentity` 端点
   - 用 JWT token 换取 AWS access key + secret key + session token
   - 然后用 pyarrow + s3fs 或 DuckDB httpfs 读取数据

3. **联系 Foursquare 支持**
   - 确认 Places Portal 的 S3 访问机制
   - 获取 S3 访问密钥或签名 URL 生成方法

---

## 6. 当前可用：元数据导出脚本

[`pipeline_shared/foursquare_iceberg_api.py`](../foursquare_iceberg_api.py)

完整工作代码，提供：
- `load_token()` — 从 API.md 加载 token
- `get_namespaces(token)` — 列出命名空间
- `get_tables(namespace, token)` — 列出表
- `get_table_schema(namespace, table, token)` — 获取表 schema

运行方式：
```bash
uv run python pipeline_shared/foursquare_iceberg_api.py
```

---

## 7. 代码示例：获取指定国家的站点数据（伪代码）

当 S3 访问打通后，使用以下模式：

```python
# 方案 A：DuckDB（Linux/Mac 环境）
import duckdb
con = duckdb.connect()
con.execute("LOAD httpfs")
# ... CREATE SECRET + ATTACH ...
result = con.execute(f"""
    SELECT fsq_place_id, name, latitude, longitude, country,
           fsq_category_ids, fsq_category_labels
    FROM places.datasets.places_os
    WHERE country = 'JP'
""").fetchall()

# 方案 B：PyArrow + S3（需要 AWS 凭证）
import pyarrow.parquet as pq
import s3fs
fs = s3fs.S3FileSystem(key='...', secret='...', token='...')
table = pq.read_table(
    's3://fsq-places-portal-us-east-1/warehouses/places/datasets/places_os/data/',
    filesystem=fs
)
```

---

## 8. 版本历史

| 日期 | 变更 |
|------|------|
| 2026-07-29 | 初始版本：验证 catalog 元数据 API，确认 S3 访问阻塞，记录所有陷阱 |
