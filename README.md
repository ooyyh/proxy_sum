# 满血版代理池（proxy_sum）

在**真实服务器 / 机器**上运行的代理池：18 个源自动抓取 → 异步高并发 TCP 握手测活 → **家宽 / 机房 / 垃圾** 三池 + 国家/地区分类 → REST API + 管理面板。

用 Docker 一条命令就能跑，SQLite 持久化，默认 300 并发、2000 条/轮。

> 和 Workers 版（[proxy_sum_workers](https://github.com/ooyyh/proxy_sum_workers)）的区别：没有 50 subrequest / 1000 KV 写限制，吞吐由机器和出口带宽决定。

---

## 特性

- **真正高并发**：`asyncio` + 信号量，默认 300 并发，单轮 2000 条
- **严格测活**：HTTP `CONNECT` + 端到端 `GET /generate_204` 必须 204；SOCKS5 完整握手；SOCKS4 `0x5A`
- **三池分类**：`ip-api.com` 的 `hosting` 字段 + ASN/ISP 关键词 → 家宽 / 机房；失败进垃圾池
- **地区分类**：每条存活带国家码（ISO 两字母），API/面板可按地区筛选
- **容错**：连续失败 3 次才踢出存活池；存活 TTL 12h、垃圾 TTL 12h
- **持久化**：SQLite（WAL），重启不丢池子
- **管理**：登录页 + HttpOnly Cookie，管理员可触发测活、导入、删除、清空垃圾池
- **Docker**：多阶段构建 + healthcheck + compose

## 架构

```
FastAPI (uvicorn)
  ├─ 后台 scheduler loop（每 REFRESH_SECONDS 秒）
  │    ├─ 每 FETCH_EVERY 轮抓 1 个源 → candidates 表
  │    ├─ 选批：到期存活复测 + rowid 游标扫新候选
  │    ├─ asyncio.gather × 300 并发测活
  │    ├─ 新存活 → ip-api 批量分类（家宽/机房 + 国家码）
  │    └─ 写 alive / junk（容错 3 次、TTL、上限）
  ├─ REST API（/api/*，需 token）
  └─ 单页面板（/，登录后可见）
```

## 快速开始（Docker）

```bash
git clone https://github.com/ooyyh/proxy_sum.git
cd proxy_sum

# 改掉默认 token
echo 'ADMIN_TOKEN=你的强密码' > .env

docker compose up -d --build

# 打开 http://服务器IP:8080
```

数据落在 `./data/proxy.db`，删掉即重置。

### 不用 Docker

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
mkdir -p data
DB_PATH=./data/proxy.db ADMIN_TOKEN=你的密码 \
  uvicorn app.main:app --host 0.0.0.0 --port 8080
```

## 配置

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `ADMIN_TOKEN` | `change-me-admin-token` | 管理员 token（登录/接口） |
| `PORT` | `8080` | 监听端口 |
| `DB_PATH` | `/data/proxy.db` | SQLite 路径 |
| `REFRESH_SECONDS` | `60` | 每轮间隔 |
| `BATCH_SIZE` | `2000` | 每轮测活条数 |
| `CONCURRENCY` | `300` | 并发 socket 数 |
| `TIMEOUT_SEC` | `4` | 单条超时 |
| `FETCH_EVERY` | `6` | 每 N 轮抓一次源 |
| `CLASSIFY` | `1` | 是否判定家宽/机房 + 国家 |
| `ALIVE_TTL_HOURS` | `12` | 存活保留 |
| `JUNK_TTL_HOURS` | `12` | 垃圾保留 |
| `ALIVE_TOLERANCE` | `3` | 连续失败几次才踢出 |
| `MAX_ALIVE` / `MAX_JUNK` | `5000` | 池上限 |
| `MAX_SOURCE_CHARS` | `2000000` | 单源解析字符上限 |
| `COOKIE_SECURE` | `0` | HTTPS 反代后设为 1 |

## API

| 端点 | 说明 |
|---|---|
| `GET /api/stats` | 三池计数、地区分布、成功率 |
| `GET /api/list?pool=datacenter&country=US&limit=50` | 池内列表（延迟升序） |
| `GET /api/list?pool=junk` | 垃圾池 |
| `GET /api/list?pool=candidates` | 候选样本 |
| `GET /api/random?pool=residential&n=5` | 随机取 |
| `GET /api/export?format=txt&country=JP` | 导出 |
| `GET /api/check?p=1.2.3.4:8080&t=http` | 单条即时测活 |
| `GET /health` | 健康检查（公开） |

### 管理员（Bearer / Cookie）

```bash
TOKEN=你的密码
curl -X POST "http://127.0.0.1:8080/api/admin/run?batch=5000" \
  -H "Authorization: Bearer $TOKEN"
```

| 端点 | 说明 |
|---|---|
| `POST /api/admin/verify` | 校验 token |
| `POST /api/admin/run?batch=2000` | 立即跑一轮 |
| `POST /api/admin/import` | body 为 `ip:port` 文本 |
| `POST /api/admin/delete?p=ip:port&pool=...` | 删除单条 |
| `POST /api/admin/clear-junk` | 清空垃圾池 |
| `POST /api/admin/reset?what=cursor\|junk\|all` | 重置 |

## 性能参考

| 机器 | 并发 | 单轮 2000 条耗时 |
|---|---|---|
| 1 vCPU / 1G | 300 | 约 30–60s |
| 2 vCPU / 2G | 500 | 约 20–40s |

免费代理本身存活率 2–8%，按 2000 条/分钟计算，一天可测 ~280 万条，池子会很快被筛出来。

## 目录

```
app/
├── main.py       FastAPI 路由 + 登录 + 管理
├── scheduler.py  后台循环
├── checker.py    asyncio TCP 测活
├── classify.py   家宽/机房 + 国家码
├── sources.py    18 源 + 正则/JSON 解析
├── db.py         SQLite（WAL）
└── config.py     环境变量
static/index.html 面板
Dockerfile / docker-compose.yml
```

## 免责声明

仅用于协议研究与个人学习。请遵守目标站点条款与当地法律，不要用于商业转售或滥用。

## License

MIT