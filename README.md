# 客服回复流式网关

aiohttp 实现的流式回复网关：本地逐 token 生成客服回复，通过 SSE 推送到网页；
支持**跨片段停词截断**、**一次只生成一条回复**、**暂停接收但不暂停生成**、**恢复后按序补齐且每段只出现一次**，
以及**生成器报错后用原请求补跑、核对已发送前缀并只追加新正文**。

```
.
├── app/
│   ├── server.py          # aiohttp 应用、任务队列、单 worker、SSE
│   ├── stopword.py        # 跨片段停词过滤器 + 补跑前缀核对器
│   ├── generator.py       # 本地逐 token 生成器（离线、确定性）
│   └── static/index.html  # 网页：填停词、发起生成、暂停/恢复接收
├── tests/                 # pytest 单元 + 集成测试
├── scripts/
│   ├── live_check.py      # 对运行中的服务做端到端检查
│   └── ui_check.mjs       # 无浏览器跑网页脚本的逻辑检查（Node）
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8080
```

可用环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GATEWAY_PORT` | `8080` | 宿主机端口 |
| `TOKEN_DELAY_MS` | `35` | 本地生成器每个 token 的间隔，便于观察流式效果 |

不用 Docker 时：

```bash
pip install -r requirements.txt
python -m app.server          # PORT=8080 TOKEN_DELAY_MS=35
```

## 演示补跑（从网页选择）

网页“演示情形”下拉框可选：

| 选项 | 效果 |
| --- | --- |
| 正常生成（不报错） | 普通流式生成。 |
| 首轮报错 → 补跑对齐 | 本地生成器第 7 个 token 后抛错；网关用**原请求、原任务**补跑，补跑用**不同分片**重新切分同一段正文。前缀逐字核对一致后立刻续发，只追加新正文。 |
| 首轮报错 → 补跑前缀有出入 | 补跑把第 6 个字符改掉，前缀核对到该字符时发现出入：保留已进缓冲的正文，在原卡片标“已中断”，随后处理队列里的下一条。 |

对应接口字段：`POST /api/jobs` 接受 `"demo": "aligned" | "mismatch"`（仅本地生成器）。

## 行为约定

1. **单条生成**：所有请求进入 FIFO 队列，由唯一 worker 串行处理，页面上其余任务显示“排队中”。
2. **跨片段停词**：每个 token 都经过有状态的过滤器。只有当一段后缀**确定不可能**再组成停词时才立即送出；
   可能是停词前缀的后缀被暂时扣住，自然结束时补发。
3. **命中停词**：从停词第一个字符起的文字一律不发送；服务端**立即停止向生成器取新 token**，
   与自然结束一样释放 worker，下一条排队任务马上开跑。
4. **暂停接收**：暂停只作用于 SSE 投递。生成继续跑完并写入任务缓冲区；
   恢复后从断开处按序补齐，事件带递增 `seq` 与片段 `index`，网页据此去重，保证每段只显示一次。
5. **断线/刷新**：`EventSource` 自动带 `Last-Event-ID` 重连；也可用 `?after=<seq>` 手动续传。
6. **生成器报错 → 一次补跑**：生成中途报错时，网关用**原请求**重跑同一任务（不新建任务、不重置游标），
   `seq` 继续递增，并插入一条 `retry` 事件。补跑照常重放原停词；其“可发正文”与 SSE 缓冲区里已发送的正文
   **逐字核对**（页面暂停接收时同样以缓冲为准）。前缀一致后**立刻流式续发，只追加新正文**。
   核对器只记一个事件下标和一个字符偏移，额外内存不随旧正文增长。
7. **补跑失败即中断**：前缀有出入、补跑在对齐前结束、补跑再次报错，都**保留已进缓冲的正文**，
   以 `reason=error, interrupted=true` 结束，网页在原卡片标明中断位置；worker 随即处理队列里的下一条回复。

### HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/jobs` | `{"prompt": "...", "stop_words": ["..."]}`；`stop_words` 也接受换行/逗号分隔的字符串 |
| `GET` | `/api/jobs/{id}` | 状态：`state`、`paused`、`reason`、`matched`、`chunk_count`、`attempts`、`retry_outcome`、`interrupted` 等 |
| `GET` | `/api/jobs/{id}/events` | SSE：`start` / `chunk` / `retry` / `done`，每事件带 `id: <seq>` |
| `POST` | `/api/jobs/{id}/pause` | 暂停投递（生成继续） |
| `POST` | `/api/jobs/{id}/resume` | 恢复投递并补齐 |
| `GET` | `/healthz` | 健康检查 |

停词按**字面、区分大小写**匹配；空字符串停词会在生成第一个 token 前命中，整条回复都不发送。

## 测试

```bash
python -m pytest                                  # 单元 + 集成（aiohttp test server）
python -m app.server &                            # 或 docker compose up
python scripts/live_check.py http://127.0.0.1:8080
node scripts/ui_check.mjs http://127.0.0.1:8080   # 可选：网页逻辑
```
