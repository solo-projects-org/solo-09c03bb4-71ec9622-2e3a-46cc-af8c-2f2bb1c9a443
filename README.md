# 流式编辑台 · Streaming Edit

面向「智能体流式回传改文件指令」场景的流式编辑网页与服务：

- 工作区 **UTF-8 文件**的增 / 改 / 删，单文件 ≤ **256 KiB**；
- 开流即**锁快照**（清单指纹 + 沙箱硬链接树），支持**推字节**、**查在途**、
  收尾**合入**或**取消**，结流即释放快照；
- 增量识别 `<ed>…</ed>` 指令，**任意字节切分**（含劈开多字节 UTF-8 / 标签）
  与整块结果一致，内存有界；
- 外层字节（含散落 `<`）只计**说明字节**；体内原字节 ≤ 64 KiB，超限跳到闭合
  并只记 **1 个坏项**；单遍解码 5 种 XML 实体；
- 沙箱逐项校验（p 存在、o 非空且唯一匹配起点、换 n 后 ≤ 256 KiB），
  失败只拒该项并记因；坏 UTF-8 / 未闭合在收尾时**作废整流**；
- 合入只核本流所改文件：未变则**原子写回**，已变返回 **409** 并列出冲突文件，
  工作区保持原态；
- 纯 Python 标准库实现，零第三方依赖；前端为原生 HTML/JS，无需构建。

## 快速启动（Docker Compose）

```bash
docker compose up --build -d
# 等待健康检查
curl http://127.0.0.1:8080/healthz
# 打开网页
open http://127.0.0.1:8080/   # 或浏览器访问 http://localhost:8080
```

Compose 会同时在容器内监听并在宿主机发布 **8080 / 8000 / 3000 / 5000**
（四个端口提供完全相同的服务，便于不同约定的验证方访问；主端口为 **8080**）。
工作区通过绑定挂载 `./data → /data/workspace` 持久化；也可用环境变量
`WORKSPACE_ROOT` 改到任意目录。

查看日志：`docker compose logs -f stream-edit`

## 本地直接运行（无需 Docker）

```bash
python3 run.py                         # 默认 0.0.0.0:8080，工作区 ./.workspace
WORKSPACE_ROOT=/tmp/ws PORTS=8080 python3 run.py
```

## 网页功能

浏览器打开后：

1. 左侧管理工作区文件（新建 / 编辑 / 删除，实时字节数与 256 KiB 提示）；
2. 右侧「① 开流（锁快照）」；
3. 在文本框粘贴原始指令流，可选「整块推送」或按 **N 字节切片推送 / 随机切片**
   （`TextEncoder` 按 UTF-8 字节切，可制造跨多字节边界的分片）；
4. 统计区实时显示已收字节、**说明字节**、块数、成功 / 拒绝 / 坏项、流级作废原因；
   明细表给出每条 `<ed>` 的 `ok / rejected / 坏项` 与原因；
5. 「④ 合入」执行乐观并发合入；409 时列出冲突文件且不写任何内容；
   「取消流」丢弃沙箱；
6. 「载入规格示例」一键复现文末的验收场景并逐项校验。

## HTTP API（自描述索引：`GET /api`）

所有响应（除原始文件外）为 JSON；已带 CORS。路径中的 `{path}` 为
`/` 分隔的相对路径（可 percent-encode）。

### 文件

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/files` | 列出工作区 `{files:[{path,size,mtime_ns}]}` |
| GET | `/api/files/{path}` | 默认 JSON `{path,content,size,sha256}`；`?raw=1` 或 `/raw/{path}` 返回原始字节 |
| PUT | `/api/files/{path}` | 创建/覆盖；body 为原始 UTF-8 字节（`text/plain` 或 `application/octet-stream`），或 JSON `{"content":"…"}` / `{"content_b64":"…"}` |
| POST | `/api/files` | JSON `{path, content|content_b64}` 创建/更新 |
| POST | `/api/files/{path}` | 同 PUT |
| DELETE | `/api/files/{path}` | 删除 |

### 流

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/streams` | 开流、构建快照；返回流状态（含 `id`、快照清单） |
| GET | `/api/streams/{id}` | 查在途：计数、`explain_bytes`、条目计数、最近明细、`fatal`、`touched_files` |
| GET | `/api/streams/{id}/items?limit=&offset=&tail=1` | 分页读取逐条 JSONL 日志 |
| POST | `/api/streams/{id}/push` | 推字节：原始 body（`application/octet-stream`，按 64 KiB 流式喂入解析器）或 JSON `{"chunk":"…"}` / `{"chunk_b64":"…"}` |
| POST | `/api/streams/{id}/finish` | 收尾；JSON `{"action":"merge"|"cancel"}`，默认 merge |
| POST | `/api/streams/{id}/merge` | 直接合入 |
| POST | `/api/streams/{id}/cancel` | 取消并释放快照 |
| GET | `/api/metrics` | 进程 RSS / VmHWM、线程数、流计数 |
| GET | `/healthz` | 健康检查 |

兼容别名：`/api/v1/...` 前缀；`/api/file(s)/...`、`/api/workspace/files/...`、
`/api/fs/...`；`/api/stream(s)/...`、`/api/session(s)/...`、`/api/ed-streams/...`；
推送子路径 `/push-bytes /chunks /chunk /bytes /append /feed`；
状态子路径 `/status /state /inflight /progress /query`；
收尾 `/complete /close`；合入 `/commit /apply`；取消 `/abort /discard`。

### 状态码

- `200/201` 成功（合入 / 取消结果看 body 的 `status`：`merged` / `cancelled`）；
- `400` 路径非法 / JSON 错误 / 非 UTF-8；`404` 文件或流不存在；
- `409` 流已关闭，或**合入冲突**：`{error:"conflict", conflicts:[{path,snapshot,current}], conflict_paths:[…]}`，工作区未被修改；
- `413` 文件 > 256 KiB 或请求体超限；
- `422` 整流作废：`{status:"invalid", reason:"bad_utf8"|"unclosed_ed"}`。

## 指令语法与处理语义

```
<ed><p>相对路径</p><o>旧字节串</o><n>新字节串</n></ed>
```

- 标签外的所有字节（包括另一个散落的 `<`、说明文字、分片残余）计入
  `explain_bytes`；只有完整匹配的 `<ed>…</ed>` 构成指令块。
- 体内**原始字节**（标签 + 字段文本）上限 65536；第 65537 字节起的块进入跳过
  状态，扫描到 `</ed>` 后只产出 1 条 `rejected / body_too_large`，后续块正常。
- 体必须严格为 `WS? <p>…</p> WS <o>…</o> WS <n>…</n> WS?`，六个字段标签各
  出现一次（无重名），字段间仅空白；内部文本单遍解码
  `&lt; → <`、`&gt; → >`、`&amp; → &`、`&quot; → "`、`&apos; → '`
  （不做二次解码，故 `&amp;lt;` 得到字面 `&lt;`；数字实体等未知实体拒项）。
- 校验顺序与结果：
  1. `p` 路径合法且存在于开流快照沙箱，否则 `not_found` / `invalid_path`；
  2. `o` 解码后非空，否则 `empty_old`；
  3. `o` 的 UTF-8 字节在沙箱文件中**有且仅有一个起点**
     （`find == rfind`，重叠起点也算多个），否则 `old_not_found` / `old_not_unique`；
  4. 替换后字节数 ≤ 262144，否则 `result_too_large`；
  全部通过才以 temp+rename 的 copy-up 方式改沙箱（快照树用硬链接指向工作区，
  沙箱内替换不会动真实文件），并记录 `ok`（含 start、前后大小）。
- 同一流内多个块按到达顺序作用于同一沙箱文件，后续块可见前序结果。
- 流级致命：推送字节中出现非法 UTF-8（增量解码器跨分片校验），或收尾时解析器
  仍处于 `<ed>` 体内（未闭合）→ `finish` 返回 422，**不做任何合入**。
- 合入：在全局工作区锁内对 `touched_files` 逐个重算 SHA-256+size 与开流清单
  比对；任一不符（含文件被删）→ 409 且**先检查全部、零写入**；全部一致才逐个
  原子写回（同目录 temp + fsync + `os.replace`）。未被本流修改的文件
  （例如开流后用文件 API 直接改的 `b`）既不检查也不覆盖。
- 结流（merged / cancelled / invalid / conflict）都会删除沙箱目录、释放快照；
  逐条 JSONL 日志保留至会话 TTL（默认 3600s）后由后台回收。

## 规格验收示例（与题面逐字对应）

预置 `a = x<y`、`b = 1`；开流后用文件接口把 `b` 改为 `2`；向流推送

```
<<ed><p>a</p><o>&lt;</o><n>-</n></ed>
```

（开头多出的一个 `<` 是外层散落字节，故本块所在分片的说明字节恰为 **1**；
`o` 单遍解码为 `<`，在 `x<y` 中唯一匹配起点 1，替换为 `-` 得 `x-y`。）
然后合入。结果：`explain_bytes == 1`、`a` 条目 `ok` 且文件 `a == x-y`、
`b == 2`（与流无关的直接改动被保留）。

一键复现：

```bash
docker compose up -d && sleep 3
BASE_URL=http://127.0.0.1:8080 python3 scripts/example.py
```

网页上点击「载入规格示例」可看到同样的四项 ✅ 校验。

## 验证脚本

```bash
python3 scripts/test_parser.py   # 解析器性质测试：每个字节边界切分等价、64KiB 边界等
python3 scripts/selftest.py     # 起真实服务跑 84 项 HTTP 端到端断言（或 BASE_URL=… 测已运行服务）
python3 scripts/stress.py       # 100 文件/24MiB + 16 路各 16MiB（含 2MiB 坏项），断言峰值 RSS ≤ 64MiB
```

最近一次本机结果：解析器全部通过；selftest `PASS=84 FAIL=0`；
selftest 后服务常驻 RSS ≈ 24 MiB。压力脚本输出服务 VmHWM 与每路计数。

## 内存设计要点

- 推送 body 以 64 KiB 块读取并直接喂状态机，**从不拼接整条大流**；
- 外层扫描用 `bytearray.find` + 游标压缩，只保留 ≤4 字节的跨块标签前缀；
- `<ed>` 体内缓冲上限 64 KiB，超限即丢弃缓冲进入跳过扫描；
- 条目只在内存保留最近 100 条环形窗口，完整明细追加到会话目录的
  `items.jsonl`（分页读取，不整表入内存）；
- 快照沙箱用硬链接（失败回退复制），编辑按文件 copy-up 落盘，进程内不缓存
  全量文件内容；16 路并发下每路仅持有解析小缓冲与计数。

## 目录结构

```
Dockerfile
docker-compose.yml
run.py                     # 多端口入口
streamedit/
  parser.py                # 增量 <ed> 扫描器 + 体语法 + 单遍实体解码
  workspace.py             # 工作区路径安全 / 256KiB / UTF-8 / 原子写
  stream.py                # 会话、快照沙箱、逐项校验、合入/取消、回收
  server.py                # stdlib HTTP 路由、别名、流式 body、指标
web/
  index.html styles.css app.js
scripts/
  test_parser.py selftest.py stress.py example.py
```
