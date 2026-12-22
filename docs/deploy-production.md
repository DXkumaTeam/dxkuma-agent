# 远程生产部署（Linux + Docker Compose）

本机只承担构建与验收；生产在另一台 Linux 主机上拉 GHCR 镜像运行。首次上线按本文件的
试运行闸门走，跑通 [冒烟清单](smoke-real-platform.md) 后再放开。

## 0. 前提

- 生产主机：Linux amd64，Docker Engine + Compose v2，能出网到 GHCR 与模型网关。
- **已有 PostgreSQL 19 与 Qdrant 1.20.3**（推荐），用 `.env` 的 `DXKUMA_PG_DSN`/
  `DXKUMA_QDRANT_URL` 指向；没有才用 compose 的 `--profile bundled` 自带。
- OneBot 11 实现（NapCat／Lagrange 等）与 bot QQ 已就绪；**优先放同一台机/同一 compose 网络**，
  端口不必对公网开放。
- 一个管理员 QQ 写 `DXKUMA_ADMIN_IDS`；一个测试群用于白名单。
- 仓库包为私有：生产主机需要能读 `packages` 的 GitHub PAT，先 `docker login ghcr.io`。

## 1. 登录并拉镜像（不必取代码）

```bash
echo "$GHCR_PAT" | docker login ghcr.io -u <github-user> --password-stdin
export DXKUMA_IMAGE_TAG=sha-<7位>   # 固定到某个 main 构建，不要用 latest 漂移
docker pull ghcr.io/dxkumateam/dxkuma-agent:$DXKUMA_IMAGE_TAG
```

需要 compose 时只取这两个文件（仓库私有，用已登录的 `gh`；第二个仅受限主机需要）：

```bash
gh api repos/DXkumaTeam/dxkuma-agent/contents/docker-compose.yml \
  -H "Accept: application/vnd.github.raw" > docker-compose.yml
gh api repos/DXkumaTeam/dxkuma-agent/contents/docker-compose.userns.yml \
  -H "Accept: application/vnd.github.raw" > docker-compose.userns.yml
```

不用 compose 也可以（外部 PG/Qdrant 时推荐），见第 4 节 `docker run`。

## 2. 配置 `.env`（600 权限，不入库）

```bash
umask 077 && cp .env.example .env
```

必填/收紧项：

```dotenv
DRIVER=~fastapi
HOST=0.0.0.0
PORT=8080
ONEBOT_V11_ACCESS_TOKEN=<随机长串>
ONEBOT_V11_SECRET=<随机长串，HTTP 上报签名密钥>
DXKUMA_ADMIN_IDS=<管理员QQ>
DXKUMA_TRIAL_MODE=1
ANTHROPIC_BASE_URL=<网关或官方>
ANTHROPIC_AUTH_TOKEN=<token>
DXKUMA_SIDE_MODEL=<旁路模型>
# 旁路可独立走别的 provider/base/key；本地模型（ollama/vllm）可不要 key
# DXKUMA_SIDE_PROVIDER=openai
# DXKUMA_SIDE_API_BASE=http://127.0.0.1:11434/v1
# DXKUMA_SIDE_API_KEY=<独立 key 或 local>
DXKUMA_EMBEDDING_URL=<embedding api_base，OpenAI 兼容端点带 /v1>
# 只写 http://host:port 时 openai/llamacpp 会补 /v1
DXKUMA_EMBEDDING_API_KEY=<key>
# 本地 embedding：provider 用 ollama/vllm/openai 兼容服务，注意 dim 与模型一致
# DXKUMA_EMBEDDING_PROVIDER=ollama
# DXKUMA_EMBEDDING_MODEL=bge-m3
# DXKUMA_EMBEDDING_DIM=1024
# 已有 PG/Qdrant：填实际地址；不填则用 bundled 自带
DXKUMA_PG_DSN=postgresql+asyncpg://<user>:<pass>@<host>:5432/<db>
DXKUMA_QDRANT_URL=http://<host>:6333
# Qdrant 开鉴权时
# DXKUMA_QDRANT_KEY=<key>
# 仅 bundled 模式使用；外部 PG 可留空
POSTGRES_PASSWORD=<随机长串>
# 试运行期的有限上限（1 次=1 点，1k tokens=1 点；0 为无限）
DXKUMA_COST_CAP_REPLY=200
DXKUMA_COST_CAP_PROACTIVE=50
DXKUMA_COST_CAP_REFLECTION=40
DXKUMA_COST_CAP_DELEGATE=40
DXKUMA_COST_CAP_EMBEDDING=500
```

- 外部 PG 需提前建库并授予该账号建表权限；容器入口会按 `DXKUMA_PG_DSN` 自动迁移。
- 外部 Qdrant 在另一台机时，bot 容器要能路由到它（Linux 用主机 IP/内网，Docker Desktop 用
  `host.docker.internal`）；Qdrant 开了鉴权时填 `DXKUMA_QDRANT_KEY`。
- 旁路/embedding 跑在宿主时同理：容器里的 `127.0.0.1` 是容器自己，要用宿主 IP；
  Docker Desktop 用 `host.docker.internal`，Linux 可加 `--add-host=host.docker.internal:host-gateway`。

- 自定义人格：把文件放主机，compose 里挂载并设 `DXKUMA_PERSONA_PATH`；不设用镜像内默认。
- 要抓内网或被 Anthropic 预检挡住/摸不到的站点，在 `.env` 设
  `CLAUDE_CODE_SKIP_WEBFETCH_PREFLIGHT=1`（`1/true/yes/on`）。这个变量必须出现在启动
  环境里，settings 文件的 `env` 块不生效；又因 `setting_sources=[]`，用户
  `~/.claude/settings.json` 里的同名设置也不进 bot。
- 网关不是 `api.anthropic.com` 时，沙盒默认严格白名单会挡住 Bash 出网，需用 `DXKUMA_SANDBOX`
  覆盖 `network.allow`，追加网关主机名。
- `DXKUMA_READ_STATUS` 取决于 OneBot 实现是否推 `typing`/`online` notice；不推就设 0。

### 密钥边界

- `ANTHROPIC_AUTH_TOKEN` 必须进 env 供 CLI 认证；SDK 子进程继承全量 env，Bash 工具
  `printenv` 能读到——按"该会话模型可见"对待，不是只给部署者的秘密。
- 已经做到的：`.env` 600 且 gitignore；镜像不烘 env；`setting_sources=[]` 不读
  `~/.claude`；会话转录已关闭，不落 JSONL。
- 会显示它的地方只有 root 的 `docker inspect <容器>` 与 `docker compose config`；
  应用命令与 audit 都不带 key。
- 缩小暴露面：旁路/嵌入/TTS 各用 `DXKUMA_SIDE_API_KEY`/`DXKUMA_EMBEDDING_API_KEY`/
  `DXKUMA_TTS_API_KEY`，不要回退到主 token。更彻底的做法是主 token 只放自建网关，
  容器 env 只放网关 key；本地模型可无 key。
- 轮换：改 `.env` 重启即生效；怀疑外泄先吊销旧 token 再重启。

## 3. 网络暴露

compose 会把 `PORT` 发布到主机。OneBot 在不同主机时，只对该来源放行端口，并保留 Bearer token；
同一主机同网络时可不发布，直接连 `bot:8080`。OneBot 反向 WS 地址：
`ws://<host>:<PORT>/onebot/v11/ws`，`Authorization: Bearer <token>`，并带 `X-Self-ID`。
适配器同时开放 HTTP 上报入口 `/onebot/v11/`、`/onebot/v11/http`，使用独立的
`ONEBOT_V11_SECRET` 校验 `X-Signature: sha1=...`；不用 HTTP 上报时也应在网络层限制来源，
且生产启动强制要求 token 与 secret 均为非占位值。

## 4. 首次启动

镜像 `linux/amd64`、默认非 root `dxkuma`；主机禁非特权 userns 时叠加
`docker-compose.userns.yml`（见第 4 节末）。启动前按 DSN 自动 `alembic upgrade head`；
多副本时除一个外设 `DXKUMA_SKIP_MIGRATE=1`。

```bash
# 不用 compose（外部 PG/Qdrant）
docker run -d --name dxkuma --restart unless-stopped \
  --security-opt seccomp=unconfined \
  --env-file .env -e DXKUMA_ENV=prod -e HOST=0.0.0.0 \
  -p "${PORT:-8080}:${PORT:-8080}" \
  -v dxkuma-data:/app/data -v dxkuma-claude:/home/dxkuma/.claude \
  ghcr.io/dxkumateam/dxkuma-agent:$DXKUMA_IMAGE_TAG

# 或 compose：外部后端只用 bot；bundled 自带后端
docker compose up -d --no-build bot
docker compose --profile bundled up -d

docker logs -f dxkuma          # 或 docker compose logs -f bot，等 "Application startup complete"
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/
```

从 `docker run` 切 compose：先用 `docker inspect -f '{{json .Mounts}}' dxkuma` 记下原有卷，
在 compose 的 `bot.volumes` 里按同名沿用，停掉旧容器后 `docker compose up -d --no-build bot`。
```

启动失败常见：403（token 不符）、1008（缺 `X-Self-ID`）、启动即退（迁移/PG 连接失败）。

镜像已带 `bubblewrap`（UBI 无此包，构建时取 AlmaLinux 10 同 ABI 官方包并校验
sha256）/`socat`，沙盒默认 `enableWeakerNestedSandbox` 适配非特权容器。

沙盒还要求容器进程能建 user namespace。若主机禁了非特权 userns（报
`bwrap: No permissions to create new namespace` 或 `setting up uid map: Permission
denied`），改用仓库自带的叠加文件（root + `SYS_ADMIN` + 放开 apparmor）：

```bash
docker compose -f docker-compose.yml -f docker-compose.userns.yml up -d --no-build bot
# docker run 等价写法：
#   --user 0 --cap-add SYS_ADMIN \
#   --security-opt seccomp=unconfined --security-opt apparmor=unconfined
```

（非 root 用户 + bwrap setuid 也不够，`capset` 仍会 EPERM；已验证 root 组合可用。）
能改主机时更干净：Debian 系写入 `/etc/sysctl.d` 并 `sysctl -w
kernel.unprivileged_userns_clone=1`，Ubuntu 24.04+ 用
`kernel.apparmor_restrict_unprivileged_userns=0`。CI 只用放宽权限形态验 bwrap 能跑，
不代表生产主机已放行。

## 5. 试运行（白名单）

1. 管理员私聊 `/trial add group <测试群>`。
2. 按 [冒烟清单](smoke-real-platform.md) 第 1–16 项执行；结果回填门 6 验收。
3. 观察 48 小时无异常后，再 `/trial add` 更多会话或临时关 `DXKUMA_TRIAL_MODE`。

## 6. 观察与取证

- `/diagnose`、`/diagnose digest`、`/cost`、`/why`、`/audit` 均只读；首条回复后抓一份
  `/why` 与 `/audit export` 存档。
- 日志：`docker compose logs`；重点 `round_ack`/`commit`/`gate_silent`/`cost_rejected`/
  `callback_dead`。
- SDK 子进程带 `--no-session-persistence`，不落 `~/.claude/projects/*.jsonl`；
  复盘靠 PG 里的 audit/decision 与上述只读命令，不是 CLI 会话文件。
- 每日健康摘要在 `DXKUMA_HEALTH_DIGEST_HOUR`（默认 9）后写一条审计，无触发不写。

## 7. 备份与恢复

- 外部 PG/Qdrant 走已有的备份策略，先确认备份覆盖 `dxkuma` 库与所用 collection。
- bundled 模式每日 `pg_dump -U dxkuma dxkuma` 到异地，Qdrant 卷 `qdrant-data` 与
  `bot-data`/`dxkuma-data` 同步快照。恢复顺序：先 PG，再 Qdrant/数据卷，最后起 bot。
- 审计 30 天自动清理；需要长期留存就先导出 JSONL 再清理。迁入的旧历史按会话版本
  钉住（ADR-0036），会话复活后才进入正常过期。

## 8. 更新与回滚

```bash
export DXKUMA_IMAGE_TAG=sha-<新>
docker compose pull bot && docker compose up -d --no-build bot
```

迁移失败或行为异常时，把 `DXKUMA_IMAGE_TAG` 指回旧 sha 重启；涉及降级迁移的版本先跑
`docker compose run --rm bot /app/.venv/bin/python -m alembic downgrade <rev>`。

回滚前置条件：降级跨越 0039→0038（包括从 0039 直接降级或从 0041/0040 降级，以及目标仍为
0039 的降级，绝对 revision 和 `downgrade -1` 等相对目标均按 Alembic 实际执行步骤解析）时，
执行降级的镜像必须包含当前 `migrations/env.py` 钩子；它会在 0039 删表前把
`job_recovery` 的待恢复正文、发送者、画像与执行身份分批还原为旧版审计转录（重复降级或
分段降级已还原的条目仅在执行身份与规范化恢复负载都相同时不重复写入；同一执行身份但恢复正文或可选字段发生变化时仍可能再次导出），无法识别迁移执行形态、解析降级路径或当前修订时在破坏性迁移前明确失败。不要用旧镜像对 0039 库直接执行
`alembic downgrade 0038`，否则不可变的 0039 降级会直接删表。

0045 升级时校验 0043/0044 新增四列形状（类型、可空、无默认值），旧库存在不兼容同名列会明确失败；0045 是追加迁移，0043/0044 不动。降级 0045 会删除 `pending_cost` 待记账台账，再降级 0044/0043 不保留尚未结算的成本补偿列与委托遗忘版本绑定（结构回滚兼容、旧行保留）。`alembic upgrade head` 按单实例运行（多副本只让一个副本执行），并发执行可能因版本表推进冲突失败，重试失败实例即可。

## 9. 已知限制

- Linux 沙盒为唯一真实目标；沙盒配置 fail-closed，缺网络白名单会拒绝启动。
- 在线/输入 notice 依赖 OneBot 实现推送；不推时对应状态无数据。
- 首次真实平台链路即生产浸泡，协议细节问题按冒烟清单记录，不预先假定通过。
- 单机 compose 是当前推荐形状；多副本需 `DXKUMA_SKIP_MIGRATE=1` 与共享 PG/Qdrant。
- 外部 PG 版本须 19（迁移按此验证）；Qdrant 须 1.20.3。
