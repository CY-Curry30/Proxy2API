# Proxy2API

Proxy2API 是一个基于 sing-box 的代理池管理工具。

目标是把大量上游节点统一成稳定的本地 HTTP/SOCKS5 代理入口，同时支持按节点独立端口访问。

## 当前能力

- 运行模式：`pool`、`multi-port`、`hybrid`。
- 实际构建的上游协议：`vmess`、`vless`、`trojan`、`ss/shadowsocks`、`hysteria2/hy2`、`socks5/socks`、`http/https`、`anytls`、`tuic`。
- 节点来源：
  - `shared.yaml` 的 `nodes`
  - `nodes_file`（每行一个 URI）
  - `subscriptions`（支持 Base64/纯文本/Clash YAML 解析）
- 自动健康检查、失败熔断和黑名单恢复。
- 拨号失败自动重试：节点拨号失败时自动切换到另一个健康节点重试（可配置次数）。
- 端口稳定（multi-port/hybrid）：每个节点按 URI 稳定标识（忽略名称与参数顺序），订阅刷新或重启后保持同一本地端口（持久化到各项目目录的 `node_ports.json`）。
- 粘性代理：可选的独立端口，按来源 IP 把客户端固定绑定到同一上游节点，保持出口 IP 稳定，与轮询的 pool 入口共存（仅 pool/hybrid 模式）。
- Web 管理面板 + API：
  - 节点状态/探测
  - **配置备份导出与导入**（项目级或全量：项目配置、节点、端口映射、订阅与缓存、节点状态、流量统计）
  - **手动拉黑/解封节点**：拉黑支持定时或永久（小黑屋）；单个和批量“解封”均会解除这两种限制，永久状态的变更按项目保存，重启后仍然有效。
  - 项目运行设置（`external_ip`、`probe`、`skip_cert_verify`、监听/节点池/粘性配置）
  - 节点配置增删改查 + 重载
  - 全局按订阅定时更新，并将结果同步到使用该订阅的项目
  - 系统设置页内的**实时日志控制台**
- 节点域名解析使用系统 DNS，并显式配置核心的默认域名解析器。
- **可配置日志轮转**，支持大小限制、备份数量和压缩。

## 多项目隔离

管理面板使用一个全局监听端口。节点定义和订阅定义独立保存在 `shared.yaml`，并被所有项目共用。从任一项目编辑共享源都会写入同一文件。每个项目拥有独立的 sing-box 实例、订阅管理器、节点缓存、端口映射、运行状态数据库和代理池状态。全局更新完成后，使用该订阅的运行中项目会同步节点、订阅状态、额度和到期时间。已停止的项目在下次启动时补齐。项目手动更新取得的节点和订阅状态只应用于当前项目。

首次升级时无需手工迁移：程序会从 `-config` 指定的现有配置提取共享源，并把原运行设置迁移为 `default` 项目：

```text
config.yaml                         # 可选的旧配置迁移源，迁移完成后可删除
shared.yaml                         # 独立的共享节点和订阅定义
projects.yaml                       # 全局管理配置和项目清单
projects/<project-id>/project.yaml  # 项目运行配置
nodes.txt                           # 共享源的兼容节点缓存
projects/<project-id>/nodes.txt
projects/<project-id>/node_ports.json
projects/<project-id>/.subscription-cache.json
projects/<project-id>/.proxy2api-state.db
```

启动时优先加载 `-config` 所在目录的 `projects.yaml`。当 `shared_sources_migrated: true` 时，全局设置以 `projects.yaml` 为准，共享源读取 `shared.yaml`，项目设置读取各自的 `project.yaml`，不再读取或校验旧 `config.yaml`。迁移完成后可以删除旧文件，原有启动命令仍然有效；`-config` 的路径仍用于定位工作区目录。没有工作区和旧配置时会自动初始化空工作区；存在旧配置时仍兼容迁移。已迁移工作区缺少 `shared.yaml` 会报错，不会用旧配置重新生成共享源。

全局配置包括管理面板的 `enabled`、`listen`、`password`、日志输出和轮转策略，以及项目名称、启用状态和自动启动策略。共享源配置包括 `nodes` / `nodes_file`、`subscriptions`、按订阅 URL 保存的 `subscription_updates` 和**全局**订阅关闭状态。代理模式、入口端口和认证、节点池、粘性入口、`probe`、外部 IP 与证书策略，以及项目自己的订阅关闭状态，均跟随项目。

管理面板仅在新建/编辑项目时显示项目 ID，其他页面使用项目名称。各项目的探测目标、探测间隔、探测超时和并发数统一在“节点配置”页面管理。在“添加／编辑订阅”弹窗中开启“全局自动更新”后可设置更新间隔，默认 `24h`（最短 `5m`）。全局列表显示每条订阅的下次自动更新时间。两个视图均可手动更新单条、所选或全部订阅。每条手动更新成功的订阅从本次成功时间起，经过一个完整间隔再由全局自动更新。手动更新失败的订阅沿用原计划，批量更新的失败项保留选中。

在全局或项目视图添加订阅时，全局目录会立即获取该订阅的节点，并同步到勾选的项目。关闭自动更新时也会执行这次获取。首次获取失败会保留订阅地址，可在列表中点击“更新”重试。

订阅 URL 和节点定义只维护一份。每个项目独立保存订阅缓存、最后更新时间、订阅关闭状态、节点健康状态和黑名单计时器。仅在管理面板中切换项目不会抓取订阅或触发探测。修改共享节点或订阅定义后，运行中的项目会重载共享目录。旧版项目更新计划首次升级时迁移到全局，由全局按订阅执行。同一订阅存在多个已启用周期时保留最短周期。显式重启项目时会在恢复本项目状态后重新验证节点，各项目独立保存探测结果。

节点监控列表的“流量”统计本程序通过该节点实际读写的 TCP / UDP 字节数，显示累计总量及上传、下载明细。订阅状态列表的“节点流量”保留订阅返回的用量与总额度；“使用流量”显示本程序使用该订阅的累计用量。项目视图仅统计当前项目，全局视图汇总所有项目，包括已停止项目。

本地累计用量保存在各项目的状态数据库中，每秒批量写入，正常关闭时刷盘，重启后继续累计；节点移除、订阅刷新和备份恢复均保留已记录的用量。此统计从启用该功能后开始，升级前的流量无法按节点或订阅追溯。

在“系统设置 → 流量历史”点击“删除流量历史数据”，确认后可清空所有项目（含已停止项目）的日／月流量、节点累计流量和订阅使用流量，后续流量从零重新累计。订阅返回的用量与额度不属于本地历史统计，清空操作不会更改这些数据。

项目 ID 只能包含小写字母、数字、`-` 和 `_`。所有代理入口及项目内部流量 API 端口都会统一检查；冲突时只拒绝当前项目操作，不会调整或停止其他项目。通过管理面板删除任意项目（包括默认项目）时，可以选择仅将其移出清单并保留数据，或同时删除标准项目目录；默认保留本地文件。`shared.yaml` 位于项目目录之外，两种删除方式都不会删除共享节点和订阅。项目清单允许为空；空清单中新建的第一个项目会自动成为新的默认项目。

## 快速开始

### 1）单文件启动

将 `Proxy2API.exe` 放到可写目录中，双击或执行：

```powershell
.\Proxy2API.exe
```

使用 `-port` 指定管理面板端口，例如：

```powershell
.\Proxy2API.exe -port 8080
```

未指定 `-port` 时始终使用 `9091`；指定时覆盖配置文件中的管理端口，保留原监听 IP。端口范围为 `1-65535`。此参数可与 `-config` 同时使用。

首次运行自动创建 `projects.yaml` 和 `shared.yaml`，无需预先准备 `config.yaml`、节点文件或项目目录。浏览器打开 `http://127.0.0.1:9091`，在管理面板添加节点或订阅，再创建项目。新工作区默认仅监听本机、无管理密码；可在系统设置中调整监听地址和密码。没有配置节点时管理面板仍可正常使用。

未传 `-config` 时，优先使用当前工作目录中已有的 `projects.yaml`、`config.yaml` 或 `shared.yaml`；没有这些文件时，工作区保存在 EXE 所在目录。显式传入 `-config 路径/config.yaml` 可指定工作区目录，该目录不存在时会自动创建。后续启动会继续使用已保存的设置。若要导入旧部署，将原有 `config.yaml` 及其引用的节点文件一起放入工作区即可。

### 2）启动

Docker：

```bash
docker compose up -d
```

本地运行：

```bash
go run -tags "with_utls,with_quic,with_clash_api" . -config config.yaml
```

## 最小配置示例（Hybrid）

```yaml
mode: hybrid

listener:
  address: 0.0.0.0
  port: 2323
  username: user
  password: pass

pool:
  mode: latency       # latency / success / random / balance / sequential
  failure_threshold: 3
  blacklist_duration: 30m
  retry_enabled: true # 拨号失败时切换到另一节点重试
  retry_attempts: 3   # 每个请求的最大拨号次数

management:
  enabled: true
  listen: 0.0.0.0:9091
  password: ""

probe:
  target: https://www.google.com/generate_204
  interval: 1h
  timeout: 1m50s
  concurrency: 32

dns:
  server: 223.5.5.5
  port: 53
  strategy: prefer_ipv4

nodes_file: nodes.txt
```

服务启动时不会自动探测节点。节点初始显示为“未测试”，需在 WebUI 手动探测；启用周期探测后，首次自动探测在 `probe_interval` 到期时执行。

## 粘性代理（可选，仅 Pool/Hybrid 模式）

开启后会额外监听一个独立端口（默认 `listener.port + 1`，即 `2324`），与原 `2323` 端口共存。粘性入口可通过监控面板指定出口节点；未指定时默认选择最低延迟节点，再按**来源 IP** 保持绑定。原主入口始终按 `pool.mode` 调度，不受粘性入口的指定节点影响。监听地址与认证复用 `listener` 配置。

```yaml
sticky:
  enabled: true
  port: 2324    # 留空或 0 则默认为 listener.port + 1
  fixed_node: "" # 可选；留空时选择最低延迟节点
```

## DNS 解析说明

节点域名解析沿用系统 DNS 与 hosts 设置。程序为 sing-box 1.14 显式生成 `local` 类型的 DNS 服务器，并将其指定为默认域名解析器；现有项目配置无需新增核心 DNS 字段。

如果日志中出现 `lookup <domain>: empty result`，请检查运行主机的 DNS 配置及该节点域名是否可正常解析。

## 运行模式

- `pool`：所有节点共享一个本地 HTTP/SOCKS5 入口。
- `multi-port`：每个节点一个独立本地 HTTP/SOCKS5 端口。
- `hybrid`：同时启用 pool + multi-port。

## 节点来源行为

- 配置了 `subscriptions` 时：
  - 项目启动时读取本地缓存，并应用停机期间的全局更新结果
  - 通过 WebUI 的“更新”按钮或刷新 API 手动抓取订阅。为 URL 开启 `subscription_updates.<URL>.enabled` 后，全局目录按该订阅的 `interval` 定时抓取。订阅 `priority` 默认 `0`，作为全局默认值。项目可用 `subscription_priority_overrides` 按 URL 覆盖，节点配置页面可按稳定节点 ID 单独覆盖订阅节点优先级。优先级依次采用单节点覆盖、项目订阅覆盖、全局订阅优先级。手动节点默认 `0`，项目节点来源可用 `node_priority_overrides` 设置项目级单节点覆盖。`pool.mode: success` 每级增加 `0.01` 调度分；其他模式优先使用最高优先级的可用节点，再按该模式分配同级节点
  - `nodes_file` 作为手动/定时订阅更新后的节点写入路径
  - 可通过 `subscription_refresh.fetch_concurrency` 调整订阅抓取并发数（默认 16，最大 32）
- **订阅开关的两级作用域**：
  - 在订阅配置页切到「全局」后关闭订阅，`shared.yaml` 的 `disabled_subscriptions` 会记录这次**全局关闭**。所有项目一同关闭该订阅，恢复时需在全局手动开启。
  - 项目自己的 `disabled_subscriptions`（写入 `projects/<id>/project.yaml`）只关闭**当前项目**，其他项目不受影响，同样只能手动开启。
  - `auto_disabled_subscriptions` 记录由「到期 / 流量用尽」规则自动关闭的订阅。这类关闭无需手动干预：订阅更新后若流量已重置或已续期，会自动重新开启。
  - 手动关闭优先于自动关闭：手动关闭的订阅即使元数据已到期，也不会被自动重新打开。
- `nodes`（内联节点）只要存在就会参与运行。
- **多来源节点合并**：当同时配置 `nodes` 和 `subscriptions` 时：
  - 内联节点（`shared.yaml` 中的 `nodes`）和订阅节点会合并使用
  - 订阅更新时会保留内联节点，不会覆盖
  - 节点顺序：内联节点在前，订阅节点在后
  - 各节点的来源标识（inline/subscription）会在管理界面中显示
- **端口稳定**（multi-port/hybrid）：节点按 URI 稳定标识（忽略名称与参数顺序），订阅改名或重排都保持同一本地端口；分配结果保存到项目目录的 `node_ports.json`，重启后自动恢复。删除该文件可强制重新分配。

## 协议支持注意事项

运行时真正支持的协议：

- `vmess`
- `vless`
- `trojan`
- `ss` / `shadowsocks`
  - 支持 SIP002：`ss://base64(method:password)@server:port#name`
  - 支持旧格式：`ss://base64(method:password@server:port)#name`
- `hysteria2` / `hy2`
- `socks5` / `socks5h` / `socks`
- `http` / `https`
- `anytls`
- `tuic`

订阅解析阶段可能识别到更多 URI 前缀（兼容输入），但不在上述列表中的协议会在构建阶段被跳过。

## 管理 API（核心）

- `POST /api/auth`
- `GET|POST /api/projects`
- `GET|PATCH|DELETE /api/projects/{project_id}`（删除时可传 `?delete_data=true` 同时删除标准项目目录；省略或传 `false` 时保留；共享配置始终保留）
- `POST /api/projects/{project_id}/start|stop|reload`
- `/api/projects/{project_id}/...`（项目级状态、探测、黑名单、设置、流量和日志接口）
- `GET|POST|PUT|DELETE /api/nodes/config[...]`（共享节点定义；添加／编辑支持节点 `priority`，手动节点默认 `0`；订阅节点优先级按稳定节点 ID 保存覆盖；任一项目的写操作都落到 `shared.yaml`）
- `GET|POST|PUT|PATCH|DELETE /api/subscriptions`（共享订阅定义；添加／编辑支持 `auto_update`、`refresh_interval` 和 `priority`，优先级默认 `0`；`PATCH` 用于开启/关闭订阅，`scope: "global"` 关闭所有项目，`scope: "project"` 只关闭当前项目）
- `GET|PUT /api/system/settings`（全局管理面板和日志配置）
- `GET|PUT /api/settings`（当前项目运行配置的兼容 API）
- `GET /api/nodes`
- `GET /api/nodes/online`（仅返回当前在线节点的端口、延迟、IP 和地域等信息）
- `POST /api/nodes/{tag}/probe`
- `POST /api/nodes/{tag}/release`（同时解除定时和永久拉黑；批量接口 `/api/nodes/batch` 的 `release` 操作行为相同）
- `POST /api/nodes/{tag}/blacklist`（可选 JSON：`{"duration":"1h"}`）
- `POST /api/nodes/probe-all`（SSE）
- `GET|PUT|DELETE /api/sticky/fixed-node`（指定粘性入口出口；清空后恢复最低延迟选择）
- `GET /api/export`（导出节点代理 URI 文本，`?all=true` 含不可用节点）
- `GET /api/backup?project={id}`（导出单个项目的完整数据：项目配置、节点、端口映射、订阅与订阅节点缓存、节点状态、每日流量）
- `GET /api/backup?scope=all`（导出工作区设置 + 共享节点/订阅 + 全部项目）
- `POST /api/backup/import?mode=overwrite|skip`（导入上述 JSON；请求体为 `{"mode":"overwrite","bundle":{...}}`，也接受裸备份文档。共享节点与订阅只合并、不删除；项目数据按备份还原，端口冲突时自动改分配到空闲端口）
- `GET /api/subscription/config`（订阅列表与各自更新计划；旧的全局 `PUT` 不再接受）
- `PUT /api/subscriptions/settings`（必须包含 `url`，以及该订阅的 `enabled`、`interval`）
- `POST /api/subscriptions/refresh?scope=global` 手动更新全局订阅并同步关联项目。`POST /api/projects/{project_id}/subscriptions/refresh` 手动更新指定项目。请求支持单个 `url` 或批量 `urls`，省略时更新当前范围内的全部订阅。响应包含成功数、失败数和失败 URL，项目同步错误由 `sync_error` 返回。
- `GET|POST /api/subscription/status|refresh`
- `POST /api/reload`

### 异步操作

节点探测、节点增删改/导入、订阅刷新与修改、项目启停/重载、设置保存等可能耗时的写操作默认异步执行。接口会立即返回 `202 Accepted`，响应中包含 `task_id`、`status_url`、`events_url` 和 `cancel_url`；通过 `GET /api/tasks/{task_id}` 轮询状态，或连接 `GET /api/tasks/{task_id}/events` 接收 SSE 进度。

需要兼容旧的同步请求时，在 URL 添加 `?wait=true`，或发送 `Prefer: wait` 请求头。任务队列有界，队列满时返回 `429`，任务状态仅保留在当前进程内。

未带项目前缀的旧接口继续操作 `default_project`，用于兼容已有脚本；没有项目时返回 HTTP 503，项目清单和系统设置接口仍然可用。

`management.password` 为空时，Web/API 不要求登录。

Python 调用示例：

```python
from urllib.parse import quote

import requests

base = "http://127.0.0.1:9091"
session = requests.Session()

# 配置了 management.password 时需要先登录；未配置时删除此行即可。
session.post(f"{base}/api/auth", json={"password": "your-password"}).raise_for_status()

nodes = session.get(f"{base}/api/nodes/online").json()
tag = nodes["nodes"][0]["tag"]

# 项目级状态必须带项目 ID；A、B 可分别拉黑同一共享节点。
session.post(
    f"{base}/api/projects/a/nodes/{quote(tag, safe='')}/blacklist",
    json={"duration": "1h"},
).raise_for_status()
session.post(f"{base}/api/projects/b/nodes/{quote(tag, safe='')}/blacklist", json={"duration": "30m"}).raise_for_status()
session.post(f"{base}/api/projects/a/nodes/{quote(tag, safe='')}/release").raise_for_status()

# 指定粘性入口出口；DELETE 恢复最低延迟选择。
session.put(f"{base}/api/sticky/fixed-node", json={"tag": tag}).raise_for_status()
session.delete(f"{base}/api/sticky/fixed-node").raise_for_status()
```

## 重要运行说明

- 重载（`/api/reload` 或订阅刷新）会中断现有连接。
- Settings API 会把项目设置写回对应的 `projects/<project-id>/project.yaml`；部分设置需要重载后才能完全生效。
- 省略项默认值可在 `internal/config/config.go` 中查看。
- 日志轮转通过 `log` 配置段设置；当 `output: file` 时，日志同时写入控制台和文件，并自动轮转。

## 常见问题

### 配置持久化问题

**问题描述**：在 Docker 环境中通过 WebUI 修改配置后，重启或重建容器时配置被重置。

**快速诊断**：
```bash
# 检查 data 目录结构和权限
ls -la data/
[ -f data/projects.yaml ] || [ -f data/config.yaml ] || echo "尚未初始化工作区，首次启动会自动创建"
[ -d data/config.yaml ]   && echo "异常：data/config.yaml 是目录（见快速开始说明）"
[ -d data/nodes.txt ]    && echo "异常：data/nodes.txt 是目录（见快速开始说明）"
```

**常见原因和解决方案**：

1. **文件权限问题**：
   ```bash
   # 修复权限
   chown -R $(id -u):$(id -g) data
   chmod 755 data
   chmod 644 data/*.yaml
   ```

2. **卷映射错误**：
   - 确保 `docker-compose.yml` 中使用 `./data:/etc/Proxy2API`
   - 不要使用绝对路径或错误的目录

3. **启动时未传递 UID/GID**：
   ```bash
   # 正确的启动方式
   UID=$(id -u) GID=$(id -g) docker-compose up -d
   ```

**验证配置是否保存**：
```bash
# 查看文件修改时间
ls -lh data/*.yaml

# 查看容器日志，确认保存成功
docker-compose logs -f | grep "Saved"
```

**详细故障排查**：参见 [docs/troubleshooting-persistence.md](docs/troubleshooting-persistence.md)

### Docker 权限问题

**问题描述**：使用 `docker-compose.yml` 映射配置目录时，可能遇到 "permission denied" 或 "cannot write to /etc/Proxy2API" 等权限错误。

**原因分析**：容器以非 root 用户运行（docker-compose.yml 中指定 `user: "${UID:-10001}:${GID:-10001}"`），但宿主机挂载目录的所有权可能不匹配。

**解决方案**：

1. **使用 docker compose 挂载目录（推荐）**：
   ```bash
   mkdir -p data logs
   sudo chown -R $(id -u):$(id -g) data logs
   docker compose up -d
   ```
   直接挂载整个 `./data` 目录，并通过 `-config /etc/Proxy2API/config.yaml` 指定工作区；首启动会自动生成 `projects.yaml` 和 `shared.yaml`。容器部署需在 `projects.yaml` 中按需设置管理面板监听地址。

2. **导入旧配置**（备选）：
   ```bash
   mkdir -p data
   cp /path/to/old/config.yaml data/config.yaml
   touch data/nodes.txt
   chown -R $(id -u):$(id -g) data
   docker compose up -d
   ```

**docker run 命令方式**：
```bash
mkdir -p data logs
chmod -R u+w data logs
docker run --user $(id -u):$(id -g) \
  -v $(pwd)/data:/etc/Proxy2API \
  -v $(pwd)/logs:/app/logs \
  --network host \
  ghcr.io/CY-Curry30/Proxy2API:latest
```

### 其他常见问题

- **"配置文件未找到"**：全新目录会自动初始化；已有工作区仍需要 `shared.yaml` 及清单引用的项目配置文件，旧配置引用的节点文件也必须存在
- **"无法绑定端口"**：检查端口是否被其他服务占用
- **"所有节点健康检查失败"**：验证代理 URI 格式正确，且上游服务器可达
- **"代理之前正常使用，突然失效"**：检查节点是否被加入黑名单（连续失败 3 次后触发，默认持续 30 分钟）
  - **解决方案 1**：通过 WebUI 释放 - 点击节点旁边的"释放"按钮
  - **解决方案 2**：通过 API 释放 - `POST http://localhost:9091/api/nodes/{tag}/release`
  - **解决方案 3**：在对应的 `projects/<project-id>/project.yaml` 中调整黑名单持续时间：
    ```yaml
    pool:
      blacklist_duration: 1h  # 从默认的 30m 改为 1h
    ```
  - 查看黑名单事件日志：`docker compose logs | grep "BLACKLISTED"`

## 更新日志

详见 [CHANGELOG.md](CHANGELOG.md)。

## 开发验证

需要 Go 1.25.5 或更新版本，核心依赖为 sing-box v1.14.4。

```bash
go test ./...
go test -tags "with_utls,with_quic,with_clash_api" ./...
go build -tags "with_utls,with_quic,with_clash_api" -o Proxy2API.exe .
```

`with_utls`、`with_quic` 和 `with_clash_api` 保留 TLS 指纹、Hysteria/TUIC 等 QUIC 协议和流量 API 支持。编译后可直接运行 EXE；`-config config.yaml` 仍可用于指定工作区位置，该文件无需存在。

## Star History

[![Star History Chart](https://api.star-history.com/svg?repos=CY-Curry30/Proxy2API&type=Date)](https://star-history.com/#CY-Curry30/Proxy2API&Date)

## 致谢

本项目基于 [sing-box](https://github.com/SagerNet/sing-box) 构建 —— 底层所有协议实现、传输层与拨号逻辑都由 sing-box 提供。特别感谢 SagerNet 团队及所有贡献者的卓越工作。

## 许可证

MIT License
