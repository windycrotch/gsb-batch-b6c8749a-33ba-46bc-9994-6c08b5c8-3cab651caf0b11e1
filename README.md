# go-music-api

> ⭐ 如果这个项目正在帮你省时间，欢迎顺手点一个 Star。Star 越多，作者越能确认这个工具确实有人在用，也会更有动力优先修复失效站点、适配新站点和更新版本。

`go-music-api` 是基于 `music-lib` 的统一 HTTP API 服务，用于把 `go-music-dl` 中已经验证的多平台音乐能力开放给 Web、桌面端、机器人插件或其它后端服务调用。

项目提供两套路由：

- **标准 REST API**：`/api/v1/*`，推荐新项目接入。
- **兼容 API**：`/music/*`，保留早期平面路由，方便旧前端或旧脚本平替迁移。

## 核心特性

- **多源音乐搜索**：支持歌曲、歌单、专辑三类搜索，默认按平台并发聚合。
- **链接解析**：支持主流平台歌曲、歌单、专辑分享链接解析。
- **音频流代理**：统一代理播放和下载，处理常见防盗链请求头；Soda/汽水音乐支持加密音频后端解密。
- **音质选择与降级**：支持 `preview/low/standard/higher/high/lossless/hires/master` 等统一档位；当前档位不可用时按该平台音质阶梯自动降级。
- **排行榜与热门歌曲**：接入 `music-lib/provider.RankingProvider`，统一获取榜单目录、榜单歌曲和热门单曲。
- **歌词与封面**：支持歌词 JSON、纯文本歌词、`.lrc` 文件下载和封面代理下载。
- **音频探测**：通过 Range 请求探测资源可用性、文件大小和估算码率。
- **智能换源**：基于歌名、歌手和时长匹配可播放的替代音源。
- **扫码登录**：支持网易云、QQ、QQ 音乐微信扫码、酷狗、Bilibili、汽水音乐，成功后自动写入 `cookies.json`。
- **歌单能力**：支持推荐歌单、分类标签、分类歌单、个人歌单和歌单详情。
- **新增平台**：已同步 `music-lib` 当前版本的 Apple Music 与 Spotify provider。
- **QQ 微信账号适配**：支持 `qq_wx` 扫码登录；QQ 个人目录歌单、我喜欢、收藏歌单可通过统一歌单接口读取。

## 支持平台

| 平台            | Source       | 歌曲 | 歌词 | 歌单 | 专辑 | 推荐歌单 | 分类歌单 | 个人歌单 | 扫码登录 | 音质 | 榜单 | 备注                             |
| :-------------- | :----------- | :--: | :--: | :--: | :--: | :------: | :------: | :------: | :------: | :--: | :--: | :------------------------------- |
| 网易云音乐      | `netease`  |  ✅  |  ✅  |  ✅  |  ✅  |    ✅    |    ✅    |    ✅    |    ✅    |  ✅  |  ✅  |                                  |
| QQ 音乐         | `qq`       |  ✅  |  ✅  |  ✅  |  ✅  |    ✅    |    ✅    |    ✅    |    ✅    |  ✅  |  ✅  | 支持 QQ 扫码与微信扫码           |
| QQ 音乐微信扫码 | `qq_wx`    |  -  |  -  |  -  |  -  |    -    |    -    |    -    |    ✅    |  -  |  -  | 登录成功写入 `qq` Cookie       |
| 酷狗音乐        | `kugou`    |  ✅  |  ✅  |  ✅  |  ✅  |    ✅    |    ✅    |    ✅    |    ✅    |  ✅  |  ✅  | App/Lite Cookie 可用于部分高音质 |
| 酷我音乐        | `kuwo`     |  ✅  |  ✅  |  ✅  |  ✅  |    ✅    |    ✅    |    -    |    -    |  ✅  |  ✅  |                                  |
| 咪咕音乐        | `migu`     |  ✅  |  ✅  |  ✅  |  ✅  |    -    |    ✅    |    -    |    -    |  ✅  |  ✅  |                                  |
| 千千音乐        | `qianqian` |  ✅  |  ✅  |  ✅  |  ✅  |    -    |    ✅    |    -    |    -    |  ✅  |  -  |                                  |
| 汽水音乐        | `soda`     |  ✅  |  ✅  |  ✅  |  ✅  |    -    |    ✅    |    ✅    |    ✅    |  ✅  |  ✅  | 支持加密音频后端解密             |
| Apple Music     | `apple`    |  ✅  |  ✅  |  ✅  |  ✅  |    -    |    ✅    |    -    |    -    |  ✅  |  ✅  | 受账号与地区可用性限制           |
| Spotify         | `spotify`  |  ✅  |  ✅  |  ✅  |  ✅  |    ✅    |    ✅    |    ✅    |    -    |  ✅  |  ✅  | 默认不参与全量搜索，播放受账号限制 |
| 5sing           | `fivesing` |  ✅  |  ✅  |  ✅  |  -  |    -    |    -    |    -    |    -    |  ✅  |  -  |                                  |
| Jamendo         | `jamendo`  |  ✅  |  ✅  |  ✅  |  ✅  |    -    |    -    |    -    |    -    |  ✅  |  -  | CC 音乐                          |
| JOOX            | `joox`     |  ✅  |  ✅  |  ✅  |  ✅  |    -    |    ✅    |    -    |    -    |  ✅  |  -  |                                  |
| Bilibili        | `bilibili` |  ✅  |  ✅  |  ✅  |  -  |    -    |    -    |    -    |    ✅    |  ✅  |  -  | 音频来自视频资源                 |

> 说明：表格表示 API 层已接入对应 `music-lib` 能力；实际资源是否可播放、是否有歌词或是否需要 Cookie，取决于平台策略和具体资源。

## 快速开始

### 本地运行

要求 Go 版本：**Go 1.25+**。

```bash
go mod tidy
go run main.go
```

服务默认监听：

```text
http://localhost:8080
```

### 构建

```bash
go build -o go-music-api .
```

### Docker

```bash
docker build -t guohuiyuan/go-music-api:latest .
docker run -p 8080:8080 -v $(pwd)/cookies.json:/home/appuser/cookies.json guohuiyuan/go-music-api:latest
```

也可以使用：

```bash
docker-compose up -d
```

## Swagger 文档

服务启动后访问：

```text
http://localhost:8080/swagger/index.html
```

如果修改了 `handler` 注释，需要重新生成 Swagger：

```bash
go install github.com/swaggo/swag/cmd/swag@latest
swag init --parseDependency --parseInternal
```

## REST API 概览

### System

| 方法     | 路径                                        | 说明                                    |
| :------- | :------------------------------------------ | :-------------------------------------- |
| `GET`  | `/api/v1/system/cookies`                  | 获取当前 Cookie 配置                    |
| `POST` | `/api/v1/system/cookies`                  | 热更新并保存 Cookie                     |
| `GET`  | `/api/v1/system/qr_login/sources`         | 获取支持扫码登录的平台                  |
| `POST` | `/api/v1/system/qr_login/:source`         | 创建扫码登录会话                        |
| `GET`  | `/api/v1/system/qr_login/:source?key=...` | 轮询扫码登录状态，成功后自动保存 Cookie |

扫码登录 `source` 支持：

```text
netease, qq, qq_wx, kugou, bilibili, soda
```

### Music

| 方法    | 路径                                         | 说明                       |
| :------ | :------------------------------------------- | :------------------------- |
| `GET` | `/api/v1/music/search?q=...&type=song`     | 搜索歌曲                   |
| `GET` | `/api/v1/music/search?q=...&type=playlist` | 搜索歌单                   |
| `GET` | `/api/v1/music/search?q=...&type=album`    | 搜索专辑                   |
| `GET` | `/api/v1/music/url`                        | 获取音频裸直链             |
| `GET` | `/api/v1/music/stream`                     | 代理音频流/下载音频        |
| `GET` | `/api/v1/music/inspect`                    | 探测音频可用性、大小、码率 |
| `GET` | `/api/v1/music/switch`                     | 智能切换可用音源           |
| `GET` | `/api/v1/music/lyric`                      | 获取 JSON 格式歌词         |
| `GET` | `/api/v1/music/lyric/file`                 | 下载 `.lrc` 歌词文件     |
| `GET` | `/api/v1/music/cover`                      | 代理下载封面图             |
| `GET` | `/api/v1/music/qualities?source=netease`   | 查询平台音质与账号可用档位 |

`/api/v1/music/search` 的 `q` 可以是关键词，也可以是平台分享链接。链接解析会自动识别歌曲、歌单或专辑。

`/music/url`、`/music/stream` 和 `/music/inspect` 均支持 `quality` 参数。请求的档位不可用时，API 会按平台音质阶梯自动降级；响应体中的 `quality`（实际档位）与 `X-Audio-Quality` 响应头始终一致，并通过 `requested_quality` / `fallback_from` / `degraded` 与 `X-Audio-Quality-Requested`、`X-Audio-Quality-Degraded` 头暴露“从哪个请求档位降下来”。请求了平台目录中不存在的档位（或无法识别的档位名）时按既有规则返回错误，不会静默降级。

### 搜索聚合的失败可见性

`/api/v1/music/search` 与兼容路由 `/music/search` 复用同一个 `handler.UnifiedSearch` 与 `service.AggregateSearch`，失败语义完全一致：

- 部分平台失败：HTTP 仍为 `200`，`data` 中保留成功平台的 `songs` / `playlists` / `albums`（字段结构不变），同时新增：
  - `data.failures`：失败平台数组，每项为 `{"source": "平台名", "reason": "错误/超时原因"}`；
  - `data.failed_sources`：失败平台名数组；
  - `data.partial`：是否部分失败；`data.all_failed`：是否全部失败；
  - `data.total_sources` / `data.succeeded_sources`：请求平台数与成功数。
- 全部平台失败：返回 HTTP `502`，信封 `code=502`、`msg` 说明全部失败，`data.failures` 列出每个平台及原因，不再表现为成功。
- 合并按请求的 `sources` 顺序确定性输出；每条结果的 `source` 以实际发起请求的平台为准（不信任 provider 自填），同源同 ID 的重复行被折叠；不同平台的同一歌曲保留为各自带源标记的条目，不重复也不串源。
- 失败信息只出现在响应体中（服务端日志另有记录），调用方无需查日志即可判断结果完整性。

音质解析响应（`/music/url`、`/music/inspect`）在原有 `url` / `quality` / `ext` 基础上新增 `requested_quality`、`fallback_from`、`degraded`、`attempted_qualities`；`/music/stream` 为二进制流，等价信息通过 `X-Audio-Quality`、`X-Audio-Quality-Requested`、`X-Audio-Quality-Degraded` 响应头暴露（已加入 CORS `Access-Control-Expose-Headers`）。

### 本地平台桩验收

无需真实平台或网络即可复现全部验收场景。`service.RegisterSourceStub(source, SourceStub{...})` 是测试注入缝：可注册内存态的搜索/歌单/专辑函数与音质目录、`provider.AudioQualityProvider` 桩，优先级高于内置生产适配器；`service.ResetSourceStubs()` 用于清理。

```bash
# 全量测试（含 A1-A8 桩场景），并单独 verbose 运行验收用例
bash scripts/acceptance-check.sh

# 带竞态检测（并发混合档位场景）
bash scripts/acceptance-check.sh -race

# 只看并发混合档位 / 路由对照等单个场景
go test -count=1 -v ./router/ -run 'TestAcceptanceA4|TestAcceptanceA3'
```

对应测试：`router/acceptance_stub_test.go`（A1-A8 经真实 gin 路由与 httptest 平台桩）与 `service/aggregate_test.go`（聚合、去重、降级溯源与并发隔离）。

### Ranking

| 方法    | 路径                                                 | 说明                     |
| :------ | :--------------------------------------------------- | :----------------------- |
| `GET` | `/api/v1/ranking/toplists`                         | 获取一个或多个平台的榜单目录 |
| `GET` | `/api/v1/ranking/toplist?source=...&toplist_id=...` | 获取指定榜单歌曲         |
| `GET` | `/api/v1/ranking/hot?source=...&limit=50`          | 获取平台热门单曲         |

### Playlist

| 方法    | 路径                                                         | 说明                 |
| :------ | :----------------------------------------------------------- | :------------------- |
| `GET` | `/api/v1/playlist/detail?source=qq&id=...`                 | 获取歌单歌曲         |
| `GET` | `/api/v1/playlist/recommend`                               | 获取推荐歌单         |
| `GET` | `/api/v1/playlist/categories`                              | 获取歌单分类         |
| `GET` | `/api/v1/playlist/category?source=netease&category_id=...` | 获取分类下歌单       |
| `GET` | `/api/v1/playlist/user?source=qq&page=1&limit=30`          | 获取登录账号个人歌单 |

QQ 个人歌单支持特殊 ID：

- `profile:favorites`：我喜欢。
- `profile:dir:<dirid>`：QQ/微信账号个人目录歌单。

这些 ID 可直接传给 `/api/v1/playlist/detail`。

### Album

| 方法    | 路径                                           | 说明         |
| :------ | :--------------------------------------------- | :----------- |
| `GET` | `/api/v1/album/detail?source=netease&id=...` | 获取专辑歌曲 |

## 兼容 API

兼容路由位于 `/music/*`，主要用于旧版前端或脚本：

| 路径                           | 对应能力          |
| :----------------------------- | :---------------- |
| `/music/search`              | 综合搜索/链接解析 |
| `/music/download`            | 音频代理下载      |
| `/music/download_lrc`        | 歌词文件下载      |
| `/music/download_cover`      | 封面下载          |
| `/music/lyric`               | 纯文本歌词        |
| `/music/inspect`             | 音频探测          |
| `/music/switch_source`       | 智能换源          |
| `/music/playlist`            | 歌单详情          |
| `/music/album`               | 专辑详情          |
| `/music/recommend`           | 推荐歌单          |
| `/music/playlist_categories` | 歌单分类          |
| `/music/category_playlists`  | 分类歌单          |
| `/music/user_playlists`      | 个人歌单          |
| `/music/qr_login/:source`    | 扫码登录创建/轮询 |
| `/music/toplists`            | 榜单目录          |
| `/music/toplist_songs`       | 榜单歌曲          |
| `/music/hot_songs`           | 热门歌曲          |
| `/music/qualities`           | 音质档位          |

## Cookie 配置

部分平台资源、VIP 音质、个人歌单或扫码登录能力需要 Cookie。服务启动时会读取项目根目录的 `cookies.json`。

示例：

```json
{
  "netease": "MUSIC_U=xxx; __csrf=yyy;",
  "qq": "qm_keyst=xxx; uin=yyy;",
  "kugou": "token=xxx; userid=yyy;",
  "bilibili": "SESSDATA=xxx;",
  "soda": "sessionid=xxx;"
}
```

也可以通过接口热更新：

```bash
curl -X POST http://localhost:8080/api/v1/system/cookies \
  -H "Content-Type: application/json" \
  -d '{"qq":"qm_keyst=xxx; uin=yyy;"}'
```

扫码登录成功时，服务会自动把返回的 Cookie 写入 `cookies.json`；`qq_wx` 会写入 `qq`。

## 常用示例

### 搜索歌曲

```bash
curl "http://localhost:8080/api/v1/music/search?q=稻香&type=song"
```

### 搜索专辑

```bash
curl "http://localhost:8080/api/v1/music/search?q=我很忙&type=album&sources=netease&sources=qq"
```

### 获取 QQ 微信扫码登录二维码

```bash
curl -X POST "http://localhost:8080/api/v1/system/qr_login/qq_wx"
```

### 轮询扫码登录状态

```bash
curl "http://localhost:8080/api/v1/system/qr_login/qq_wx?key=返回的key"
```

### 获取 QQ 个人歌单

```bash
curl "http://localhost:8080/api/v1/playlist/user?source=qq&page=1&limit=30"
```

### 获取歌单详情

```bash
curl "http://localhost:8080/api/v1/playlist/detail?source=qq&id=profile:favorites"
```

### 查询音质档位

```bash
curl "http://localhost:8080/api/v1/music/qualities?source=netease&probe=true"
```

### 获取指定音质直链

```bash
curl "http://localhost:8080/api/v1/music/url?id=240479&source=netease&quality=lossless"
```

### 获取榜单目录与热门歌曲

```bash
curl "http://localhost:8080/api/v1/ranking/toplists?sources=netease&sources=qq"
curl "http://localhost:8080/api/v1/ranking/hot?source=kugou&limit=20"
```

## 开发说明

- 本仓库通过 `go.work` 可直接使用本地 `music-lib`，便于和 `go-music-dl` 同步开发验证。
- `go.mod` 已锁定到与 `go-music-dl` 一致的 `music-lib` 提交，脱离 workspace 后也会使用相同能力。
- `service/factory.go` 通过 `music-lib/provider` 接口解析搜索、歌词、歌单、专辑、音质和榜单能力，新增 provider 时优先补充统一的 `sourceProvider` 工厂。
- 修改 handler 注释后，请重新运行 `swag init --parseDependency --parseInternal` 更新 Swagger 生成文件。
- 新增平台能力时，优先在 `service/factory.go` 同步 source 列表、工厂函数和 README 支持矩阵。

## 许可证

本项目遵循开源协议，详情请参见仓库根目录的 LICENSE 文件。

## Star History

[![Star History Chart](https://api.star-history.com/image?repos=guohuiyuan/go-music-api&type=date&legend=top-left)](https://www.star-history.com/?repos=guohuiyuan%2Fgo-music-api&type=date&legend=top-left)
