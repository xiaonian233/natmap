# natmap

[English](README.md) | 简体中文

`natmap` 是一个 Go CLI 工具，用来把本地游戏服或服务端口通过 NAT 暴露给外网。程序是单个可执行文件。

codereview和unit testing是用codex和claude code做的，本地测试没啥问题了，有啥想法可以提pr。

正常使用只需要：

```powershell
.\natmap.exe -p 25565
```

`-p` / `--port` 是你本地游戏服或服务已经监听的端口。需要映射多个端口时重复传入：

```powershell
.\natmap.exe -p 25565 -p 19132
```

`natmap` 不会占用服务端口做 STUN 打洞；它会另外创建 UDP/TCP socket，发现这些 socket 对应的公网 NAT 映射，持续保活，然后把外网进来的流量转发到配置的本地服务端口。

## 功能

- 单个 Go 二进制文件。
- CLI：可重复 `-p/--port`、可选 `-b/--bind`、`test`、`--status`、`--json`、`--version`。
- 一个命令同时启动 UDP 和 TCP 映射。
- 每个协议都遵守同一本地源端口规则：STUN、保活、外网转发共用同一个本地源端口。
- 根据到 STUN 服务器的路由自动推断 LAN IP，不默认绑定 `127.0.0.1`。
- 默认把映射 socket 绑定到全部本地网卡，也支持为多网卡机器显式指定 IPv4。
- 内置 UDP/TCP 测试响应器。
- UDP 多 STUN 服务器稳定性诊断。
- 自动尝试 UPnP IGD、PCP、NAT-PMP 路由器端口映射。
- TCP 公网可达性检测。
- UDP session 和 TCP connection 都有上限。
- 默认低噪音输出，只打印 ready、映射变化、路由器映射和重要错误。

## 构建

```powershell
go build -o natmap.exe ./cmd/natmap
```

检查版本：

```powershell
.\natmap.exe --version
```

示例：

```text
natmap 1.0.0 windows/amd64
```

## 快速开始

先测试当前网络是否能暴露一个临时端点：

```powershell
.\natmap.exe test
```

当 `natmap` 打印外网地址后，从另一个网络测试它。TCP 测试端点如果在
`ready` 行里以 `http://` 开头，可以直接用浏览器打开。UDP 测试端点需要
UDP 客户端，或者直接用你准备联机的游戏客户端测试。

开服时，先启动你的本地游戏服或服务，然后运行：

```powershell
.\natmap.exe -p 25565
```

如果机器上有多个 LAN/VPN 网卡，可以把 natmap 绑定到你希望使用的网卡 IP：

```powershell
.\natmap.exe -b 192.168.1.20 -p 25565
```

玩家使用输出里的外网端点连接。不同游戏使用的协议不同，UDP 和 TCP 也可能对应不同的公网端口。

## 命令

```text
natmap -p 25565
natmap -p 25565 -p 19132
natmap -b 192.168.1.20 -p 25565
natmap --port 25565
natmap --bind 192.168.1.20 --port 25565
natmap -p 25565 --status 30s
natmap -p 25565 --json
natmap test
natmap --version
```

`natmap -p <port>` 启动 UDP 和 TCP 映射。一个游戏或服务需要多个端口时，重复使用 `-p/--port`。

`-b` / `--bind` 会把 STUN、保活、公网监听 socket 绑定到指定本地 IPv4 地址。不传时，natmap 会绑定全部本地网卡。

`--status <duration>` 按指定间隔为每个协议打印一行实时状态（映射、session/连接数、流量、保活、运行时长、空闲时长）。默认关闭，`--status 0` 同样表示关闭。

`--json` 把上述周期性状态事件以每行一个 JSON 对象的形式输出到 stdout，便于脚本处理和日志采集。人类可读的日志（ready、changed、router mapped、错误）仍然走 stderr。未设置 `--status` 时，`--json` 隐含 `--status 30s`。

`natmap test` 启动内置 UDP/TCP 测试响应器。建议开真实游戏服前先用它测试网络。

## 输出示例

```text
starting UDP and TCP mapping for port 25565
udp ready: udp://203.0.113.10:62031 -> udp://192.168.1.20:25565 (local udp://192.168.1.20:40000)
diagnosis: stable public mapping across 3 STUN servers; direct UDP hosting is likely if firewall allows it
tcp ready: tcp://203.0.113.10:62032 -> tcp://192.168.1.20:25565 (local tcp://192.168.1.20:40001)
tcp wan: tcp://203.0.113.10:62032 open (ifconfig.co)
router mapped: udp://203.0.113.10:25565 -> udp://192.168.1.20:25565 (UDP/UPnP)
```

这些输出的含义：

- `starting UDP and TCP mapping for port 25565`
  `natmap` 正在为本地服务端口启动 UDP 和 TCP 路径。

- `udp ready: udp://203.0.113.10:62031 -> udp://192.168.1.20:25565`
  UDP 客户端可以尝试连接 `203.0.113.10:62031`。进入该端点的 UDP 包会被转发到本机局域网地址 `192.168.1.20:25565`。

- `diagnosis: stable public mapping across 3 STUN servers`
  多个 STUN 服务器看到的是同一个 UDP 公网映射。

- `tcp ready: tcp://203.0.113.10:62032 -> tcp://192.168.1.20:25565`
  TCP 客户端可以尝试连接 `203.0.113.10:62032`。进入该端点的 TCP 连接会被转发到本机服务 `192.168.1.20:25565`。

- `tcp wan: ... open`
  公网 TCP 检测服务可以连到这个 TCP 端点。

- `router mapped: ...`
  路由器接受了 UPnP/PCP/NAT-PMP 显式端口映射。这个端口通常会保持你的原始服务端口，例如 `25565`。

如果同时出现 STUN 端点和路由器映射端点，两者都有可能可用。实际使用时，优先选择从外网测试通过的那个端点。

## 工作原理

### 本地 IP 选择和绑定

`natmap` 会向内置 STUN 服务器列表打开一个 UDP 路由探测，然后读取系统选择的本地地址。这样可以避免绑定到 `127.0.0.1`，通常也能选中真实出网使用的 LAN 网卡。

默认情况下，映射 socket 会绑定到全部本地网卡（`0.0.0.0`）。本地转发目标仍然使用自动推断出的 LAN IP，所以进入的流量会转发到真实服务地址，而不是转发到 `0.0.0.0`。如果指定 `-b/--bind`，natmap 会把映射 socket 绑定到该 IPv4 地址，并把它作为默认本地转发目标和路由器映射地址。

### UDP 路径

UDP mapper 持有一个 UDP socket。这个 socket 同时负责：

- STUN Binding Request。
- UDP 保活包。
- 接收外网客户端 UDP 包。
- 向外网客户端回包。

这点很关键，因为很多 NAT 设备按本地源端口建立映射。如果 STUN 使用一个本地端口，而真正转发使用另一个本地端口，那么 STUN 发现的公网地址就未必是玩家能访问的地址。

发现 UDP 公网端点后，`natmap` 会把外网客户端数据转发到 `-p` 指定的本地服务端口。内部维护带 TTL 的 session 表，并限制最大 session 数，避免长时间运行时状态无限增长。

### TCP 路径

TCP NAT 映射比 UDP 更脆弱，因为 TCP 本身有连接状态。TCP mapper 会先从一个临时本地端口连接 TCP STUN 服务器，发现公网端点，然后复用这个本地端口启动 TCP listener。

TCP mapper 还会维护一个 TCP 保活连接，并在需要重新检查映射时释放该连接，尽量减少 STUN 探测、保活连接和公网 listener 对同一本地源端口的争用。

外网进入的 TCP 连接会被代理到本地服务端口，并且有最大活跃连接数限制。

### 保活

NAT 映射长时间空闲后会过期。`natmap` 默认每 15 秒发送一次保活：

- UDP 使用小型 DNS-like 查询包。
- TCP 使用 HTTP `HEAD /natmap-keep-alive` 请求。

保活目标是内置默认值。失败的目标会被跳过或轮换，不需要用户手动配置。

### 映射重查

`natmap` 会定期重新检查公网映射。如果映射发生变化，会打印 `udp changed` 或 `tcp changed`，并给出新的端点。

UDP 在启动阶段还会用多个 STUN 服务器做稳定性诊断。如果不同 STUN 服务器看到不同公网端点，你的 NAT 可能是对称 NAT 或端口相关 NAT。这种情况下，如果没有路由器映射或中继，直接开服可能失败。

### 路由器映射

正常模式下，`natmap` 会在后台尝试显式路由器端口映射：

1. UPnP IGD。
2. PCP。
3. NAT-PMP。

它会尝试为每个本地服务端口同时映射 UDP 和 TCP。初始失败不会打印；成功时会打印 `router mapped`。

映射租约会在程序运行期间续期，退出时会尽量删除映射。

### TCP WAN 检测

TCP listener 就绪后，`natmap` 会做一次公网 TCP 可达性检测：

1. `https://ifconfig.co/port/<port>`
2. 失败后备用 `http://portcheck.transmissionbt.com/<port>`

可能结果：

- `open`：公网检测服务能连到 TCP 端点。
- `closed`：公网检测服务访问到了主机，但端口不通。
- `unknown`：检测失败，或检测服务看到的公网 IP 与 STUN 端点不一致。

UDP WAN 检测没有内置，因为这需要一个配合的 UDP 测试服务器。UDP 建议使用
`natmap test` 加外部 UDP 客户端、游戏客户端，或另一台你能控制的外网主机测试。

## 项目结构

```text
cmd/natmap/              CLI、参数解析、启动流程、输出格式
internal/stun/           RFC 5389 STUN 请求和响应解析
internal/udpmap/         UDP STUN、保活、诊断、转发
internal/tcpmap/         TCP STUN、保活、端口复用、转发
internal/routermap/      UPnP IGD、PCP、NAT-PMP 发现和租约维护
internal/wancheck/       TCP 公网端口检测客户端
docs/research/           NAT 穿透研究记录
```

## 适用条件和限制

`natmap` 需要至少存在一条直接路径：

- endpoint-independent 或 full-cone 类型 NAT。
- 路由器允许进入映射端点的外部流量。
- Windows 防火墙或第三方防火墙允许入站连接。
- 本地游戏服或服务已经监听每个 `-p` 指定的端口。
- 路由器支持 UPnP IGD、PCP 或 NAT-PMP。

这些情况仍然可能失败：

- 对称 NAT。
- 运营商 CGNAT。
- 严格的校园网或公司网络。
- 路由器拒绝入站 TCP 映射。
- 防火墙阻止外部主动连接。
- 游戏实际需要的端口没有全部用重复 `-p` 传入。

`natmap` 当前没有 relay fallback。如果网络处于 CGNAT 或对称 NAT，且路由器映射不可用，就需要公网 VPS/中继类方案。

## 排障

`local port <port> is not listening yet; continuing`

启动时没有检测到本地 TCP 或 UDP 服务。请先启动游戏服；如果游戏稍后才打开端口，也可以忽略这个提示。

`diagnosis: public mapping changed across STUN servers`

NAT 可能是对称 NAT 或端口相关 NAT。优先尝试 `router mapped` 输出的端点。如果没有路由器映射，当前网络可能无法直接开服。

`tcp wan: ... closed`

已经发现 TCP 端点，但公网检测服务连不进去。检查 Windows 防火墙、游戏服状态、路由器设置，以及运营商是否使用 CGNAT。

`tcp wan: ... unknown (... saw <ip>)`

公网检测服务看到的公网 IP 和 STUN 端点不一致。可能原因包括多 WAN、代理、VPN、运营商 CGNAT 或复杂路由。

没有出现 `router mapped`

路由器没有向本机开放 UPnP IGD、PCP、NAT-PMP，或者拒绝了映射请求。STUN 端点仍然可能可用。

## 开发检查

```powershell
go test ./...
go vet ./...
golangci-lint run ./...
go test -race ./...
go build -o natmap.exe ./cmd/natmap
```
