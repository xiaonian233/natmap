# natmap

English | [简体中文](README_ZH.md)

`natmap` is a Go CLI for exposing local game or service ports through NAT. It
runs as a single binary and does not require Python or another runtime.

** Code review and unit testing were conducted using Codex and Claude Code. Local testing has no issues. If you have any ideas, feel free to submit a pull request. **

The normal command starts UDP and TCP mapping for each local service port:


```powershell
.\natmap.exe -p 25565
```

`-p` / `--port` is the port where your local game server or service is already
listening. Repeat it for multiple ports:

```powershell
.\natmap.exe -p 25565 -p 19132
```

`natmap` does not bind the service port for its STUN path. It creates separate
UDP/TCP sockets, discovers their public NAT mappings, keeps those mappings
alive, and forwards inbound traffic to the configured local service port.

## Features

- Single Go binary.
- CLI: repeatable `-p/--port`, optional `-b/--bind`, `test`, `--status`,
  `--json`, and `--version`.
- Starts UDP and TCP mapping paths together.
- Uses the same local source port for STUN, keep-alive, and inbound forwarding
  for each protocol.
- Infers the LAN source IP from the route to STUN servers instead of defaulting
  to `127.0.0.1`.
- Binds mapper sockets to all local interfaces by default, with optional
  explicit IPv4 binding for multi-NIC machines.
- Built-in UDP and TCP test responders.
- UDP mapping stability diagnosis across multiple STUN servers.
- Automatic router port mapping with UPnP IGD, PCP, and NAT-PMP.
- TCP WAN reachability check through public port-check services.
- Bounded UDP sessions and TCP connections.
- Quiet output by default: ready lines, mapping changes, router mappings, and
  important errors only.

## Build

```powershell
go build -o natmap.exe ./cmd/natmap
```

Check the binary:

```powershell
.\natmap.exe --version
```

Example:

```text
natmap 1.0.0 windows/amd64
```

## Quick Start

First, test whether your current network can expose a temporary endpoint:

```powershell
.\natmap.exe test
```

When `natmap` prints an external address, test it from another network. TCP
test endpoints can be opened in a browser when the TCP `ready` line starts with
`http://`. UDP test endpoints need a UDP client or the game/client you intend
to use.

For hosting, start your game/server locally, then run:

```powershell
.\natmap.exe -p 25565
```

If your machine has multiple LAN/VPN adapters, bind natmap to the adapter IP
you want to use:

```powershell
.\natmap.exe -b 192.168.1.20 -p 25565
```

Players should use the printed external endpoint for the protocol their game
needs. UDP and TCP endpoints may use different public ports.

## Commands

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

`natmap -p <port>` starts UDP and TCP mapping for a local service port. Repeat
`-p/--port` when one game or service needs more than one port.

`-b` / `--bind` binds STUN, keep-alive, and public listener sockets to a local
IPv4 address. If omitted, natmap binds those sockets to all local interfaces.

`--status <duration>` prints a periodic status line per protocol with live
counters (mapping, sessions/connections, traffic, keep-alives, uptime, idle).
It is off by default; `--status 0` keeps it off.

`--json` emits those periodic status events as one JSON object per line on
stdout instead of human text, which suits scripting and log shipping. Human
log lines (ready, changed, router mapped, errors) still go to stderr. `--json`
implies `--status 30s` when `--status` is not set.

`natmap test` starts built-in UDP and TCP test responders. Use this before
hosting a real server.

## Example Output

```text
starting UDP and TCP mapping for port 25565
udp ready: udp://203.0.113.10:62031 -> udp://192.168.1.20:25565 (local udp://192.168.1.20:40000)
diagnosis: stable public mapping across 3 STUN servers; direct UDP hosting is likely if firewall allows it
tcp ready: tcp://203.0.113.10:62032 -> tcp://192.168.1.20:25565 (local tcp://192.168.1.20:40001)
tcp wan: tcp://203.0.113.10:62032 open (ifconfig.co)
router mapped: udp://203.0.113.10:25565 -> udp://192.168.1.20:25565 (UDP/UPnP)
```

What these lines mean:

- `starting UDP and TCP mapping for port 25565`
  `natmap` is starting both protocol paths for the local service port.

- `udp ready: udp://203.0.113.10:62031 -> udp://192.168.1.20:25565`
  UDP clients can try `203.0.113.10:62031`. Inbound UDP packets are forwarded
  to your local service at `192.168.1.20:25565`.

- `diagnosis: stable public mapping across 3 STUN servers`
  Multiple STUN servers observed the same UDP public mapping.

- `tcp ready: tcp://203.0.113.10:62032 -> tcp://192.168.1.20:25565`
  TCP clients can try `203.0.113.10:62032`. Inbound TCP connections are
  forwarded to your local service at `192.168.1.20:25565`.

- `tcp wan: ... open`
  A public TCP port-check service could reach the TCP endpoint.

- `router mapped: ...`
  Your router accepted an explicit UPnP/PCP/NAT-PMP mapping. This mapping often
  keeps the original service port, such as `25565`.

If `natmap` prints both a STUN endpoint and a router-mapped endpoint, either may
work. In practice, prefer the one that tests successfully from outside your LAN.

## How It Works

### Source IP Selection and Binding

`natmap` chooses the local LAN IP by opening a UDP route toward the built-in
STUN server list and reading the selected local address. This avoids binding to
`127.0.0.1` and usually picks the same LAN interface your real outbound traffic
uses.

By default, mapper sockets bind to all local interfaces (`0.0.0.0`). The local
forwarding target still uses the inferred LAN IP, so inbound packets are sent to
your real service address rather than to `0.0.0.0`. If `-b/--bind` is supplied,
natmap binds mapper sockets to that IPv4 address and also uses it as the default
local forwarding target and router-mapping address.

### UDP Path

The UDP mapper owns one UDP socket. That same socket is used for:

- STUN binding requests.
- UDP keep-alive packets.
- Receiving inbound client packets.
- Sending replies back to clients.

This is important because many NAT devices map traffic by local source port. If
STUN uses one local port but forwarding uses another, the discovered public
address may not be the address clients can reach.

After discovering the UDP public endpoint, `natmap` forwards inbound client
packets to the configured local service port. It keeps a bounded session table
with an idle TTL so long-running servers do not grow unbounded state.

### TCP Path

TCP NAT mapping is more fragile than UDP because TCP has connection state. The
TCP mapper first dials a TCP STUN server from an ephemeral local port, discovers
the public endpoint, then reuses the discovered local port for the TCP listener.

The TCP mapper also keeps a persistent keep-alive connection and releases it
before mapping rechecks when needed. This reduces local source-port contention
between STUN probes, keep-alive traffic, and the public listener.

Inbound TCP connections are proxied to the local service port with a maximum
active connection limit.

### Keep-Alive

NAT mappings expire when idle. `natmap` sends keep-alive traffic every 15
seconds by default:

- UDP uses a small DNS-like query.
- TCP uses an HTTP `HEAD /natmap-keep-alive` request.

Keep-alive targets are internal defaults. Failed targets are skipped or rotated
without requiring user configuration.

### Mapping Recheck

`natmap` periodically rechecks public mappings. If a mapping changes, it prints
a `udp changed` or `tcp changed` line with the new endpoint.

UDP also runs a startup diagnosis by probing multiple STUN servers. If different
servers observe different public endpoints, your NAT may be symmetric or
port-dependent. In that case, direct hosting may fail without router mapping or
a relay.

### Router Mapping

In normal mode, `natmap` tries explicit router port mapping in the background:

1. UPnP IGD.
2. PCP.
3. NAT-PMP.

It tries to map both UDP and TCP for each local service port. Initial failures
are silent. Successful mappings are printed as `router mapped`.

Leases are renewed while `natmap` runs and deleted on exit when the router
supports deletion.

### TCP WAN Check

After the TCP listener is ready, `natmap` performs one public TCP reachability
check:

1. `https://ifconfig.co/port/<port>`
2. `http://portcheck.transmissionbt.com/<port>` as fallback

Possible results:

- `open`: a public checker could reach the TCP endpoint.
- `closed`: a public checker reached the host but the port was not open.
- `unknown`: the checker failed or observed a different public IP.

UDP WAN checking is not included because it requires a cooperating UDP test
server. Use `natmap test` plus an external UDP client, game client, or another
host you control for UDP validation.

## Project Layout

```text
cmd/natmap/              CLI, argument parsing, startup wiring, output
internal/stun/           RFC 5389 STUN request/response helpers
internal/udpmap/         UDP STUN, keep-alive, diagnosis, forwarding
internal/tcpmap/         TCP STUN, keep-alive, listener reuse, forwarding
internal/routermap/      UPnP IGD, PCP, NAT-PMP discovery and leases
internal/wancheck/       TCP public port-check client
docs/research/           NAT traversal research notes
```

## Requirements and Limits

`natmap` needs at least one direct path:

- Endpoint-independent or full-cone style NAT.
- Router allows inbound traffic for the mapped endpoint.
- Windows Firewall or third-party firewall allows the connection.
- The local game/server is listening on each `-p` port.
- Router mapping is available through UPnP IGD, PCP, or NAT-PMP.

Cases that may still fail:

- Symmetric NAT.
- CGNAT from the ISP.
- Strict campus/company networks.
- Routers that block inbound TCP mappings.
- Firewalls that block unsolicited inbound traffic.
- Games that require additional ports not included with repeated `-p` values.

`natmap` does not include a relay fallback. If your network is behind CGNAT or
symmetric NAT and router mapping is unavailable, a public relay/VPS-based
solution is required.

## Troubleshooting

`local port <port> is not listening yet; continuing`

Your local service was not detected on TCP or UDP at startup. Start the game
server first, or ignore this if the game opens the port later.

`diagnosis: public mapping changed across STUN servers`

The NAT may be symmetric or port-dependent. Try the router-mapped endpoint if
one appears. If none appears, direct hosting may not work on this network.

`tcp wan: ... closed`

The TCP endpoint was discovered, but a public checker could not connect. Check
Windows Firewall, game server state, router settings, and whether your ISP uses
CGNAT.

`tcp wan: ... unknown (... saw <ip>)`

The public checker observed a different public IP than the STUN endpoint. This
can happen with multi-WAN, proxying, VPNs, or CGNAT-like routing.

No `router mapped` line appears

The router did not expose UPnP IGD, PCP, or NAT-PMP to this machine, or it
rejected the mapping request. The STUN endpoint may still work.

## Development Checks

```powershell
go test ./...
go vet ./...
golangci-lint run ./...
go test -race ./...
go build -o natmap.exe ./cmd/natmap
```
