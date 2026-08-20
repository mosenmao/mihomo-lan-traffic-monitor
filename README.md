# Mihomo LAN Traffic Monitor / Mihomo 局域网流量面板

[中文](#中文) · [English](#english)

## 中文

面向 **Clash Verge Rev + Mihomo** 的轻量级局域网代理流量面板。它从 Mihomo
`/connections` 快照采集流量，以“日期 / 小时 / 来源设备 IP / 出口类型”聚合并保存到
本机 SQLite，不上传订阅或统计数据。

### 功能

- 按设备 IP 统计局域网代理流量，支持自定义设备备注。
- 区分规则代理、全局代理、直连、拒绝和未知流量。
- 提供 1 / 30 / 90 天趋势、按日详情、当天总量与单设备小时走势。
- 数据库使用 WAL；只保存活跃连接的极小状态，历史保存聚合数据而非无限增长的日志。
- 双击 `启动流量面板.bat` 会安全重启旧实例：仅当端口 3012 上的进程确认是本工具才停止它。

### 使用

1. 在 Clash Verge 中开启 **允许局域网连接**，并让其他设备将此 Windows 电脑的
   局域网 IP 与混合端口设为代理。
2. 双击 `启动流量面板.bat`，浏览器会打开面板。页面顶部会显示可供其他局域网设备访问的
   地址，例如 `http://192.168.1.5:3012`。
3. 若其他设备无法打开页面，请在 Windows Defender 防火墙提示中允许 **专用网络**访问，
   或手动为 TCP 3012 建立仅限专用网络的入站规则。

工具优先使用 Clash Verge Rev 默认 Windows 命名管道 `\\.\pipe\verge-mihomo`，仅在
本机内存中读取相应 Secret；随后才尝试 `http://127.0.0.1:9097` 和
`http://127.0.0.1:9090`。如果你的控制器不同，可在页面 **连接设置**中填写。

### 安全与数据

- 面板监听局域网接口，但服务端只接受回环地址和私有网段请求，拒绝公网来源。
- 数据保存在 `data/traffic.sqlite3`。删除该文件会清空历史数据。
- 小时级数据从首次运行此版本开始记录；此前已有的日汇总无法反推到每小时。
- 建议在路由器中为设备设置 DHCP 静态租约，以使设备名称和 IP 长期对应。

## English

A lightweight LAN proxy-traffic dashboard for **Clash Verge Rev + Mihomo**.
It samples Mihomo's `/connections` endpoint and persists locally aggregated
traffic by **day, hour, source-device IP, and egress category** in SQLite. No
subscription content or telemetry is uploaded.

### Features

- Per-device LAN proxy traffic with editable device labels.
- Separates rule proxy, global proxy, direct, rejected, and unknown traffic.
- 1 / 30 / 90-day trends, daily drill-down, and hourly charts for both total
  and individual-device traffic.
- SQLite WAL persistence with a bounded active-connection state table; it
  stores aggregates rather than an ever-growing connection log.
- Double-click `启动流量面板.bat` to safely restart the old instance. It only
  terminates a process on port 3012 after confirming that it is this monitor.

### Getting started

1. Enable **Allow LAN** in Clash Verge and configure other devices to use this
   Windows computer's LAN IP and mixed proxy port.
2. Double-click `启动流量面板.bat`. The header shows LAN URLs such as
   `http://192.168.1.5:3012` that other private-network devices can open.
3. If another device cannot open the page, allow Python on **Private networks**
   in Windows Defender Firewall, or create a private-network-only inbound rule
   for TCP 3012.

The monitor first uses Clash Verge Rev's default Windows named pipe
`\\.\pipe\verge-mihomo` and keeps its controller secret only in process memory.
It then falls back to `http://127.0.0.1:9097` and `http://127.0.0.1:9090`.

### Security and data

- The dashboard listens on LAN interfaces but accepts only loopback and private
  network clients; public source addresses are rejected.
- Data is stored in `data/traffic.sqlite3`; deleting it clears history.
- Hour-level data starts from the first run of this version. Existing daily
  totals cannot be retroactively split into hourly values.
