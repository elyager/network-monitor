<img src="assets/icon.svg" width="64" height="64" alt="">

# netmon

A lightweight, single-binary Rust network monitor for an always-on Apple Silicon MacBook that follows **TestMy.net's single-stream methodology** against **Cloudflare's edge** (`speed.cloudflare.com`), with built-in SQLite storage, bufferbloat measurement, automatic multi-ISP comparison, sleep-vs-outage detection, and a password-protected web dashboard ready for **Cloudflare Tunnel**.

---

## Demo & Screenshots

![netmon 10-second live demo](assets/demo-promo.gif)

*(Full HD 10-second MP4: [`assets/demo-promo.mp4`](assets/demo-promo.mp4))*

### Dashboard Overview (Single-Stream Speed, Bufferbloat & Continuous 1-Min Ping)
![netmon dashboard overview](assets/screenshot-dashboard.png)

### Side-by-Side Provider Comparison & Cloudflare L4 TCP Telemetry
![netmon provider comparison](assets/screenshot-comparison.png)

---

## Why This Design?

Most network monitors run multi-threaded burst speed tests that mask real-world bottlenecks and waste tens of GB/day. `netmon` splits monitoring into two tiers:

1. **Tier 1 — Fast Health Probe (every 60s, ~20 MB/day):**
   - Pings your **auto-detected local gateway/router** alongside **`1.1.1.1`** and **`8.8.8.8`** (10 packets each → min / p50 / p95 / p99 / jitter / packet loss). Immediately isolates **Wi-Fi/router issues** from **ISP issues**.
   - Times **DNS resolution** and a zero-byte **Cloudflare HTTPS TTFB** probe (subtracting Cloudflare's `Server-Timing` edge/worker processing ms).
   - Compares wall-clock time against monotonic time to detect **MacBook sleep** and log `host_slept` instead of fake ISP outages.

2. **Tier 2 — TestMy.net-Style Single-Stream Speed & Bufferbloat Test (every 30m ± 60s jitter, ~2 GB/day):**
   - **Single-stream HTTP/1.1 (`Classic Linear`):** One TCP connection, zero parallel socket inflation.
   - **Adaptive `SmarTest` chunk ladder:** Warms up with 512 KB, then steps up (`1 MB → 4 MB → 12 MB → 25 MB → 50 MB`) to target ~5s of sustained transfer, outlasting TCP slow-start and ISP short burst windows.
   - **Incompressible & cache-busted:** Enforces TLS 1.3 + `Accept-Encoding: identity` + `Cache-Control: no-store` + unique `measId` on downloads, and streams freshly generated `Xoshiro256++` random bytes directly from RAM on uploads.
   - **Loaded Latency (Bufferbloat):** Runs concurrent 250 ms latency probes during download and upload to measure idle vs. loaded latency delta (`dl_bloat_ms`, `ul_bloat_ms`).
   - **Cloudflare `cfL4` Server TCP Telemetry:** Parses Cloudflare's `server-timing: cfL4` header to record server-observed TCP RTT, retransmits, lost packets, and `cwnd`.
   - **Local Contention Check:** Reads macOS NIC byte counters (`netstat -ibn`) during transfers to flag `contended = true` when another app on the MacBook was saturating the link.

---

## Release & Download (GitHub)

Pushing a version tag (e.g. `git tag v0.1.0 && git push origin v0.1.0`) triggers [`.github/workflows/release.yml`](.github/workflows/release.yml), which builds and publishes `netmon-macos-arm64.tar.gz` + SHA256 checksum on GitHub Releases.

Or build locally on Apple Silicon:
```bash
cargo build --release
```

---

## Install on an Always-On Apple Silicon MacBook

Download `netmon-macos-arm64.tar.gz` from the **Releases** tab on GitHub (or build locally with `cargo build --release`). The release tarball is 100% self-contained (includes the `netmon` binary, `config.example.toml`, `SETUP.md`, and all `deploy/` scripts & templates).

1. **Unpack and install** on the target MacBook:
   ```bash
   tar -xzf netmon-macos-arm64.tar.gz
   cd netmon-macos-arm64
   xattr -dr com.apple.quarantine . 2>/dev/null || true
   chmod +x deploy/install.sh
   ./deploy/install.sh
   ```
   The installer:
   - Installs `netmon` to `~/.local/bin/netmon`
   - Creates `~/.config/netmon/config.toml` and `~/.local/share/netmon/netmon.db`
   - Prompts you to set the admin password (stored as an Argon2id hash in SQLite)
   - Registers and starts a `launchd` LaunchAgent (`com.netmon.agent`) wrapped in `caffeinate -s` so the MacBook stays awake on AC power (with screen off) and auto-restarts on reboot.

2. **Prevent clamshell (lid-closed) sleep on AC power:**
   `caffeinate` prevents idle sleep with the lid open, but macOS forces clamshell sleep when the lid is closed unless disabled:
   ```bash
   sudo pmset -c sleep 0 disksleep 0 displaysleep 5
   sudo pmset -a disablesleep 1
   ```
   *(To restore normal laptop sleep later: `sudo pmset -a disablesleep 0`.)*

---

## Expose Remotely via Cloudflare Tunnel ($0)

Replace `net.example.com` below with your own domain managed on Cloudflare DNS. Run these commands once on the always-on MacBook:

```bash
# 1. Install cloudflared
brew install cloudflared

# 2. Authenticate with your Cloudflare account (opens browser, select your domain)
cloudflared tunnel login

# 3. Create a named tunnel
cloudflared tunnel create netmon

# 4. Route DNS: net.example.com -> netmon tunnel
cloudflared tunnel route dns netmon net.example.com
```

5. Copy `deploy/cloudflared-config.yml.example` to `~/.cloudflared/config.yml` and fill in your tunnel UUID, macOS username, and hostname:
   ```yaml
   tunnel: <TUNNEL_UUID>
   credentials-file: /Users/<YOUR_USER>/.cloudflared/<TUNNEL_UUID>.json

   ingress:
     - hostname: net.example.com
       service: http://127.0.0.1:3000
     - service: http_status:404
   ```

6. Test the tunnel in the foreground first (wait for `Registered tunnel connection`, then press `Ctrl+C`):
   ```bash
   cloudflared tunnel --config ~/.cloudflared/config.yml run netmon
   ```

7. Install and start `cloudflared` as an always-on background LaunchAgent on macOS (see [SETUP.md](SETUP.md) for the full copy-paste `com.cloudflare.cloudflared.plist` snippet), then verify active connections:
   ```bash
   cloudflared tunnel info netmon
   ```

Visit **`https://net.example.com`** (your configured hostname) and sign in with `admin` and the password you set during installation.

---

## Useful CLI Commands

```bash
# Run one fast probe + one TestMy.net-style speed test (prints summary, no server)
netmon run-once

# Run only the fast ping/DNS/HTTP check in JSON format
netmon run-once --fast-only --json

# Change admin password
netmon set-password --config ~/.config/netmon/config.toml

# Export last 30 days of speed tests to CSV
netmon export --config ~/.config/netmon/config.toml --kind speed --format csv --range 30d > speeds.csv
```

### Managing the macOS Service
```bash
# View logs
tail -f ~/Library/Logs/netmon.log ~/Library/Logs/netmon.err.log

# Restart service after editing ~/.config/netmon/config.toml
launchctl kickstart -k gui/$(id -u)/com.netmon.agent

# Stop and unload service
launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.netmon.agent.plist
```
