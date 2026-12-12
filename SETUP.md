# netmon — Always-On MacBook Setup Guide (Self-Contained)

This release bundle contains everything you need to run `netmon` on your always-on Apple Silicon MacBook—no git clone, Rust toolchain, or source code required.

## Included Files
- `netmon` — Compiled Apple Silicon (`arm64`) single binary (embedded SQLite + web UI)
- `config.example.toml` — Default configuration (60s ping/health + 30m TestMy.net-style speed test)
- `deploy/install.sh` — Automated installer (strips macOS quarantine, sets admin password, installs `launchd` service with `caffeinate -s`)
- `deploy/com.netmon.agent.plist` — macOS `launchd` LaunchAgent template
- `deploy/cloudflared-config.yml.example` — Cloudflare Tunnel config template for your domain (e.g., `net.example.com`)

---

## Step 1: Unpack & Install `netmon`

If you downloaded `netmon-macos-arm64.tar.gz` from GitHub Releases:

```bash
tar -xzf netmon-macos-arm64.tar.gz
cd netmon-macos-arm64
xattr -dr com.apple.quarantine . 2>/dev/null || true
chmod +x deploy/install.sh
./deploy/install.sh
```

The installer will:
1. Copy `netmon` to `~/.local/bin/netmon`
2. Create `~/.config/netmon/config.toml` and `~/.local/share/netmon/netmon.db`
3. Prompt you for the web dashboard `admin` password (stored as an Argon2id hash)
4. Start `com.netmon.agent` in the background via `launchd` (wrapped in `caffeinate -s` so the MacBook stays awake on AC power)

Verify it is running locally:
```bash
curl -s http://127.0.0.1:3000/health
# Expected: {"ok":true,"service":"netmon"}
```

---

## Step 2: Expose Remotely via Cloudflare Tunnel ($0)

Replace `net.example.com` and `example.com` below with your own domain managed on Cloudflare DNS. Run these commands once on the always-on MacBook:

```bash
# 1. Install cloudflared
brew install cloudflared

# 2. Authenticate with Cloudflare (opens browser -> select your domain)
cloudflared tunnel login

# 3. Create the tunnel (note the UUID printed in the output)
cloudflared tunnel create netmon

# 4. Create DNS record: net.example.com -> netmon tunnel
cloudflared tunnel route dns netmon net.example.com
```

5. Create `~/.cloudflared/config.yml` (replace `<TUNNEL_UUID>`, `<YOUR_USER>`, and `net.example.com`):
```bash
mkdir -p ~/.cloudflared
cp deploy/cloudflared-config.yml.example ~/.cloudflared/config.yml
```
Edit `~/.cloudflared/config.yml` so it looks like:
```yaml
tunnel: <TUNNEL_UUID>
credentials-file: /Users/<YOUR_USER>/.cloudflared/<TUNNEL_UUID>.json

ingress:
  - hostname: net.example.com
    service: http://127.0.0.1:3000
  - service: http_status:404
```

6. Test the tunnel in the foreground first to confirm your `config.yml` and credentials path work:
```bash
cloudflared tunnel --config ~/.cloudflared/config.yml run netmon
```
Wait until you see **`Registered tunnel connection`** (visit `https://net.example.com` to confirm it loads), then press `Ctrl+C`.

7. Install and start `cloudflared` as a persistent background service on macOS (writes an explicit LaunchAgent pointing directly at `~/.cloudflared/config.yml` and `netmon` to avoid `cloudflared service install` path quirks):
```bash
CF_BIN="$(which cloudflared)"

cat > ~/Library/LaunchAgents/com.cloudflare.cloudflared.plist <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.cloudflare.cloudflared</string>
  <key>ProgramArguments</key>
  <array>
    <string>${CF_BIN}</string>
    <string>tunnel</string>
    <string>--config</string>
    <string>${HOME}/.cloudflared/config.yml</string>
    <string>run</string>
    <string>netmon</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>10</integer>
  <key>StandardOutPath</key>
  <string>${HOME}/Library/Logs/cloudflared.log</string>
  <key>StandardErrorPath</key>
  <string>${HOME}/Library/Logs/cloudflared.err.log</string>
</dict>
</plist>
EOF

launchctl bootout "gui/$(id -u)" ~/Library/LaunchAgents/com.cloudflare.cloudflared.plist 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.cloudflare.cloudflared.plist
launchctl kickstart -k "gui/$(id -u)/com.cloudflare.cloudflared"
```

8. Verify the background tunnel is connected (you should see active `CONNECTOR ID` rows):
```bash
cloudflared tunnel info netmon
```
*(If you ever see Cloudflare **Error 1033**, check `tail -n 30 ~/Library/Logs/cloudflared.err.log` or re-run the `launchctl` commands above.)*

9. Open **`https://net.example.com`** (your configured hostname) from any device and sign in with `admin` + the password you set in Step 1.

---

## Step 3: Keep the MacBook Always-On (Prevent Lid-Closed Sleep)

`caffeinate` prevents idle sleep while the lid is open, **but macOS forces clamshell sleep when the lid is closed** unless `disablesleep` is enabled.

Run this on the always-on MacBook (plugged into AC power; display still turns off after 5 min):

```bash
# Lid-closed / headless server mode:
sudo pmset -c sleep 0 disksleep 0 displaysleep 5
sudo pmset -a disablesleep 1
```

Verify with `pmset -g | grep -E "sleep|disablesleep"` (you should see `sleep 0` and `SleepDisabled 1`).  
*(To restore normal laptop sleep later: `sudo pmset -a disablesleep 0`.)*

`netmon` also automatically detects any sleep/wake gaps and logs them as `host_slept` rather than fake ISP outages.

---

## Day-to-Day Commands

```bash
# Check live logs
tail -f ~/Library/Logs/netmon.log ~/Library/Logs/netmon.err.log

# Run one manual CLI diagnostic (prints ping + TestMy.net-style speed & bufferbloat)
~/.local/bin/netmon run-once

# Reset dashboard password
~/.local/bin/netmon set-password --config ~/.config/netmon/config.toml

# Restart after editing ~/.config/netmon/config.toml
launchctl kickstart -k "gui/$(id -u)/com.netmon.agent"

# Stop service
launchctl bootout "gui/$(id -u)" ~/Library/LaunchAgents/com.netmon.agent.plist
```

---

## Upgrading Later

Download the latest `netmon-macos-arm64.tar.gz` from the GitHub Releases page, unpack, and re-run `./deploy/install.sh` — your existing `config.toml` and `netmon.db` history are preserved.
