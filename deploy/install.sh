#!/usr/bin/env bash
set -euo pipefail

# Installs netmon + launchd background service on an Apple Silicon MacBook.
# Run this script ON THE TARGET always-on MacBook from the unpacked release folder.

if [[ "$(uname -m)" != "arm64" ]]; then
  echo "Warning: This release binary targets Apple Silicon (arm64), detected $(uname -m)."
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

BIN_SRC=""
if [[ -f "${ROOT_DIR}/netmon" ]]; then
  BIN_SRC="${ROOT_DIR}/netmon"
elif [[ -f "${ROOT_DIR}/target/release/netmon" ]]; then
  BIN_SRC="${ROOT_DIR}/target/release/netmon"
elif [[ -f "${ROOT_DIR}/target/aarch64-apple-darwin/release/netmon" ]]; then
  BIN_SRC="${ROOT_DIR}/target/aarch64-apple-darwin/release/netmon"
else
  echo "Error: netmon binary not found next to deploy/install.sh."
  exit 1
fi

INSTALL_BIN="${HOME}/.local/bin/netmon"
CONFIG_DIR="${HOME}/.config/netmon"
DATA_DIR="${HOME}/.local/share/netmon"
LAUNCH_AGENTS="${HOME}/Library/LaunchAgents"
PLIST_DEST="${LAUNCH_AGENTS}/com.netmon.agent.plist"

mkdir -p "$(dirname "${INSTALL_BIN}")" "${CONFIG_DIR}" "${DATA_DIR}" "${LAUNCH_AGENTS}" "${HOME}/Library/Logs"

cp "${BIN_SRC}" "${INSTALL_BIN}"
chmod +x "${INSTALL_BIN}"

# Remove macOS Gatekeeper quarantine attribute (added when downloaded via Safari/Chrome)
xattr -dr com.apple.quarantine "${INSTALL_BIN}" 2>/dev/null || true

if [[ ! -f "${CONFIG_DIR}/config.toml" ]]; then
  cp "${ROOT_DIR}/config.example.toml" "${CONFIG_DIR}/config.toml"
  sed -i '' "s|db_path = \"netmon.db\"|db_path = \"${DATA_DIR}/netmon.db\"|g" "${CONFIG_DIR}/config.toml"
  sed -i '' "s|cookie_secure = false|cookie_secure = true|g" "${CONFIG_DIR}/config.toml"
  echo "Created ${CONFIG_DIR}/config.toml"
else
  echo "Keeping existing ${CONFIG_DIR}/config.toml"
fi

echo ""
echo "Set the web dashboard admin password (username: admin):"
"${INSTALL_BIN}" set-password --config "${CONFIG_DIR}/config.toml"

sed "s|__HOME__|${HOME}|g" "${SCRIPT_DIR}/com.netmon.agent.plist" > "${PLIST_DEST}"

# Reload launchd agent cleanly
launchctl bootout "gui/$(id -u)" "${PLIST_DEST}" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "${PLIST_DEST}"
launchctl kickstart -k "gui/$(id -u)/com.netmon.agent"

echo ""
echo "============================================================"
echo " netmon is installed and running!"
echo "============================================================"
echo "  Local dashboard : http://127.0.0.1:3000"
echo "  Logs            : ~/Library/Logs/netmon.log"
echo "  Errors          : ~/Library/Logs/netmon.err.log"
echo "  Config          : ${CONFIG_DIR}/config.toml"
echo "  Database        : ${DATA_DIR}/netmon.db"
echo ""
echo "Next: expose remotely at https://net.example.com (your domain) via Cloudflare Tunnel."
echo "See SETUP.md in this folder for the exact copy-paste commands."
