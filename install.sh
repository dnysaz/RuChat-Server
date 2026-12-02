#!/usr/bin/env bash
# Install the RuChat server on a VPS (systemd). Run as root from the repository root.
set -euo pipefail

BIN=/usr/local/bin/ruchat-server
UNIT=/etc/systemd/system/ruchat-server.service
KEYDIR=/etc/ruchat
SERVICE_USER=ruchat

if [[ ${EUID} -ne 0 ]]; then
    echo "run as root: sudo ./install.sh" >&2
    exit 1
fi
if [[ ! -f Cargo.toml || ! -d deploy ]]; then
    echo "run this from the repository root (Cargo.toml and deploy/ must exist)" >&2
    exit 1
fi
if ! command -v cargo >/dev/null 2>&1; then
    echo "cargo is not installed. Install rustup first:" >&2
    echo '  curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal' >&2
    exit 1
fi

echo "==> building release (takes a few minutes on a small VPS)"
cargo build --release --locked

echo "==> installing binary -> ${BIN}"
install -d /usr/local/bin
install -m 0755 target/release/ruchat-server "${BIN}"

echo "==> system user '${SERVICE_USER}'"
if ! id -u "${SERVICE_USER}" >/dev/null 2>&1; then
    useradd --system --no-create-home --shell /usr/sbin/nologin "${SERVICE_USER}"
fi

echo "==> key directory ${KEYDIR} (0700)"
install -d -o "${SERVICE_USER}" -g "${SERVICE_USER}" -m 0700 "${KEYDIR}"

echo "==> systemd unit"
install -m 0644 deploy/ruchat-server.service "${UNIT}"
systemctl daemon-reload
systemctl enable ruchat-server >/dev/null 2>&1
systemctl restart ruchat-server
sleep 1

systemctl --no-pager --lines=6 status ruchat-server || true

echo
echo "==> API key (share only with trusted client users):"
"${BIN}" --key-file "${KEYDIR}/api.key" --show-key
echo
echo "server listens on 127.0.0.1:9001 (behind nginx / wss)."
