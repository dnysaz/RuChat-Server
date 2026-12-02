#!/usr/bin/env bash
# Install the RuChat server on a VPS (systemd, TLS, WebSocket).
#
# Run as root from the repository root:
#   sudo ./install.sh
#
# What it does:
#   1. builds the release binary
#   2. installs the binary to /usr/local/bin/ruchat-server
#   3. creates the API key at /etc/ruchat/api.key (mode 0600)
#   4. creates a self-signed TLS certificate at /etc/ruchat/tls/ (if missing)
#   5. installs the systemd unit (listens on 0.0.0.0:9443 with TLS)
#   6. restarts the service and prints the TLS fingerprint (SHA-256, hex) + API key
#
# The TLS fingerprint is what clients must pin to verify the self-signed
# certificate of this server (see: ruchat-client --cert-fingerprint).

BIN=/usr/local/bin/ruchat-server
UNIT=/etc/systemd/system/ruchat-server.service
KEYDIR=/etc/ruchat
TLSDIR=/etc/ruchat/tls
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

echo "==> TLS certificate ${TLSDIR}/cert.pem (self-signed, 10 years)"
install -d -o "${SERVICE_USER}" -g "${SERVICE_USER}" -m 0700 "${TLSDIR}"
if [[ ! -f "${TLSDIR}/cert.pem" ]]; then
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
        -days 3650 -subj "/CN=ruchat-server" \
        -addext "subjectAltName=IP:127.0.0.1,DNS:ruchat.local" \
        -keyout "${TLSDIR}/key.pem" -out "${TLSDIR}/cert.pem"
    chmod 0600 "${TLSDIR}/key.pem"
fi
chmod 0644 "${TLSDIR}/cert.pem"
chown "${SERVICE_USER}:${SERVICE_USER}" "${TLSDIR}/cert.pem" "${TLSDIR}/key.pem"

echo "==> systemd unit"
install -m 0644 deploy/ruchat-server.service "${UNIT}"
systemctl daemon-reload
systemctl enable ruchat-server >/dev/null 2>&1
systemctl restart ruchat-server
sleep 1

systemctl --no-pager --lines=6 status ruchat-server || true

echo
echo "==> TLS certificate fingerprint (SHA-256, hex) — give this to the client:"
"${BIN}" --tls-cert "${TLSDIR}/cert.pem" --tls-key "${TLSDIR}/key.pem" --show-fingerprint
echo
echo "==> API key (share only with trusted client users):"
"${BIN}" --key-file "${KEYDIR}/api.key" --show-key
echo
echo "server listens on 0.0.0.0:9443 (TLS, self-signed)."
echo "client connects with: ruchat-client --server wss://<VPS_IP>:9443 --api-key <key> --cert-fingerprint <fingerprint>"
