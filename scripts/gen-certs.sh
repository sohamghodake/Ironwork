#!/usr/bin/env bash
# Generates the cluster CA and a shared service certificate covering every
# component hostname in the compose network. All service-to-service gRPC is
# mutual TLS — nothing connects until this has run (`make certs`).
#
# Uses mkcert when it is installed (dev machines); otherwise falls back to
# plain openssl (servers, CI), producing the same three files.
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p certs

HOSTS=(
  gateway observer statemanager-1 statemanager-2
  scheduler-1 scheduler-2 scheduler-3
  worker-1 worker-2 worker-3
  localhost 127.0.0.1 ::1
)

if command -v mkcert >/dev/null 2>&1; then
  # mkcert creates its local CA on first use. We never run `mkcert -install`:
  # the CA reaches services as a mounted file, not via system trust stores.
  mkcert -client \
    -cert-file certs/service.pem \
    -key-file certs/service-key.pem \
    "${HOSTS[@]}"
  cp "$(mkcert -CAROOT)/rootCA.pem" certs/ca.pem
else
  echo "mkcert not found: generating a private CA with openssl"
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT

  # The CA key stays in ./certs (gitignored) so re-running only reissues the
  # service certificate.
  if [[ ! -f certs/ca-key.pem ]]; then
    openssl req -x509 -newkey rsa:3072 -nodes -days 3650 -sha256 \
      -keyout certs/ca-key.pem -out certs/ca.pem \
      -subj "/O=ironwork/CN=ironwork cluster CA" \
      -addext "basicConstraints=critical,CA:TRUE" \
      -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
  fi

  san=""
  for h in "${HOSTS[@]}"; do
    if [[ $h =~ ^[0-9.]+$ || $h == *:* ]]; then san+="IP:$h,"; else san+="DNS:$h,"; fi
  done
  {
    echo "basicConstraints=CA:FALSE"
    echo "keyUsage=critical,digitalSignature,keyEncipherment"
    echo "extendedKeyUsage=serverAuth,clientAuth"
    echo "subjectAltName=${san%,}"
  } >"$tmp/ext.cnf"

  openssl req -newkey rsa:2048 -nodes -sha256 \
    -keyout certs/service-key.pem -out "$tmp/service.csr" \
    -subj "/O=ironwork/CN=ironwork service" 2>/dev/null
  openssl x509 -req -in "$tmp/service.csr" -CA certs/ca.pem -CAkey certs/ca-key.pem \
    -CAcreateserial -CAserial "$tmp/ca.srl" -days 825 -sha256 \
    -extfile "$tmp/ext.cnf" -out certs/service.pem 2>/dev/null
  # Containers read the mounted key as a non-root user.
  chmod 644 certs/service-key.pem
fi

echo "mTLS material written to ./certs (gitignored)"
