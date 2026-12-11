#!/usr/bin/env bash
#
# Test PKI for the TLS and SASL EXTERNAL integration scenarios.
#
#   ca.crt / ca.key           the test CA — every broker trusts it for client
#                             certificates, the specs trust it for the broker
#   server.crt / server.key   broker identity (SAN: localhost, 127.0.0.1 and
#                             the compose service names)
#   server.pem                server key + certificate chain in one file, the
#                             layout Artemis' PEM key store reads
#   client.crt / client.key   CN=integ-client — the identity SASL EXTERNAL
#                             maps to a broker user
#   rogue.crt / rogue.key     CN=integ-client again, but self-signed: same
#                             name, no trust — what a broker must refuse
#
# Generated, never committed: nothing here is a secret worth keeping, but a
# private key in git is noise for every secret scanner, and a committed
# certificate expires one day and breaks the suite. Idempotent: existing files
# are kept while the server certificate has more than a day to live.
#
# Called by the Jest globalSetup and by the CI workflows before
# `docker compose up`, because the brokers mount these files at boot.
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)/generated"
mkdir -p "$DIR"
cd "$DIR"

if [ -f server.pem ] && [ -f client.key ] && [ -f rogue.key ] \
  && openssl x509 -checkend 86400 -noout -in server.crt >/dev/null 2>&1; then
  exit 0
fi

rm -f ./*.crt ./*.key ./*.pem ./*.csr ./*.srl ./*.ext

# PKCS#8 keys: OpenSSL 3 writes them by default, LibreSSL and older OpenSSL
# write PKCS#1 — and the Java PEM readers only take PKCS#8. Normalised here.
newkey() {
  openssl genrsa -out "$1.tmp" 2048 2>/dev/null
  openssl pkcs8 -topk8 -nocrypt -in "$1.tmp" -out "$1"
  rm -f "$1.tmp"
}

newkey ca.key
openssl req -x509 -new -key ca.key -sha256 -days 3650 \
  -subj "/CN=nestjs-amqp integration test CA" -out ca.crt

cat > server.ext <<'EOF'
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost, IP:127.0.0.1, DNS:rabbitmq, DNS:artemis, DNS:qpid
EOF
newkey server.key
openssl req -new -key server.key -subj "/CN=localhost" -out server.csr
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -sha256 -days 825 -extfile server.ext -out server.crt 2>/dev/null

cat > client.ext <<'EOF'
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = clientAuth
EOF
newkey client.key
openssl req -new -key client.key -subj "/CN=integ-client" -out client.csr
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -sha256 -days 825 -extfile client.ext -out client.crt 2>/dev/null

newkey rogue.key
openssl req -x509 -new -key rogue.key -sha256 -days 825 \
  -subj "/CN=integ-client" -out rogue.crt

cat server.key server.crt ca.crt > server.pem

rm -f ./*.csr ./*.srl ./*.ext
# Read by the broker processes, which run under their own uid in the
# containers. Test material only.
chmod 644 ./*
echo "[integration:tls] test PKI generated in $DIR"
