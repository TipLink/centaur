#!/bin/sh
# Mints an ephemeral per-hand ECDSA P-256 MITM CA into the hand pod's
# memory-backed emptyDir volumes. Runs as the `hand-ca-init` init container.
#
# It takes no arguments or environment, so an admission policy can pin the image
# digest and this path. The private key is created under `umask 077` and stays
# in /etc/iron-proxy-ca; only the certificate is copied to /etc/centaur-hand.
set -eu
umask 077
if [ "$#" -ne 0 ]; then
  echo "hand-ca-init.sh takes no arguments" >&2
  exit 1
fi
key_file=/etc/iron-proxy-ca/ca-key.pem
cert_file=/etc/iron-proxy-ca/ca-cert.pem
hand_cert=/etc/centaur-hand/ca.crt
for p in "$key_file" "$cert_file" "$hand_cert"; do
  if [ -e "$p" ] || [ -L "$p" ]; then
    echo "ephemeral CA target already exists: $p" >&2
    exit 1
  fi
done
/usr/bin/openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 \
  -days 7 \
  -subj "/CN=centaur-hand-ephemeral-ca" \
  -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -addext "subjectKeyIdentifier=hash" \
  -addext "authorityKeyIdentifier=keyid:always" \
  -keyout "$key_file" \
  -out "$cert_file"
chmod 0600 "$key_file"
chmod 0444 "$cert_file"
cp "$cert_file" "$hand_cert"
chmod 0444 "$hand_cert"
test -s "$key_file"
test -s "$cert_file"
test -s "$hand_cert"
test ! -e /etc/centaur-hand/ca-key.pem
