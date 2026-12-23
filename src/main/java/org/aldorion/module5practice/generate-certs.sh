#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# Общий пароль только для переносимого учебного стенда.
password=module5-demo
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/certs"

openssl req -new -x509 -newkey rsa:3072 -nodes -sha256 -days 3650 \
  -subj '/CN=Module 5 Local CA' -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign' \
  -keyout "$work/ca.key" -out "$work/ca.crt"

keytool -importcert -noprompt -alias module5-ca -storetype PKCS12 \
  -file "$work/ca.crt" -keystore "$work/truststore.p12" -storepass "$password"

for name in kafka-1 kafka-2 kafka-3 admin producer consumer; do
  dir="$work/certs/$name"
  mkdir "$dir"
  cp "$work/truststore.p12" "$dir/truststore.p12"
  {
    echo 'basicConstraints=critical,CA:FALSE'
    echo 'keyUsage=critical,digitalSignature,keyEncipherment'
    if [[ $name == kafka-* ]]; then
      echo 'extendedKeyUsage=serverAuth,clientAuth'
      echo "subjectAltName=DNS:$name,DNS:localhost,IP:127.0.0.1"
    else
      echo 'extendedKeyUsage=clientAuth'
    fi
  } > "$work/extensions"

  openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$name" \
    -keyout "$work/$name.key" -out "$work/$name.csr"
  openssl x509 -req -sha256 -days 1095 -in "$work/$name.csr" \
    -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
    -CAserial "$work/ca.srl" -extfile "$work/extensions" -out "$work/$name.crt"
  openssl pkcs12 -export -name "$name" -in "$work/$name.crt" \
    -inkey "$work/$name.key" -certfile "$work/ca.crt" \
    -out "$dir/keystore.p12" -passout "pass:$password"
done

# В контейнерах Kafka работает от другого UID. Закрытый ключ CA в комплект не входит.
chmod 644 "$work"/certs/*/*.p12
mkdir -p certs
cp -R "$work/certs/." certs/
