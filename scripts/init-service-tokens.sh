#!/bin/sh
set -eu
umask 077
if [ -L .env.local ]; then
  echo "Отказ записи в символическую ссылку .env.local" >&2
  exit 1
fi
touch .env.local
chmod 600 .env.local
for name in ORDERS_SERVICE_TOKEN PAYMENTS_SERVICE_TOKEN; do
  if ! grep -q "^${name}=" .env.local; then
    token=$(openssl rand -hex 32)
    printf '\n%s=%s\n' "$name" "$token" >> .env.local
  fi
done
