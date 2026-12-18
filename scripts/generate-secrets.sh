#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
if [ -e .env ]; then
  echo '.env already exists; preserve your keys or rotate deliberately.' >&2
  exit 1
fi
umask 077
task_admin=$(openssl rand -base64 32)
task_key=$(openssl rand -base64 32)
sed -e "s|^ADMIN_TOKEN=$|ADMIN_TOKEN=$task_admin|" \
    -e "s|^ENCRYPTION_KEY=$|ENCRYPTION_KEY=$task_key|" .env.example > .env
echo '.env generated. Keep it private and back up ENCRYPTION_KEY separately.'
