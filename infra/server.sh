#!/bin/bash
# Sets up one server. infra/servers.yml writes /opt/cdc/.env and runs this on the first start.
# Run it again to fetch changed project files and restart what changed: sudo bash /opt/cdc/infra/server.sh
set -euo pipefail
cd /opt/cdc
source .env
export AWS_DEFAULT_REGION=us-east-1

# Fetch the files, then start over, because this script may have changed too.
if [ "${1:-}" != fetched ]; then
  aws s3 sync "$DEPLOY_FILES" . --no-progress
  exec bash infra/server.sh fetched
fi

dnf install -y -q docker cronie python3.11 # check.py needs Python 3.11
plugin=/usr/local/lib/docker/cli-plugins/docker-compose
if [ ! -x $plugin ]; then
  mkdir -p "$(dirname $plugin)"
  curl -fsSLo /tmp/docker-compose https://github.com/docker/compose/releases/download/v2.32.4/docker-compose-linux-x86_64
  echo "ed1917fb54db184192ea9d0717bcd59e3662ea79db48bff36d3475516c480a6b  /tmp/docker-compose" | sha256sum -c
  install /tmp/docker-compose $plugin
fi
systemctl enable --now docker crond # both also start after every reboot

# The disk alarm in infra/servers.yml reads this number.
echo "*/5 * * * * root aws cloudwatch put-metric-data --region us-east-1 --namespace subscription-cdc --metric-name DiskUsedPercent --value \$(df --output=pcent / | tr -dc 0-9)" > /etc/cron.d/disk-used

# Debezium gives up if only the Database server restarts. So every minute, restart a connector that has failed.
if [ "$SERVICE" = connect ]; then
  for name in subscriptions iceberg-sink; do
    echo "* * * * * root curl -s -o /dev/null -X POST 'http://localhost:8083/connectors/$name/restart?includeTasks=true&onlyFailed=true'"
  done > /etc/cron.d/restart-failed-connectors
fi

if [ -z "${POSTGRES_PASSWORD:-}" ]; then
  password=$(aws secretsmanager get-secret-value --secret-id "$PASSWORD_SECRET" --query SecretString --output text)
  echo "POSTGRES_PASSWORD=$password" >> .env
fi

docker compose up -d "$SERVICE"

# Update the Silver and Gold tables every 5 minutes. docker-compose.yml makes sure two runs never overlap.
if [ "$SERVICE" = connect ]; then
  docker compose build -q dbt
  echo "*/5 * * * * root cd /opt/cdc && docker compose run --rm -T dbt build --exclude-resource-type unit_test --no-use-colors 2>&1 | logger -t dbt" > /etc/cron.d/dbt
fi
