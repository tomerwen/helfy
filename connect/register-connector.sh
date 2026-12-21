#!/bin/bash
MAX_TRIES=30
i=0


CONNECT_URL="http://connect:8083"
CONNECTOR_NAME="helfy-connector"
until curl -sf "$CONNECT_URL" > /dev/null; do
    i=$((i + 1))
    if [ "$i" -ge "$MAX_TRIES" ]; then
        echo "Kafka Connect not reachable after $MAX_TRIES attempts, giving up." >&2
        exit 1
    fi
    echo "Waiting for Kafka Connect... ($i/$MAX_TRIES)"
    sleep 5
done
STATUS=$(curl -s -o /dev/null -w "%{http_code}" \
    "$CONNECT_URL/connectors/$CONNECTOR_NAME")

if [ "$STATUS" = "200" ]; then
    echo "Connector already exists."
else
    echo "Registering MySQL connector..."

    curl -f -i -X POST \
        -H "Content-Type: application/json" \
        --data @/config/mysql-connector.json \
        "$CONNECT_URL/connectors"
fi