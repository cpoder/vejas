#!/bin/bash
# A throwaway RabbitMQ with the queue this recipe uses, which the bridge does
# not make: a queue is its owner's.
set -u
"$(dirname "$0")/../../../../e2e/admission/brokers/rabbitmq.sh" "$@" || exit 1
[ "$1" = start ] || exit 0
docker exec -i "rmq-$2" sh -c 'cat > /tmp/queue.json && chmod 644 /tmp/queue.json && rabbitmqctl -q import_definitions /tmp/queue.json' <<'JSON'
{"queues": [{"name": "cert.loop", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}}]}
JSON
