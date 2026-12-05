#!/bin/bash
# The real broker of this recipe (e2e/admission/brokers/kafka.sh), with the
# topic its manifest writes, in three partitions: kafka-out makes no topic.
B="$(dirname "$0")/../../../../e2e/admission/brokers/kafka.sh"
if [ "$1" = start ]; then "$B" start "$2" && "$B" topic "$2" orders.enriched 3; else exec "$B" "$@"; fi
