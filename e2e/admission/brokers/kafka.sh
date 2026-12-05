#!/bin/bash
# Real-broker leg for Kafka recipes: a throwaway one-node Apache Kafka (KRaft),
# the official image. On <port> it takes SASL over plaintext with
# SCRAM-SHA-256, for the user the recipes' overrides.json seed. Inside the
# container, plaintext on 19092 serves the broker's own tools.
#   kafka.sh start <port>                     (blocks until the broker is up, prints READY)
#   kafka.sh topic <port> <topic> <partitions>
#   kafka.sh produce <port> <topic>           (one record per line of stdin)
#   kafka.sh consume <port> <topic> <n>       (its first n records, one a line:
#                                              headers, key and value, tab-separated)
#   kafka.sh stop <port>
# The JVM starts in about 10 s, and each tool in a few seconds.
set -u
. "$(dirname "$0")/../../lib.sh"
IMAGE=apache/kafka:4.4.0
# the test user of the admission, the same as in the recipes' overrides.json
USER_NAME=vejas
USER_PASS=vejas-admission
P=${2:-}
case $P in ''|*[!0-9]*) echo "usage: kafka.sh start|topic|produce|consume|stop <port> ..."; exit 2;; esac
NAME=vejas-kafka-$P
DIR=${TMPDIR:-/tmp}/vejas-kafka-$P
tool() { local t=$1; shift; docker exec -i "$NAME" "/opt/kafka/bin/$t" --bootstrap-server localhost:19092 "$@"; }
case "$1" in
  start)
    mkdir -p "$DIR"
    {
      echo "process.roles=broker,controller"
      echo "node.id=1"
      echo "controller.quorum.voters=1@localhost:19093"
      echo "controller.listener.names=CONTROLLER"
      echo "listeners=INTERNAL://:19092,CONTROLLER://:19093,SASL_PLAINTEXT://:$P"
      echo "advertised.listeners=INTERNAL://localhost:19092,SASL_PLAINTEXT://127.0.0.1:$P"
      echo "listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT"
      echo "inter.broker.listener.name=INTERNAL"
      echo "sasl.enabled.mechanisms=SCRAM-SHA-256"
      echo "listener.name.sasl_plaintext.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;"
      echo "log.dirs=/tmp/kraft-logs"
      echo "offsets.topic.replication.factor=1"
      echo "transaction.state.log.replication.factor=1"
      echo "transaction.state.log.min.isr=1"
      # a recipe's topic is made by its broker.sh: nothing else makes one
      echo "auto.create.topics.enable=false"
    } > "$DIR/server.properties"
    cat > "$DIR/start.sh" << START
#!/bin/bash
set -e
/opt/kafka/bin/kafka-storage.sh format -t "\$(/opt/kafka/bin/kafka-storage.sh random-uuid)" \\
  -c /kafka/server.properties --add-scram 'SCRAM-SHA-256=[name=$USER_NAME,password=$USER_PASS]'
exec /opt/kafka/bin/kafka-server-start.sh /kafka/server.properties
START
    # the image runs as a user of its own
    chmod -R a+rX "$DIR"
    docker run -d --rm --name "$NAME" -p "127.0.0.1:$P:$P" -v "$DIR:/kafka:ro" \
      --entrypoint /bin/bash "$IMAGE" /kafka/start.sh > /dev/null || exit 1
    for _ in $(seq 90); do
      docker logs "$NAME" 2>&1 | matches 'Kafka Server started' && { echo READY; exit 0; }
      sleep 1
    done
    echo "kafka never came up: $(docker logs "$NAME" 2>&1 | tail -1)"
    docker rm -f "$NAME" > /dev/null 2>&1; exit 1;;
  topic)
    tool kafka-topics.sh --create --topic "$3" --partitions "$4" --replication-factor 1 > /dev/null;;
  produce)
    tool kafka-console-producer.sh --topic "$3" > /dev/null;;
  consume)
    # the headers as name:value, comma-separated (NO_HEADERS when none). The
    # tool can say a word of its own on stdout first, so only the last n
    # lines are kept. It gives up after 30 s without a record.
    tool kafka-console-consumer.sh --topic "$3" --from-beginning --max-messages "$4" --timeout-ms 30000 \
      --formatter-property print.headers=true --formatter-property print.key=true | tail -n "$4";;
  stop)
    docker rm -f "$NAME" > /dev/null 2>&1; rm -rf "$DIR";;
  *)
    echo "usage: kafka.sh start|topic|produce|consume|stop <port> ..."; exit 2;;
esac
