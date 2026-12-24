#!/usr/bin/env bash
# A one-node Apache Kafka broker (KRaft) for the tests of the vendored client,
# third_party/rskafka, and of kafka-in (ADR-0044). It listens in plaintext, in
# SASL over plaintext, in SASL over TLS, with PLAIN, SCRAM-SHA-256,
# SCRAM-SHA-512 and OAUTHBEARER (the broker's validator for unsigned test
# tokens), and over TLS with a client certificate (mutual TLS). It holds the
# topics the tests read, some written by the broker's own Java producer, one
# by its transactional copier.
#
#   e2e/kafka/broker.sh start <image tag> <dir>   e.g. start 3.7.2 /tmp/kafka
#   e2e/kafka/broker.sh java-check <dir>          the Java consumer reads what
#                                                 the tests wrote, in each codec
#   e2e/kafka/broker.sh corrupt <dir> <topic> <offset>
#                                                 flip the last byte of the batch
#                                                 at <offset> of partition 0, on
#                                                 disk: its CRC fails
#   e2e/kafka/broker.sh delta <dir> <topic> <offset> <delta>
#                                                 write <delta> as the last offset
#                                                 delta of that batch, on disk:
#                                                 its CRC fails, and its header
#                                                 gives a last offset it does
#                                                 not have
#   e2e/kafka/broker.sh length <dir> <topic> <offset> <bytes>
#                                                 make the length field of that
#                                                 batch, outside its CRC, <bytes>
#                                                 longer on disk
#   e2e/kafka/broker.sh stop <dir>
#
# <dir> gets the certificates, the configuration, the container's name and an
# env file with what the tests read: KAFKA_PLAINTEXT, KAFKA_SASL_PLAINTEXT,
# KAFKA_SASL_SSL, KAFKA_SSL, KAFKA_CA, KAFKA_CLIENT_CERT and KAFKA_CLIENT_KEY
# (the files of a client certificate the CA signed), and KAFKA_TXN_TOPIC, the
# topic the broker's transactional copier wrote. The listeners are on
# 127.0.0.1 from KAFKA_PORT (default 49092): plaintext on it, the controller
# on +1, SASL over plaintext on +2, SASL over TLS on +3 and mutual TLS on +4.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"

CODECS="none gzip lz4 snappy zstd"
USER_NAME=alice
USER_PASS=alice-secret

die() { echo "broker.sh: $*" >&2; exit 1; }

# the JVM's own notices, which the newer images print on stdout as well
quiet() { grep -v -E '^\[[0-9.]+s\]\[|^WARNING: |^$|cgroup|deprecat'; }

start() {
  local tag=$1 dir=$2
  local p=${KAFKA_PORT:-49092}
  local name="vejas-kafka-test-$$-$RANDOM"
  mkdir -p "$dir/certs"

  # a CA of its own and the broker's certificate, for localhost
  (
    cd "$dir/certs"
    openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem \
      -days 2 -subj "/CN=vejas-kafka-test-ca" 2>/dev/null
    openssl req -newkey rsa:2048 -nodes -keyout broker.key -out broker.csr \
      -subj "/CN=localhost" 2>/dev/null
    printf '%s\n' 'subjectAltName=DNS:localhost,IP:127.0.0.1' 'basicConstraints=CA:FALSE' \
      'keyUsage=digitalSignature,keyEncipherment' 'extendedKeyUsage=serverAuth' > ext.cnf
    openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
      -out broker.crt -days 2 -extfile ext.cnf 2>/dev/null
    # the broker's PEM keystore: its key, then its chain
    cat broker.key broker.crt ca.pem > broker-keystore.pem
    # a client's, for the listener that asks for one
    openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr \
      -subj "/CN=vejas-kafka-test-client" 2>/dev/null
    printf '%s\n' 'basicConstraints=CA:FALSE' 'keyUsage=digitalSignature,keyEncipherment' \
      'extendedKeyUsage=clientAuth' > client-ext.cnf
    openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
      -out client.crt -days 2 -extfile client-ext.cnf 2>/dev/null
  )

  local jaas_plain="org.apache.kafka.common.security.plain.PlainLoginModule required user_$USER_NAME=\"$USER_PASS\";"
  local jaas_scram="org.apache.kafka.common.security.scram.ScramLoginModule required;"
  local jaas_oauth="org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"admin\";"
  {
    echo "process.roles=broker,controller"
    echo "node.id=1"
    echo "controller.quorum.voters=1@localhost:$((p + 1))"
    echo "controller.listener.names=CONTROLLER"
    echo "listeners=PLAINTEXT://:$p,CONTROLLER://:$((p + 1)),SASL_PLAINTEXT://:$((p + 2)),SASL_SSL://:$((p + 3)),SSL://:$((p + 4))"
    echo "advertised.listeners=PLAINTEXT://localhost:$p,SASL_PLAINTEXT://localhost:$((p + 2)),SASL_SSL://localhost:$((p + 3)),SSL://localhost:$((p + 4))"
    echo "listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT,SASL_SSL:SASL_SSL,SSL:SSL"
    # mutual TLS: a client shows a certificate the test CA signed
    echo "listener.name.ssl.ssl.client.auth=required"
    echo "listener.name.ssl.ssl.truststore.type=PEM"
    echo "listener.name.ssl.ssl.truststore.location=/kafka/certs/ca.pem"
    echo "inter.broker.listener.name=PLAINTEXT"
    echo "sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512,OAUTHBEARER"
    for l in sasl_plaintext sasl_ssl; do
      echo "listener.name.$l.plain.sasl.jaas.config=$jaas_plain"
      echo "listener.name.$l.scram-sha-256.sasl.jaas.config=$jaas_scram"
      echo "listener.name.$l.scram-sha-512.sasl.jaas.config=$jaas_scram"
      # with no validator configured, the broker takes unsigned tokens: tests only
      echo "listener.name.$l.oauthbearer.sasl.jaas.config=$jaas_oauth"
    done
    echo "ssl.keystore.type=PEM"
    echo "ssl.keystore.location=/kafka/certs/broker-keystore.pem"
    echo "log.dirs=/tmp/kraft-logs"
    echo "num.partitions=1"
    # the tests write records dated 2023, so they compare exactly: with the
    # default retention of 7 days, the broker's first retention pass would
    # delete them before java-check reads them back
    echo "log.retention.ms=-1"
    echo "offsets.topic.replication.factor=1"
    echo "transaction.state.log.replication.factor=1"
    echo "transaction.state.log.min.isr=1"
    echo "group.initial.rebalance.delay.ms=0"
    # the broker's default: it creates a topic a metadata request names and
    # lets it create. The client never lets it (ADR-0044), and
    # a_missing_topic_is_never_created checks that against this broker.
    echo "auto.create.topics.enable=true"
    # rights: everyone may do everything, but on a topic that a test gives an
    # ACL. The plaintext listeners, which carry no name, are the administrator's
    echo "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer"
    echo "super.users=User:ANONYMOUS"
    echo "allow.everyone.if.no.acl.found=true"
  } > "$dir/server.properties"

  cat > "$dir/start.sh" <<START
#!/bin/bash
# format the KRaft log with the SCRAM user, then run the broker
set -e
/opt/kafka/bin/kafka-storage.sh format -t "\$(/opt/kafka/bin/kafka-storage.sh random-uuid)" \\
  -c /kafka/server.properties \\
  --add-scram 'SCRAM-SHA-256=[name=$USER_NAME,password=$USER_PASS]' \\
  --add-scram 'SCRAM-SHA-512=[name=$USER_NAME,password=$USER_PASS]'
exec /opt/kafka/bin/kafka-server-start.sh /kafka/server.properties
START
  # the image runs as a user of its own
  chmod -R a+rX "$dir"

  docker run -d --name "$name" \
    -p "127.0.0.1:$p:$p" -p "127.0.0.1:$((p + 2)):$((p + 2))" -p "127.0.0.1:$((p + 3)):$((p + 3))" \
    -p "127.0.0.1:$((p + 4)):$((p + 4))" \
    -v "$dir:/kafka:ro" --entrypoint /bin/bash "apache/kafka:$tag" /kafka/start.sh >/dev/null
  echo "$name" > "$dir/container"
  echo "$tag" > "$dir/tag"

  local i
  for i in $(seq 1 90); do
    docker logs "$name" 2>&1 | matches 'Kafka Server started' && break
    if [ "$(docker inspect -f '{{.State.Running}}' "$name")" != true ] || [ "$i" = 90 ]; then
      docker logs "$name" 2>&1 | tail -40 >&2
      die "the broker did not start"
    fi
    sleep 1
  done

  local bin=/opt/kafka/bin bs="--bootstrap-server localhost:$p"
  for c in $CODECS; do
    docker exec "$name" $bin/kafka-topics.sh $bs --create --topic "java-$c" --partitions 1 >/dev/null
  done
  docker exec "$name" $bin/kafka-topics.sh $bs --create --topic log-append-time --partitions 1 \
    --config message.timestamp.type=LogAppendTime >/dev/null

  # three records a topic, in one batch, from the broker's own Java producer:
  # a key, a value and the header eventType twice
  local flags
  if [ "${tag%%.*}" -ge 4 ]; then
    flags=(--command-property linger.ms=500 --reader-property parse.key=true
      --reader-property 'key.separator=|' --reader-property parse.headers=true)
  else
    flags=(--producer-property linger.ms=500 --property parse.key=true
      --property 'key.separator=|' --property parse.headers=true)
  fi
  for c in $CODECS; do
    printf 'eventType:login,eventType:audit,x-correlation-id:c%s\tsrv-%s|{"n":%s}\n' 0 0 0 1 1 1 2 2 2 \
      | docker exec -i "$name" $bin/kafka-console-producer.sh $bs --topic "java-$c" \
          --compression-codec "$c" "${flags[@]}" 2>&1 | quiet || true
  done

  # committed and aborted transactions: the broker's own copier copies the 60
  # records of txn-in into a topic in transactions of 3, aborts some of them at
  # random and copies their records again. Read committed, the topic holds
  # txn-in, once and in order. A run may abort nothing, about 3 times in
  # 10,000, so the copier runs again, into a topic of its own, until the log
  # holds aborted records: 5 runs at most.
  docker exec "$name" $bin/kafka-topics.sh $bs --create --topic txn-in --partitions 1 >/dev/null
  seq 0 59 | sed 's/^/t/' \
    | docker exec -i "$name" $bin/kafka-console-producer.sh $bs --topic txn-in 2>&1 | quiet || true
  local run txn_topic logged
  for run in 1 2 3 4 5; do
    txn_topic="txn-out-$run"
    docker exec "$name" $bin/kafka-topics.sh $bs --create --topic "$txn_topic" --partitions 1 >/dev/null
    docker exec "$name" $bin/kafka-run-class.sh org.apache.kafka.tools.TransactionalMessageCopier \
      --broker-list "localhost:$p" --transactional-id "vejas-copier-$run" \
      --consumer-group "vejas-copier-$run" --input-topic txn-in --input-partition 0 \
      --output-topic "$txn_topic" --transaction-size 3 --max-messages 60 --enable-random-aborts \
      > "$dir/copier.log" 2>&1 \
      || { quiet < "$dir/copier.log" | tail -20 >&2; die "the transactional copier failed"; }
    # the records of the log, read uncommitted: more than 60 once an aborted
    # transaction wrote some
    logged=$(docker exec "$name" $bin/kafka-console-consumer.sh $bs --topic "$txn_topic" \
      --from-beginning --max-messages 61 --timeout-ms 10000 2>/dev/null | grep -cE '^t[0-9]+$' || true)
    [ "$logged" -gt 60 ] && break
    [ "$logged" -lt 60 ] && die "$txn_topic: $logged records read back, 60 at least were written"
    [ "$run" = 5 ] && die "the transactional copier aborted no transaction in 5 runs"
  done

  {
    echo "KAFKA_PLAINTEXT=localhost:$p"
    echo "KAFKA_SASL_PLAINTEXT=localhost:$((p + 2))"
    echo "KAFKA_SASL_SSL=localhost:$((p + 3))"
    echo "KAFKA_SSL=localhost:$((p + 4))"
    echo "KAFKA_CA=$dir/certs/ca.pem"
    echo "KAFKA_CLIENT_CERT=$dir/certs/client.crt"
    echo "KAFKA_CLIENT_KEY=$dir/certs/client.key"
    echo "KAFKA_TXN_TOPIC=$txn_topic"
  } > "$dir/env"
  echo "broker.sh: Apache Kafka $tag up as $name; the tests read $dir/env"
}

# The Java consumer reads back what the tests produced with rskafka, so a codec
# the patched client writes is one the Java client reads.
java_check() {
  local dir=$1 name tag p fail=0
  name=$(cat "$dir/container")
  tag=$(cat "$dir/tag")
  p=${KAFKA_PORT:-49092}
  local reader=--property
  [ "${tag%%.*}" -ge 4 ] && reader=--formatter-property
  for c in $CODECS; do
    local got want
    got=$(docker exec "$name" /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server "localhost:$p" --topic "rt-$c" --from-beginning --max-messages 3 \
      --timeout-ms 20000 $reader print.key=true $reader print.headers=true 2>"$dir/java-$c.err" \
      | quiet || true)
    want=$(printf 'eventType:login,x-correlation-id:c%s,eventType:audit\tk%s\t{"n":%s}\n' 0 0 0 1 1 1 2 2 2)
    if [ "$got" = "$want" ]; then
      echo "java-check rt-$c: ok"
    else
      echo "java-check rt-$c: the Java consumer read something else"
      diff <(echo "$want") <(echo "$got") || true
      echo "java-check rt-$c: what the Java consumer said"
      quiet < "$dir/java-$c.err" | tail -20 || true
      fail=1
    fi
  done
  return $fail
}

# The segment of partition 0 of <topic> that holds the batch starting at
# <offset>, and the batch's position and size in it: "<segment> <pos> <size>".
batch_at() {
  local name=$1 topic=$2 offset=$3 seg line
  for seg in $(docker exec "$name" sh -c "ls /tmp/kraft-logs/$topic-0/*.log"); do
    line=$(docker exec "$name" /opt/kafka/bin/kafka-dump-log.sh --files "$seg" 2>/dev/null \
      | grep -E "^baseOffset: $offset " || true)
    [ -n "$line" ] || continue
    echo "$seg $(echo "$line" | grep -oE 'position: [0-9]+' | grep -oE '[0-9]+$') $(echo "$line" | grep -oE ' size: [0-9]+' | grep -oE '[0-9]+$')"
    return 0
  done
  die "no batch starts at offset $offset in a segment of $topic-0"
}

# The batch that starts at <offset> in partition 0 of <topic>, its last byte
# flipped in the segment on disk. The broker sends a segment's bytes as they
# are, so a fetch gets a batch whose CRC fails.
corrupt() {
  local dir=$1 topic=$2 offset=$3 name found seg pos size
  name=$(cat "$dir/container")
  found=$(batch_at "$name" "$topic" "$offset") || exit 1
  read -r seg pos size <<< "$found"
  docker exec -i "$name" sh -s "$seg" "$((pos + size - 1))" <<'SH'
seg=$1 at=$2
byte=$(od -An -tu1 -j "$at" -N1 "$seg" | tr -d ' ')
printf "$(printf '\\%03o' $((byte ^ 255)))" | dd of="$seg" bs=1 seek="$at" count=1 conv=notrunc 2>/dev/null
SH
  echo "broker.sh: the batch at $topic-0@$offset ($size bytes at $pos) has its last byte flipped"
}

# The batch that starts at <offset> in partition 0 of <topic>, its last
# offset delta (4 bytes at 23, under the CRC) rewritten in the segment on disk.
delta() {
  local dir=$1 topic=$2 offset=$3 delta=$4 name found seg pos size bytes
  name=$(cat "$dir/container")
  found=$(batch_at "$name" "$topic" "$offset") || exit 1
  read -r seg pos size <<< "$found"
  bytes=$(python3 -c 'import sys; print("".join("\\%03o" % b for b in int(sys.argv[1]).to_bytes(4, "big", signed=True)))' "$delta")
  docker exec -i "$name" sh -s "$seg" "$((pos + 23))" "$bytes" <<'SH'
seg=$1 at=$2 bytes=$3
printf "$bytes" | dd of="$seg" bs=1 seek="$at" count=4 conv=notrunc 2>/dev/null
SH
  echo "broker.sh: the batch at $topic-0@$offset (at $pos) says its last offset delta is $delta"
}

# The batch that starts at <offset> in partition 0 of <topic>, its length
# field (4 bytes at 8, outside the CRC) made <bytes> longer in the segment on
# disk. The broker frames its batches by that field too.
length() {
  local dir=$1 topic=$2 offset=$3 added=$4 name found seg pos size bytes
  name=$(cat "$dir/container")
  found=$(batch_at "$name" "$topic" "$offset") || exit 1
  read -r seg pos size <<< "$found"
  bytes=$(python3 -c 'import sys; print("".join("\\%03o" % b for b in int(sys.argv[1]).to_bytes(4, "big", signed=True)))' "$((size - 12 + added))")
  docker exec -i "$name" sh -s "$seg" "$((pos + 8))" "$bytes" <<'SH'
seg=$1 at=$2 bytes=$3
printf "$bytes" | dd of="$seg" bs=1 seek="$at" count=4 conv=notrunc 2>/dev/null
SH
  echo "broker.sh: the batch at $topic-0@$offset ($size bytes at $pos) says its length is $((size - 12 + added)), $added bytes more"
}

stop() {
  local dir=$1
  # -v: the image declares anonymous volumes, which would outlive the container
  [ -f "$dir/container" ] && docker rm -f -v "$(cat "$dir/container")" >/dev/null 2>&1 || true
  rm -f "$dir/container"
}

case "${1:-}" in
  start) [ $# -eq 3 ] || die "usage: start <image tag> <dir>"; start "$2" "$3" ;;
  java-check) [ $# -eq 2 ] || die "usage: java-check <dir>"; java_check "$2" ;;
  corrupt) [ $# -eq 4 ] || die "usage: corrupt <dir> <topic> <offset>"; corrupt "$2" "$3" "$4" ;;
  delta) [ $# -eq 5 ] || die "usage: delta <dir> <topic> <offset> <delta>"; delta "$2" "$3" "$4" "$5" ;;
  length) [ $# -eq 5 ] || die "usage: length <dir> <topic> <offset> <bytes>"; length "$2" "$3" "$4" "$5" ;;
  stop) [ $# -eq 2 ] || die "usage: stop <dir>"; stop "$2" ;;
  *) die "usage: start <image tag> <dir> | java-check <dir> | corrupt <dir> <topic> <offset> | delta <dir> <topic> <offset> <delta> | length <dir> <topic> <offset> <bytes> | stop <dir>" ;;
esac
