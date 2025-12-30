<?php

// =======================
// REDIS
// =======================
$redis = new Redis();
$redis->connect('redis', 6379);

// =======================
// KAFKA CONF
// =======================
$conf = new RdKafka\Conf();
$conf->set('bootstrap.servers', 'kafka:19092');
$conf->set('group.id', 'student-consumer-group');

$topicConf = new RdKafka\TopicConf();
$topicConf->set('auto.offset.reset', 'earliest');

// =======================
// KAFKA CONSUMER (LOW LEVEL)
// =======================
$consumer = new RdKafka\Consumer($conf);
$consumer->addBrokers('kafka:19092');

$topic = $consumer->newTopic('student-events', $topicConf);

// =======================
// LOAD OFFSET FROM REDIS
// =======================
$partition = 0;
$redisKey  = "kafka_offset:student-events:{$partition}";
$offset    = $redis->get($redisKey);

if ($offset === false) {
    $offset = RD_KAFKA_OFFSET_BEGINNING;
}

$topic->consumeStart($partition, (int)$offset);

echo "Kafka LOW-LEVEL Consumer with Redis offset running...\n";

// =======================
// CONSUME LOOP
// =======================
while (true) {
    $message = $topic->consume($partition, 1000);

    if ($message === null) {
        continue;
    }

    switch ($message->err) {

        case RD_KAFKA_RESP_ERR_NO_ERROR:
            echo "[RECEIVED] {$message->payload}\n";

            $data = json_decode($message->payload, true);
            // proses data (DB, sync, dll)

            // simpan offset ke Redis
            $redis->set($redisKey, $message->offset + 1);
            break;

        case RD_KAFKA_RESP_ERR__TIMED_OUT:
            break;

        case RD_KAFKA_RESP_ERR__PARTITION_EOF:
            break;

        default:
            echo "[ERROR] {$message->errstr()}\n";
            break;
    }
}
