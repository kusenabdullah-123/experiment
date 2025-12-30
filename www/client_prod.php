<?php
// client_prod.php
// Production-grade Kafka Consumer with Redis Offset Management
// Usage: php client_prod.php --partition=0 --topic=student-events

// 1. ENVIRONMENT & ARGS
$options = getopt("", ["partition:", "topic:"]);
$partition = isset($options['partition']) ? (int)$options['partition'] : 0;
$topicName = $options['topic'] ?? 'student-events';

$brokerList = getenv('KAFKA_BROKERS') ?: 'kafka:19092';
$redisHost  = getenv('REDIS_HOST') ?: 'redis';
$redisPort  = getenv('REDIS_PORT') ?: 6379;

// 2. SIGNAL HANDLING (Graceful Shutdown)
$running = true;
pcntl_async_signals(true);
$shutdownHandler = function () use (&$running) {
    echo "[SYSTEM] Signal received, shutting down gracefully...\n";
    $running = false;
};
pcntl_signal(SIGTERM, $shutdownHandler);
pcntl_signal(SIGINT,  $shutdownHandler);

try {
    // 3. INIT DEPENDENCIES
    $redis = new Redis();
    if (!$redis->connect($redisHost, $redisPort)) {
        throw new Exception("Could not connect to Redis at $redisHost:$redisPort");
    }

    $conf = new RdKafka\Conf();
    $conf->set('bootstrap.servers', $brokerList);
    $conf->set('group.id', 'production-consumer-group');
    
    // Performance settings
    // $conf->set('fetch.message.max.bytes', 1048576); 

    $consumer = new RdKafka\Consumer($conf);
    $consumer->addBrokers($brokerList);

    $topicConf = new RdKafka\TopicConf();
    $topicConf->set('auto.offset.reset', 'earliest'); // Fallback if no redis offset
    $topic = $consumer->newTopic($topicName, $topicConf);

    // 4. OFFSET MANAGEMENT
    $redisKey = "kafka_offset:{$topicName}:{$partition}";
    $savedOffset = $redis->get($redisKey);

    if ($savedOffset !== false) {
        $startOffset = (int)$savedOffset;
        echo "[INIT] Resuming Partition $partition at offset $startOffset from Redis\n";
    } else {
        $startOffset = RD_KAFKA_OFFSET_BEGINNING;
        echo "[INIT] No offset found for Partition $partition. Starting from BEGINNING.\n";
    }

    $topic->consumeStart($partition, $startOffset);

    echo "[READY] Consumer Listening on $topicName [$partition]...\n";

    // 5. CONSUME LOOP
    while ($running) {
        // Timeout 1s (1000ms) allows signal check
        $message = $topic->consume($partition, 1000);

        if ($message === null) {
            continue;
        }

        switch ($message->err) {
            case RD_KAFKA_RESP_ERR_NO_ERROR:
                processMessage($message, $redis, $redisKey);
                break;

            case RD_KAFKA_RESP_ERR__TIMED_OUT:
                // Normal behavior on idle topic
                break;

            case RD_KAFKA_RESP_ERR__PARTITION_EOF:
                // End of partition reached
                break;

            default:
                // Log critical error
                echo json_encode([
                    'level' => 'error',
                    'msg' => $message->errstr(),
                    'code' => $message->err
                ]) . "\n";
                break;
        }
    }

    // 6. SHUTDOWN
    echo "[STOP] Stopping consumer...\n";
    $topic->consumeStop($partition);
    
} catch (Exception $e) {
    echo "[CRITICAL] Script died: " . $e->getMessage() . "\n";
    exit(1);
}


/**
 * Core Processing Logic
 */
function processMessage($message, $redis, $redisKey) {
    try {
        $payload = $message->payload;
        
        // Structured Logging
        // echo json_encode(['level' => 'info', 'offset' => $message->offset]) . "\n";

        $data = json_decode($payload, true);
        if (json_last_error() !== JSON_ERROR_NONE) {
            throw new Exception("Invalid JSON");
        }

        // ============================
        // YOUR BUSINESS LOGIC HERE
        // ============================
        // simulate work
        echo "[PROCESS] Processing Data: " . json_encode($data) . "\n";
        
        // ============================
        // COMMIT OFFSET TO REDIS
        // ============================
        // "At Least Once" Strategy: Process first, then save offset.
        // On crash: offset not updated -> message replayed -> handled by idempotency logic.
        $nextOffset = $message->offset + 1;
        $redis->set($redisKey, $nextOffset);

    } catch (Exception $e) {
        echo json_encode([
            'level' => 'error',
            'msg' => 'Message processing failed',
            'error' => $e->getMessage(),
            'payload_sample' => substr($message->payload, 0, 50)
        ]) . "\n";
        
        // TODO: Send to DLQ?
        // If not sent to DLQ, skipping offset here is dangerous (dataloss).
        // For now, we DO NOT update Redis, so it will retry on restart.
        // OR: Update redis to skip if it's a "bad format" error that won't fix itself.
    }
}
