<?php
// server.php
// Simulasi API update siswa → publish event ke Kafka

$studentId = $_GET['id'] ?? null;

if (!$studentId) {
    http_response_code(400);
    echo "student id required";
    exit;
}

// === PRODUCER KAFKA ===
$conf = new RdKafka\Conf();
$conf->set('bootstrap.servers', 'kafka:19092');

$producer = new RdKafka\Producer($conf);
$producer->addBrokers('kafka:19092');

$topic = $producer->newTopic('student-events');

$event = [
    'event'      => 'student.updated',
    'student_id' => (int)$studentId,
    'source'     => 'php-server',
    'timestamp'  => date('c'),
];

// FORCE PARTITION 0 (sementara)
$partition = 0;

// kirim event
$topic->produce(
    $partition,
    0,
    json_encode($event),
    (string)$studentId // key → ordering
);

// pastikan terkirim
$producer->flush(1000);

echo "Student updated & event sent\n";
