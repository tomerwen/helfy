const { Kafka } = require('kafkajs');
const client = require('prom-client');
const http = require('http');

// Configuration
const brokers = process.env.KAFKA_BROKERS || 'kafka:19092';
const topic = process.env.KAFKA_TOPIC || 'cdc.helfy.test';
const port = 65530;

// Prometheus metrics
const register = new client.Registry();

const cdcEvents = new client.Counter({
    name: 'cdc_events_total',
    help: 'Total number of CDC events processed',
    labelNames: ['table', 'operation']
});

register.registerMetric(cdcEvents);

// Kafka configuration
const kafka = new Kafka({
    clientId: 'helfy-consumer',
    brokers: brokers.split(',')
});

const consumer = kafka.consumer({
    groupId: 'helfy-consumer-group'
});

// Metrics HTTP server
const server = http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
        res.setHeader('Content-Type', register.contentType);
        res.end(await register.metrics());
    } else {
        res.writeHead(404);
        res.end('Not found');
    }
});

// Map Debezium operations
function getOperation(op) {
    const operations = {
        c: 'insert',
        u: 'update',
        d: 'delete',
        r: 'read'
    };

    return operations[op] || 'other';
}

// Process Kafka messages
async function processMessage({ topic, partition, message }) {

    // Ignore tombstone messages
    if (message.value === null) {
        return;
    }

    const data = JSON.parse(message.value.toString());

    // Debezium JSON can contain a schema + payload envelope
    const event = data.payload || data;

    const table = event.source?.table || topic.split('.').pop();
    const operation = getOperation(event.op);

    // Update Prometheus counter
    cdcEvents.inc({
        table: table,
        operation: operation
    });

    // Structured JSON logging
    console.log(JSON.stringify({
        timestamp: new Date().toISOString(),
        topic: topic,
        partition: partition,
        offset: message.offset,
        table: table,
        operation: operation,
        event: event
    }));
}

// Start application
async function start() {

    server.listen(port, '0.0.0.0', () => {
        console.log(`Metrics server listening on port ${port}`);
    });

    await consumer.connect();

    console.log('Connected to Kafka');

    await consumer.subscribe({
        topics: [topic],
        fromBeginning: true
    });

    console.log(`Subscribed to topic: ${topic}`);

    await consumer.run({
        eachMessage: processMessage
    });
}

// Graceful shutdown
async function shutdown() {
    console.log('Shutting down consumer...');

    try {
        await consumer.disconnect();
    } catch (error) {
        console.error('Kafka disconnect error:', error.message);
    }

    server.close(() => {
        console.log('Metrics server stopped');
        process.exit(0);
    });
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

start().catch(error => {
    console.error('Consumer startup failed:', error);
    process.exit(1);
});