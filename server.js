const http = require('http');
const path = require('path');
const crypto = require('crypto');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const { Kafka, logLevel } = require('kafkajs');

const PORT = Number(process.env.PORT || 8080);
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || 'localhost:9092')
    .split(',')
    .map(s => s.trim())
    .filter(Boolean);
const DEFAULT_PARTITIONS = Number(process.env.KAFKA_PARTITIONS || 8);
const REPLICATION_FACTOR = Number(process.env.KAFKA_REPLICATION_FACTOR || 1);

// Optional SASL/SSL support if your broker requires auth
const kafkaConfig = {
    clientId: process.env.KAFKA_CLIENT_ID || 'aventador-gateway',
    brokers: KAFKA_BROKERS,
    logLevel: logLevel.WARN,
    retry: { initialRetryTime: 200, retries: 5 }
};
if (process.env.KAFKA_SSL === 'true') kafkaConfig.ssl = true;
if (process.env.KAFKA_SASL_USERNAME && process.env.KAFKA_SASL_PASSWORD) {
    kafkaConfig.sasl = {
        mechanism: process.env.KAFKA_SASL_MECHANISM || 'plain',
        username: process.env.KAFKA_SASL_USERNAME,
        password: process.env.KAFKA_SASL_PASSWORD
    };
}

const kafka = new Kafka(kafkaConfig);
const admin = kafka.admin();
const producer = kafka.producer({ allowAutoTopicCreation: false });

// Track active matches -> Set of occupied partitions
const matches = new Map(); // matchTopic -> { numPartitions, occupied: Map<partition, playerId> }
const topicInitPromises = new Map();

async function ensureMatchTopic(matchTopic) {
    if (matches.has(matchTopic)) return matches.get(matchTopic);
    if (topicInitPromises.has(matchTopic)) return topicInitPromises.get(matchTopic);

    const p = (async () => {
        try {
            await admin.createTopics({
                waitForLeaders: true,
                topics: [{
                    topic: matchTopic,
                    numPartitions: DEFAULT_PARTITIONS,
                    replicationFactor: REPLICATION_FACTOR,
                    configEntries: [{ name: 'retention.ms', value: '3600000' }]
                }]
            });
        } catch (err) {
            // Ignore if topic already exists on broker
            if (!String(err.message || '').includes('already exists')) {
                console.warn(`[Kafka] createTopics note for ${matchTopic}:`, err.message);
            }
        }

        const meta = await admin.fetchTopicMetadata({ topics: [matchTopic] });
        const topicMeta = meta.topics.find(t => t.name === matchTopic);
        const numPartitions = topicMeta ? topicMeta.partitions.length : DEFAULT_PARTITIONS;

        const info = { numPartitions, occupied: new Map() };
        matches.set(matchTopic, info);
        return info;
    })();

    topicInitPromises.set(matchTopic, p);
    try {
        return await p;
    } finally {
        topicInitPromises.delete(matchTopic);
    }
}

function claimFreePartition(matchInfo, playerId) {
    for (let p = 0; p < matchInfo.numPartitions; p++) {
        if (!matchInfo.occupied.has(p)) {
            matchInfo.occupied.set(p, playerId);
            return p;
        }
    }
    return -1;
}

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (_req, res) => res.json({ ok: true, brokers: KAFKA_BROKERS }));

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', async (ws, req) => {
    const url = new URL(req.url, `http://${req.headers.host}`);
    const rawMatch = (url.searchParams.get('match') || 'monza-1').replace(/[^a-zA-Z0-9._-]/g, '');
    const matchTopic = rawMatch.startsWith('match-') ? rawMatch : `match-${rawMatch}`;
    const playerName = (url.searchParams.get('name') || 'Driver').slice(0, 18);
    const playerId = crypto.randomUUID().slice(0, 8);

    let matchInfo;
    let myPartition = -1;
    let consumer = null;
    let closed = false;

    const cleanup = async () => {
        if (closed) return;
        closed = true;
        if (myPartition !== -1 && matchInfo) {
            try {
                await producer.send({
                    topic: matchTopic,
                    acks: 1,
                    messages: [{
                        partition: myPartition,
                        key: String(myPartition),
                        value: JSON.stringify({ type: 'leave', playerId, partition: myPartition })
                    }]
                });
            } catch (_) {}
            matchInfo.occupied.delete(myPartition);
        }
        if (consumer) {
            try { await consumer.disconnect(); } catch (_) {}
        }
        console.log(`[Session] ${playerName} (${playerId}) left ${matchTopic} P${myPartition}`);
    };

    ws.on('close', cleanup);
    ws.on('error', cleanup);

    try {
        matchInfo = await ensureMatchTopic(matchTopic);
        if (closed || ws.readyState !== WebSocket.OPEN) return;

        myPartition = claimFreePartition(matchInfo, playerId);
        if (myPartition === -1) {
            ws.send(JSON.stringify({ type: 'error', message: `Match "${matchTopic}" is full (${matchInfo.numPartitions}/${matchInfo.numPartitions} partitions).` }));
            ws.close();
            return;
        }

        // Dedicated Kafka Consumer for this player:
        // Subscribes to the match topic and pauses ONLY his own partition!
        const groupId = `sim-${matchTopic}-p${myPartition}-${playerId}`;
        consumer = kafka.consumer({
            groupId,
            minBytes: 1,
            maxBytes: 524288,
            maxWaitTimeInMs: 25,
            sessionTimeout: 15000,
            heartbeatInterval: 3000
        });

        await consumer.connect();
        if (closed || ws.readyState !== WebSocket.OPEN) return cleanup();

        await consumer.subscribe({ topic: matchTopic, fromBeginning: false });

        // Pause player's own partition as soon as partition assignment completes
        consumer.on(consumer.events.GROUP_JOIN, () => {
            try {
                consumer.pause([{ topic: matchTopic, partitions: [myPartition] }]);
            } catch (e) {
                console.warn('[Kafka] pause warning:', e.message);
            }
        });

        await consumer.run({
            autoCommit: false,
            eachMessage: async ({ partition, message }) => {
                // Hard guard: never forward player's own partition
                if (partition === myPartition) return;
                if (ws.readyState !== WebSocket.OPEN) return;

                try {
                    const payload = JSON.parse(message.value.toString('utf8'));
                    ws.send(JSON.stringify({
                        type: payload.type === 'leave' ? 'peer_leave' : 'peer_state',
                        partition,
                        data: payload
                    }));
                } catch (_) {}
            }
        });

        if (closed || ws.readyState !== WebSocket.OPEN) return cleanup();

        // Also ensure pause is applied after run() initializes
        try {
            consumer.pause([{ topic: matchTopic, partitions: [myPartition] }]);
        } catch (_) {}

        console.log(`[Session] ${playerName} (${playerId}) joined ${matchTopic} -> Partition ${myPartition}/${matchInfo.numPartitions - 1}`);

        ws.send(JSON.stringify({
            type: 'welcome',
            matchTopic,
            playerId,
            playerName,
            partition: myPartition,
            totalPartitions: matchInfo.numPartitions
        }));

        // Handle telemetry published by this player -> strictly to myPartition
        ws.on('message', async (raw) => {
            if (closed || myPartition === -1) return;
            try {
                const msg = JSON.parse(raw.toString('utf8'));
                if (msg.type === 'state') {
                    await producer.send({
                        topic: matchTopic,
                        acks: 1,
                        messages: [{
                            partition: myPartition,
                            key: String(myPartition),
                            value: JSON.stringify({
                                type: 'state',
                                playerId,
                                name: playerName,
                                partition: myPartition,
                                ...msg.data
                            })
                        }]
                    });
                }
            } catch (err) {
                console.error('[Producer] send error:', err.message);
            }
        });
    } catch (err) {
        console.error('[Session] setup error:', err);
        if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ type: 'error', message: `Kafka error: ${err.message}` }));
            ws.close();
        }
        await cleanup();
    }
});

async function start() {
    console.log(`[Kafka] Connecting to brokers: ${KAFKA_BROKERS.join(', ')}`);
    await admin.connect();
    await producer.connect();
    console.log('[Kafka] Admin & Producer connected.');

    server.listen(PORT, '0.0.0.0', () => {
        console.log(`[Server] Aventador Kafka Multiplayer Sim listening on http://0.0.0.0:${PORT}`);
    });
}

start().catch(err => {
    console.error('[Startup Failed]', err);
    process.exit(1);
});