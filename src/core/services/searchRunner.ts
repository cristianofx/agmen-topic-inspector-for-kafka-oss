import { Kafka, Consumer, EachMessagePayload } from 'kafkajs';
import { SearchOptions } from '../models/searchOptions';
import { SearchHit } from '../models/searchHit';
import { matches, toHit } from './messageMatcher';
import { SchemaRegistryService } from './schemaRegistryService';

/**
 * Maximum number of entries in the newestFirst buffer.
 * Prevents OOM on topics with millions of matching messages.
 * We only need enough to fill findMax results in recent history.
 */
const MAX_NEWEST_FIRST_BUFFER = 10_000;

/**
 * Searches Kafka topics for messages matching the given criteria.
 * Uses a temporary consumer group with ephemeral group ID.
 */
export class SearchRunner {
    private _consumer: Consumer | undefined;
    private _cancelled = false;

    constructor(
        private readonly _kafka: Kafka,
        private readonly _schemaRegistry?: SchemaRegistryService,
    ) { }

    /**
     * Search topics for matching messages.
     * Yields SearchHit results as they are found.
     */
    async *search(
        opts: SearchOptions,
        onProgress?: (scanned: number) => void,
    ): AsyncGenerator<SearchHit> {
        this._cancelled = false;
        const groupId = `kafka-inspector-${Date.now()}-${Math.random().toString(36).substring(2, 8)}`;

        const consumer = this._kafka.consumer({
            groupId,
            sessionTimeout: 30000,
            maxWaitTimeInMs: 5000,
        });
        this._consumer = consumer;

        try {
            await consumer.connect();

            // Always read from beginning — newestFirst reverses results after collection
            for (const topic of opts.topics) {
                await consumer.subscribe({
                    topic,
                    fromBeginning: true,
                });
            }

            // Fetch the high watermark offsets so we know when we've consumed everything
            const admin = this._kafka.admin();
            await admin.connect();

            const highWatermarks = new Map<string, string>(); // "topic:partition" -> offset string

            // If we have a fromTimestamp, seek to it after assignment
            if (opts.findFromTimestamp) {
                try {
                    for (const topic of opts.topics) {
                        const offsets = await admin.fetchTopicOffsetsByTimestamp(topic, opts.findFromTimestamp);
                        for (const partitionOffset of offsets) {
                            consumer.seek({
                                topic,
                                partition: partitionOffset.partition,
                                offset: partitionOffset.offset,
                            });
                        }
                    }
                } catch { /* ignore seek errors */ }
            }

            // Get latest offsets for all topic-partitions to detect end
            for (const topic of opts.topics) {
                try {
                    const topicOffsets = await admin.fetchTopicOffsets(topic);
                    for (const po of topicOffsets) {
                        // po.high is the next offset to be written (high watermark)
                        highWatermarks.set(`${topic}:${po.partition}`, po.high);
                    }
                } catch { /* ignore */ }
            }
            await admin.disconnect();

            // If all topics are empty (high watermark = 0), return immediately
            let allEmpty = true;
            for (const hw of highWatermarks.values()) {
                if (hw !== '0') { allEmpty = false; break; }
            }
            if (allEmpty) {
                return;
            }

            // Track which partitions have been fully consumed
            const reachedPartitions = new Set<string>();

            // Use a message buffer approach with async generator bridge
            const buffer: SearchHit[] = [];
            // For newestFirst, we collect ALL results first, then yield in reverse
            const newestFirstBuffer: SearchHit[] = [];
            let resolveWait: (() => void) | undefined;
            let rejectWait: ((err: Error) => void) | undefined;
            let done = false;
            let hitCount = 0;
            let scannedCount = 0;

            const runPromise = consumer.run({
                eachMessage: async (payload: EachMessagePayload) => {
                    if (this._cancelled || done) { return; }

                    scannedCount++;
                    if (onProgress && scannedCount % 100 === 0) {
                        onProgress(scannedCount);
                    }

                    // Check timestamp filter
                    if (opts.findToTimestamp) {
                        const msgTs = parseInt(payload.message.timestamp || '0', 10);
                        if (msgTs > opts.findToTimestamp) {
                            return; // Past the end timestamp
                        }
                    }

                    // Decode via schema registry if available, otherwise fallback to raw
                    const entryFields = await buildEntryFields(payload, this._schemaRegistry);
                    const result = matches(entryFields, opts);

                    if (result.matched) {
                        const headerMap = parseHeaders(payload.message.headers);
                        const hit = toHit(
                            payload.topic,
                            payload.partition,
                            payload.message.offset,
                            payload.message.timestamp || '',
                            result.rawMessage,
                            payload.message.key?.toString(),
                            headerMap,
                        );
                        hitCount++;

                        if (opts.newestFirst) {
                            // Bounded buffer: prevents unbounded memory growth on large topics.
                            // When full, evict the oldest entry (shift).
                            if (newestFirstBuffer.length >= MAX_NEWEST_FIRST_BUFFER) {
                                newestFirstBuffer.shift();
                            }
                            newestFirstBuffer.push(hit);
                        } else {
                            buffer.push(hit);
                            resolveWait?.();
                        }
                    }

                    // Check max results (only for non-newestFirst; for newestFirst we need all results to reverse)
                    if (!opts.newestFirst && opts.findMax > 0 && hitCount >= opts.findMax) {
                        this._cancelled = true;
                        resolveWait?.();
                        return;
                    }

                    // Check if we've reached the high watermark for this partition
                    const partKey = `${payload.topic}:${payload.partition}`;
                    const hw = highWatermarks.get(partKey);
                    // message.offset is 0-based, hw is the NEXT offset to be written
                    // So if parseInt(offset) + 1 >= parseInt(hw), we've consumed up to the end
                    if (hw && BigInt(payload.message.offset) + 1n >= BigInt(hw)) {
                        reachedPartitions.add(partKey);
                    }

                    // If all partitions have been fully consumed, we're done
                    if (reachedPartitions.size >= highWatermarks.size) {
                        done = true;
                        resolveWait?.();
                    }
                },
            });

            // Handle run errors
            runPromise.catch((err) => {
                rejectWait?.(err instanceof Error ? err : new Error(String(err)));
            });

            // Yield results as they come in
            while (!this._cancelled && !done) {
                if (!opts.newestFirst && buffer.length > 0) {
                    while (buffer.length > 0) {
                        yield buffer.shift()!;
                    }
                } else {
                    // Wait for new messages or completion
                    await new Promise<void>((resolve, reject) => {
                        resolveWait = resolve;
                        rejectWait = reject;

                        // Timeout to periodically check for cancellation
                        setTimeout(() => resolve(), 2000);
                    });
                }

                // Check if we've been running long enough for a "tail scan"
                if (opts.findLast > 0 && scannedCount >= opts.findLast) {
                    break;
                }
            }

            // For newestFirst: reverse and yield (apply findMax limit)
            if (opts.newestFirst && newestFirstBuffer.length > 0) {
                newestFirstBuffer.reverse();
                const limit = opts.findMax > 0 ? opts.findMax : newestFirstBuffer.length;
                for (let i = 0; i < Math.min(limit, newestFirstBuffer.length); i++) {
                    yield newestFirstBuffer[i];
                }
            }

            // Yield any remaining buffered results (for non-newestFirst)
            while (buffer.length > 0) {
                yield buffer.shift()!;
            }
        } finally {
            try {
                await consumer.disconnect();
            } catch { /* ignore */ }
            this._consumer = undefined;

            // Delete the ephemeral consumer group
            try {
                const admin = this._kafka.admin();
                await admin.connect();
                await admin.deleteGroups([groupId]);
                await admin.disconnect();
            } catch { /* ignore cleanup errors */ }
        }
    }

    cancel(): void {
        this._cancelled = true;
    }

    async dispose(): Promise<void> {
        this._cancelled = true;
        try { await this._consumer?.disconnect(); } catch { /* ignore */ }
        this._consumer = undefined;
    }
}

async function buildEntryFields(
    payload: EachMessagePayload,
    schemaRegistry?: SchemaRegistryService,
): Promise<Record<string, string>> {
    const fields: Record<string, string> = {};

    // The message value is the main payload
    if (payload.message.value) {
        let decoded = false;

        // Try schema registry decoding first (Avro/Protobuf/JSON Schema)
        if (schemaRegistry) {
            try {
                const result = await schemaRegistry.tryDecode(payload.message.value);
                if (result !== undefined) {
                    fields['value'] = typeof result === 'string'
                        ? result
                        : JSON.stringify(result);
                    decoded = true;
                }
            } catch { /* fallback to raw */ }
        }

        // Fallback: raw buffer to string
        if (!decoded) {
            fields['value'] = payload.message.value.toString();
        }
    }

    // Key — also try schema registry decoding
    if (payload.message.key) {
        let decoded = false;
        if (schemaRegistry) {
            try {
                const result = await schemaRegistry.tryDecode(payload.message.key as Buffer);
                if (result !== undefined) {
                    fields['key'] = typeof result === 'string'
                        ? result
                        : JSON.stringify(result);
                    decoded = true;
                }
            } catch { /* fallback to raw */ }
        }
        if (!decoded) {
            fields['key'] = payload.message.key.toString();
        }
    }

    // Headers
    if (payload.message.headers) {
        for (const [hKey, hVal] of Object.entries(payload.message.headers)) {
            if (hVal) {
                fields[`header.${hKey}`] = Buffer.isBuffer(hVal) ? hVal.toString() : String(hVal);
            }
        }
    }

    return fields;
}

function parseHeaders(headers?: Record<string, Buffer | string | (Buffer | string)[] | undefined>): Record<string, string> | undefined {
    if (!headers) { return undefined; }
    const result: Record<string, string> = {};
    for (const [key, value] of Object.entries(headers)) {
        if (value) {
            result[key] = Buffer.isBuffer(value) ? value.toString() : String(value);
        }
    }
    return Object.keys(result).length > 0 ? result : undefined;
}
