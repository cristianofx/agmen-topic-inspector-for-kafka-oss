import { Kafka, Consumer, EachMessagePayload } from 'kafkajs';
import { SearchOptions } from '../models/searchOptions';
import { SearchHit } from '../models/searchHit';
import { matches, toHit } from './messageMatcher';

/**
 * Watches Kafka topics in real-time for new messages matching criteria.
 * Uses a consumer that tails the topic from the latest offset.
 */
export class TopicWatcher {
    private _consumer: Consumer | undefined;
    private _cancelled = false;
    private _onHit: ((hit: SearchHit) => void) | undefined;
    private _onError: ((error: Error) => void) | undefined;

    constructor(private readonly _kafka: Kafka) { }

    /**
     * Start watching topics for new messages.
     * Calls onHit for each matching message.
     */
    async start(
        opts: SearchOptions,
        onHit: (hit: SearchHit) => void,
        onError?: (error: Error) => void,
    ): Promise<void> {
        this._cancelled = false;
        this._onHit = onHit;
        this._onError = onError;

        const groupId = `kafka-inspector-watch-${Date.now()}-${Math.random().toString(36).substring(2, 8)}`;

        const consumer = this._kafka.consumer({
            groupId,
            sessionTimeout: 30000,
            maxWaitTimeInMs: 5000,
        });
        this._consumer = consumer;

        try {
            await consumer.connect();

            // Subscribe from latest (tail mode)
            for (const topic of opts.topics) {
                await consumer.subscribe({
                    topic,
                    fromBeginning: false,
                });
            }

            await consumer.run({
                eachMessage: async (payload: EachMessagePayload) => {
                    if (this._cancelled) { return; }

                    const entryFields = buildEntryFields(payload);
                    const result = matches(entryFields, opts);

                    if (result.matched) {
                        const headerMap = parseHeaders(payload.message.headers as Record<string, Buffer | string | undefined>);
                        const hit = toHit(
                            payload.topic,
                            payload.partition,
                            payload.message.offset,
                            payload.message.timestamp || '',
                            result.rawMessage,
                            payload.message.key?.toString(),
                            headerMap,
                        );
                        this._onHit?.(hit);
                    }
                },
            });
        } catch (err) {
            this._onError?.(err instanceof Error ? err : new Error(String(err)));
            await this.stop();
        }
    }

    async stop(): Promise<void> {
        this._cancelled = true;
        try { await this._consumer?.stop(); } catch { /* ignore */ }
        try { await this._consumer?.disconnect(); } catch { /* ignore */ }
        this._consumer = undefined;
    }
}

function buildEntryFields(payload: EachMessagePayload): Record<string, string> {
    const fields: Record<string, string> = {};

    if (payload.message.value) {
        fields['value'] = payload.message.value.toString();
    }

    if (payload.message.key) {
        fields['key'] = payload.message.key.toString();
    }

    if (payload.message.headers) {
        for (const [hKey, hVal] of Object.entries(payload.message.headers)) {
            if (hVal) {
                fields[`header.${hKey}`] = Buffer.isBuffer(hVal) ? hVal.toString() : String(hVal);
            }
        }
    }

    return fields;
}

function parseHeaders(headers?: Record<string, Buffer | string | undefined>): Record<string, string> | undefined {
    if (!headers) { return undefined; }
    const result: Record<string, string> = {};
    for (const [key, value] of Object.entries(headers)) {
        if (value) {
            result[key] = Buffer.isBuffer(value) ? value.toString() : String(value);
        }
    }
    return Object.keys(result).length > 0 ? result : undefined;
}
