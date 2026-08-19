import { expect } from 'chai';
import * as sinon from 'sinon';
import { Kafka, Consumer, Admin, EachMessagePayload } from 'kafkajs';
import { SearchRunner } from '../../../src/core/services/searchRunner';
import { createSearchOptions } from '../../../src/core/models/searchOptions';
import { SearchHit } from '../../../src/core/models/searchHit';
import { SearchOptions } from '../../../src/core/models/searchOptions';

const MAX_NEWEST_FIRST_BUFFER = 10_000; // Must match the constant in searchRunner.ts

/**
 * Creates a mock KafkaJS Kafka instance with stubbed consumer/admin factories.
 * Returns the mock Kafka object and the stub functions for inspection.
 */
function createMockKafka(): {
    kafka: Kafka;
    consumerStub: sinon.SinonStub;
    adminStub: sinon.SinonStub;
    mockConsumer: sinon.SinonStubbedInstance<Consumer>;
    mockAdmin: sinon.SinonStubbedInstance<Admin>;
} {
    const mockConsumer = {
        connect: sinon.stub().resolves(),
        subscribe: sinon.stub().resolves(),
        run: sinon.stub().resolves(),
        stop: sinon.stub().resolves(),
        disconnect: sinon.stub().resolves(),
        seek: sinon.stub().resolves(),
        describeGroup: sinon.stub(),
        pause: sinon.stub(),
        resume: sinon.stub(),
        on: sinon.stub(),
        events: sinon.stub(),
        logger: sinon.stub(),
    } as unknown as sinon.SinonStubbedInstance<Consumer>;

    const mockAdmin = {
        connect: sinon.stub().resolves(),
        disconnect: sinon.stub().resolves(),
        listTopics: sinon.stub().resolves(),
        fetchTopicMetadata: sinon.stub().resolves(),
        fetchTopicOffsets: sinon.stub().resolves(),
        fetchTopicOffsetsByTimestamp: sinon.stub().resolves([]),
        fetchOffsets: sinon.stub().resolves(),
        listGroups: sinon.stub().resolves({ groups: [] }),
        describeGroups: sinon.stub().resolves({ groups: [] }),
        deleteGroups: sinon.stub().resolves(),
    } as unknown as sinon.SinonStubbedInstance<Admin>;

    const consumerStub = sinon.stub().returns(mockConsumer);
    const adminStub = sinon.stub().returns(mockAdmin);

    // Partial stub — only provide what SearchRunner needs
    const kafka = {
        consumer: consumerStub,
        admin: adminStub,
        producer: sinon.stub(),
        logger: sinon.stub(),
    } as unknown as Kafka;

    return { kafka, consumerStub, adminStub, mockConsumer, mockAdmin };
}

/**
 * Sets up mock consumer.run to invoke eachMessage for each provided message payload.
 * After all messages are processed, it signals the search to stop by setting a flag.
 */
function setupConsumerRun(
    mockConsumer: sinon.SinonStubbedInstance<Consumer>,
    mockAdmin: sinon.SinonStubbedInstance<Admin>,
    messages: Array<{
        topic: string;
        partition: number;
        offset: string;
        timestamp: string;
        key: Buffer | string | null;
        value: Buffer | string | null;
        headers?: Record<string, Buffer | string | undefined>;
    }>,
    highWatermarks: Record<string, string> = {},
): void {
    const makePayload = (msg: typeof messages[0]): EachMessagePayload => ({
        topic: msg.topic,
        partition: msg.partition,
        message: {
            offset: msg.offset,
            timestamp: msg.timestamp,
            key: msg.key !== null ? (Buffer.isBuffer(msg.key) ? msg.key : Buffer.from(String(msg.key))) : null,
            value: msg.value !== null ? (Buffer.isBuffer(msg.value) ? msg.value : Buffer.from(String(msg.value))) : null,
            headers: msg.headers as Record<string, Buffer | string | (Buffer | string)[] | undefined> ?? {},
            attributes: 0,
            size: undefined,
        },
        heartbeat: async () => {},
        pause: () => () => {},
    });

    mockConsumer.run.callsFake(async (config: any) => {
        if (!config.eachMessage) { return; }

        for (let i = 0; i < messages.length; i++) {
            const payload = makePayload(messages[i]);
            await config.eachMessage(payload, false, {} as any);
        }
    });

    // Set up fetchTopicOffsets to return configured high watermarks
    mockAdmin.fetchTopicOffsets.callsFake(async (topic: string) => {
        const topicPrefix = `${topic}:`;
        const result: Array<{ partition: number; high: string; low: string; offset: string }> = [];
        for (const [key, high] of Object.entries(highWatermarks)) {
            if (!key.startsWith(topicPrefix)) { continue; }
            const partition = parseInt(key.slice(topicPrefix.length), 10);
            result.push({ partition, high, low: '0', offset: '0' });
        }
        return result;
    });
}

describe('SearchRunner — newestFirst buffer bounded', () => {
    afterEach(() => {
        sinon.restore();
    });

    it('should evict oldest entries when buffer exceeds MAX_NEWEST_FIRST_BUFFER', async () => {
        const { kafka, mockConsumer, mockAdmin } = createMockKafka();

        // Produce more messages than the buffer cap
        const messageCount = MAX_NEWEST_FIRST_BUFFER + 500;
        const messages = Array.from({ length: messageCount }, (_, i) => ({
            topic: 'test-topic',
            partition: 0,
            offset: String(i),
            timestamp: String(1709000000000 + i),
            key: null as Buffer | null,
            value: Buffer.from(JSON.stringify({ id: i, type: 'order' })),
        }));

        setupConsumerRun(
            mockConsumer,
            mockAdmin,
            messages,
            { 'test-topic:0': String(messageCount) },
        );

        const runner = new SearchRunner(kafka);
        const opts = createSearchOptions({
            topics: ['test-topic'],
            newestFirst: true,
            findMax: 0, // collect all to verify buffer cap
        });

        const results: SearchHit[] = [];
        for await (const hit of runner.search(opts)) {
            results.push(hit);
        }

        // Should yield at most MAX_NEWEST_FIRST_BUFFER results
        expect(results.length).to.be.at.most(MAX_NEWEST_FIRST_BUFFER);

        // The yielded results should be the NEWEST messages (last ones from the stream, reversed)
        // After reversal, results[0] should be the last message (highest id)
        const firstResultId = parseInt(JSON.parse(results[0].rawMessage).id, 10);
        expect(firstResultId).to.be.at.least(messageCount - MAX_NEWEST_FIRST_BUFFER);
    });

    it('should still respect findMax limit when buffer is bounded', async () => {
        const { kafka, mockConsumer, mockAdmin } = createMockKafka();
        const findMax = 50;

        const messageCount = MAX_NEWEST_FIRST_BUFFER + 500;
        const messages = Array.from({ length: messageCount }, (_, i) => ({
            topic: 'test-topic',
            partition: 0,
            offset: String(i),
            timestamp: String(1709000000000 + i),
            key: null as Buffer | null,
            value: Buffer.from(JSON.stringify({ id: i, type: 'order' })),
        }));

        setupConsumerRun(
            mockConsumer,
            mockAdmin,
            messages,
            { 'test-topic:0': String(messageCount) },
        );

        const runner = new SearchRunner(kafka);
        const opts = createSearchOptions({
            topics: ['test-topic'],
            newestFirst: true,
            findMax,
        });

        const results: SearchHit[] = [];
        for await (const hit of runner.search(opts)) {
            results.push(hit);
        }

        // findMax should be respected
        expect(results.length).to.equal(findMax);
    });

    it('should yield all results when total matches are under the buffer cap', async () => {
        const { kafka, mockConsumer, mockAdmin } = createMockKafka();
        const matchCount = 500; // well under 10K

        const messages = Array.from({ length: matchCount }, (_, i) => ({
            topic: 'test-topic',
            partition: 0,
            offset: String(i),
            timestamp: String(1709000000000 + i),
            key: null as Buffer | null,
            value: Buffer.from(JSON.stringify({ id: i, type: 'order' })),
        }));

        setupConsumerRun(
            mockConsumer,
            mockAdmin,
            messages,
            { 'test-topic:0': String(matchCount) },
        );

        const runner = new SearchRunner(kafka);
        const opts = createSearchOptions({
            topics: ['test-topic'],
            newestFirst: true,
            findMax: 0, // no limit
        });

        const results: SearchHit[] = [];
        for await (const hit of runner.search(opts)) {
            results.push(hit);
        }

        // All results should be yielded
        expect(results.length).to.equal(matchCount);

        // Results should be in reverse order (newest first)
        const ids = results.map(h => parseInt(JSON.parse(h.rawMessage).id, 10));
        expect(ids).to.deep.equal([...ids].sort((a, b) => b - a)); // descending
    });

    it('should not affect non-newestFirst search behavior', async () => {
        const { kafka, mockConsumer, mockAdmin } = createMockKafka();
        const matchCount = 100;

        const messages = Array.from({ length: matchCount }, (_, i) => ({
            topic: 'test-topic',
            partition: 0,
            offset: String(i),
            timestamp: String(1709000000000 + i),
            key: null as Buffer | null,
            value: Buffer.from(JSON.stringify({ id: i, type: 'order' })),
        }));

        setupConsumerRun(
            mockConsumer,
            mockAdmin,
            messages,
            { 'test-topic:0': String(matchCount) },
        );

        const runner = new SearchRunner(kafka);
        const opts = createSearchOptions({
            topics: ['test-topic'],
            newestFirst: false,
            findMax: 10,
        });

        const results: SearchHit[] = [];
        for await (const hit of runner.search(opts)) {
            results.push(hit);
        }

        expect(results.length).to.equal(10);
        const ids = results.map(h => parseInt(JSON.parse(h.rawMessage).id, 10));
        expect(ids).to.deep.equal([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]); // ascending, oldest first
    });
});