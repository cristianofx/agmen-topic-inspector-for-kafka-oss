import { expect } from 'chai';
import { matches, toHit } from '../../../src/core/services/messageMatcher';
import { createSearchOptions } from '../../../src/core/models/searchOptions';

describe('messageMatcher', () => {
    describe('matches', () => {
        it('should match when no field filter is specified', () => {
            const entry = { value: '{"type":"order","status":"active"}' };
            const opts = createSearchOptions({ topics: ['test'] });
            const result = matches(entry, opts);
            expect(result.matched).to.be.true;
            expect(result.rawMessage).to.exist;
        });

        it('should match a specific field value', () => {
            const entry = { value: '{"type":"order","status":"active"}' };
            const opts = createSearchOptions({
                topics: ['test'],
                findField: 'type',
                findEq: 'order',
            });
            const result = matches(entry, opts);
            expect(result.matched).to.be.true;
        });

        it('should not match when field value differs', () => {
            const entry = { value: '{"type":"order","status":"active"}' };
            const opts = createSearchOptions({
                topics: ['test'],
                findField: 'type',
                findEq: 'payment',
            });
            const result = matches(entry, opts);
            expect(result.matched).to.be.false;
        });

        it('should handle case-insensitive matching', () => {
            const entry = { value: '{"type":"ORDER","status":"active"}' };
            const opts = createSearchOptions({
                topics: ['test'],
                findField: 'type',
                findEq: 'order',
                findCaseInsensitive: true,
            });
            const result = matches(entry, opts);
            expect(result.matched).to.be.true;
        });

        it('should use "value" as default json field for Kafka', () => {
            const entry = { value: '{"type":"order"}', message: '{"type":"wrong"}' };
            const opts = createSearchOptions({
                topics: ['test'],
                findField: 'type',
                findEq: 'order',
            });
            const result = matches(entry, opts);
            expect(result.matched).to.be.true;
        });

        it('should respect custom jsonField', () => {
            const entry = { body: '{"type":"order"}', value: '{"type":"wrong"}' };
            const opts = createSearchOptions({
                topics: ['test'],
                jsonField: 'body',
                findField: 'type',
                findEq: 'order',
            });
            const result = matches(entry, opts);
            expect(result.matched).to.be.true;
        });

        it('should handle nested JSON path extraction', () => {
            const entry = { value: '{"data":{"items":[{"id":"abc"}]}}' };
            const opts = createSearchOptions({
                topics: ['test'],
                jsonPath: 'data.items[0].id',
                findEq: 'abc',
            });
            // Note: jsonPath works with findField being empty => fullJson check
            const result = matches(entry, opts);
            expect(result.matched).to.be.true;
        });

        it('should handle double-encoded JSON', () => {
            const inner = JSON.stringify({ type: 'order' });
            const entry = { value: JSON.stringify(inner) };
            const opts = createSearchOptions({
                topics: ['test'],
                findField: 'type',
                findEq: 'order',
            });
            const result = matches(entry, opts);
            expect(result.matched).to.be.true;
        });

        it('should not match empty value', () => {
            const entry = { value: '' };
            const opts = createSearchOptions({
                topics: ['test'],
                findField: 'type',
                findEq: 'order',
            });
            const result = matches(entry, opts);
            expect(result.matched).to.be.false;
        });
    });

    describe('toHit', () => {
        it('should create a SearchHit with Kafka fields', () => {
            const hit = toHit(
                'my-topic',
                3,
                '42',
                '1709000000000',
                '{"type":"order"}',
                'my-key',
                { 'x-correlation-id': '123' },
            );

            expect(hit.topic).to.equal('my-topic');
            expect(hit.partition).to.equal(3);
            expect(hit.offset).to.equal('42');
            expect(hit.timestamp).to.equal('1709000000000');
            expect(hit.key).to.equal('my-key');
            expect(hit.headers).to.deep.equal({ 'x-correlation-id': '123' });
            expect(hit.rawMessage).to.equal('{"type":"order"}');
        });

        it('should format timestamp', () => {
            const hit = toHit('topic', 0, '0', '1709000000000', 'msg');
            expect(hit.timestampFormatted).to.be.a('string');
            expect(hit.timestampFormatted).to.not.equal('');
        });
    });
});
