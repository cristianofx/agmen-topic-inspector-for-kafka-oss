import { expect } from 'chai';
import { formatKafkaTimestamp, parseTimestampToMs, formatPartitionOffset } from '../../../src/core/models/kafkaOffset';

describe('kafkaOffset', () => {
    describe('formatKafkaTimestamp', () => {
        it('should format a valid epoch ms timestamp', () => {
            // 2024-02-27 10:00:00.000 UTC
            const result = formatKafkaTimestamp('1709024400000');
            expect(result).to.be.a('string');
            expect(result).to.include('2024');
        });

        it('should return empty string for undefined', () => {
            const result = formatKafkaTimestamp(undefined);
            expect(result).to.equal('');
        });

        it('should return empty string for empty string', () => {
            const result = formatKafkaTimestamp('');
            expect(result).to.equal('');
        });

        it('should return input for zero timestamp', () => {
            const result = formatKafkaTimestamp('0');
            expect(result).to.equal('0');
        });
    });

    describe('parseTimestampToMs', () => {
        it('should parse numeric epoch ms', () => {
            const result = parseTimestampToMs('1709024400000');
            expect(result).to.equal(1709024400000);
        });

        it('should parse ISO 8601 date string', () => {
            const result = parseTimestampToMs('2024-02-27T10:00:00.000Z');
            expect(result).to.be.a('number');
            expect(result).to.be.greaterThan(0);
        });

        it('should return undefined for empty string', () => {
            const result = parseTimestampToMs('');
            expect(result).to.be.undefined;
        });

        it('should return undefined for invalid input', () => {
            const result = parseTimestampToMs('not-a-date');
            expect(result).to.be.undefined;
        });
    });

    describe('formatPartitionOffset', () => {
        it('should format as P{partition}:{offset}', () => {
            const result = formatPartitionOffset(3, '42');
            expect(result).to.equal('P3:42');
        });
    });
});
