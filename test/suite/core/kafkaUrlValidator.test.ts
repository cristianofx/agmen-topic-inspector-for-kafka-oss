import { expect } from 'chai';
import { validateBrokerList, parseBrokerList } from '../../../src/core/services/kafkaUrlValidator';

describe('kafkaUrlValidator', () => {
    describe('validateBrokerList', () => {
        it('should accept a single broker', () => {
            const result = validateBrokerList('localhost:9092');
            expect(result.valid).to.be.true;
        });

        it('should accept multiple comma-separated brokers', () => {
            const result = validateBrokerList('broker1:9092,broker2:9093,broker3:9094');
            expect(result.valid).to.be.true;
        });

        it('should accept hostname without port', () => {
            const result = validateBrokerList('my-kafka-cluster');
            expect(result.valid).to.be.true;
        });

        it('should accept hostname:port with spaces around commas', () => {
            const result = validateBrokerList('broker1:9092 , broker2:9093');
            expect(result.valid).to.be.true;
        });

        it('should reject empty string', () => {
            const result = validateBrokerList('');
            expect(result.valid).to.be.false;
            expect(result.error).to.contain('required');
        });

        it('should reject non-numeric port', () => {
            const result = validateBrokerList('localhost:abc');
            expect(result.valid).to.be.false;
            expect(result.error).to.contain('number');
        });

        it('should reject port out of range', () => {
            const result = validateBrokerList('localhost:99999');
            expect(result.valid).to.be.false;
            expect(result.error).to.contain('range');
        });

        it('should reject port 0', () => {
            const result = validateBrokerList('localhost:0');
            expect(result.valid).to.be.false;
            expect(result.error).to.contain('range');
        });
    });

    describe('parseBrokerList', () => {
        it('should parse single broker', () => {
            const result = parseBrokerList('localhost:9092');
            expect(result).to.deep.equal(['localhost:9092']);
        });

        it('should parse multiple brokers', () => {
            const result = parseBrokerList('broker1:9092,broker2:9093');
            expect(result).to.deep.equal(['broker1:9092', 'broker2:9093']);
        });

        it('should trim whitespace', () => {
            const result = parseBrokerList('  broker1:9092 , broker2:9093  ');
            expect(result).to.deep.equal(['broker1:9092', 'broker2:9093']);
        });

        it('should filter empty entries', () => {
            const result = parseBrokerList('broker1:9092,,broker2:9093');
            expect(result).to.deep.equal(['broker1:9092', 'broker2:9093']);
        });
    });
});
