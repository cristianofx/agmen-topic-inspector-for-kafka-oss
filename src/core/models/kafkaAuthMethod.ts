/**
 * Kafka authentication methods (SASL mechanisms).
 */
export enum KafkaAuthMethod {
    None = 'none',
    Plain = 'plain',
    ScramSha256 = 'scram-sha-256',
    ScramSha512 = 'scram-sha-512',
}
