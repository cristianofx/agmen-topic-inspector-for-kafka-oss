/**
 * Represents a single search result from a Kafka topic.
 */
export interface SearchHit {
    /** Topic name */
    topic: string;
    /** Partition number */
    partition: number;
    /** Offset within the partition */
    offset: string;
    /** Kafka message timestamp (epoch ms as string) */
    timestamp: string;
    /** Display-formatted timestamp */
    timestampFormatted?: string;
    /** The raw message payload (pretty-printed JSON if possible) */
    rawMessage: string;
    /** Optional message key */
    key?: string;
    /** Optional message headers as key-value pairs */
    headers?: Record<string, string>;
}
