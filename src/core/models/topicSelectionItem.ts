/**
 * Represents a Kafka topic with metadata, used in the topic list UI.
 */
export interface TopicSelectionItem {
    /** Topic name */
    name: string;
    /** Number of partitions (if known) */
    partitionCount?: number;
}
