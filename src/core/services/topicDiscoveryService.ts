import { Kafka, Admin } from 'kafkajs';
import { TopicSelectionItem } from '../models/topicSelectionItem';

/**
 * Discovers Kafka topics using the admin API.
 */
export class TopicDiscoveryService {
    private _admin: Admin | undefined;

    constructor(private readonly _kafka: Kafka) { }

    /**
     * Lists all topics on the Kafka cluster, with partition counts.
     * Filters out internal topics by default.
     */
    async discoverTopics(includeInternal: boolean = false): Promise<TopicSelectionItem[]> {
        const admin = this._kafka.admin();
        this._admin = admin;

        try {
            await admin.connect();

            const topicNames = await admin.listTopics();
            const metadata = await admin.fetchTopicMetadata({ topics: topicNames });

            const items: TopicSelectionItem[] = [];
            for (const topic of metadata.topics) {
                // Skip internal topics (prefixed with __) unless requested
                if (!includeInternal && topic.name.startsWith('__')) {
                    continue;
                }
                items.push({
                    name: topic.name,
                    partitionCount: topic.partitions.length,
                });
            }

            // Sort alphabetically
            items.sort((a, b) => a.name.localeCompare(b.name));
            return items;
        } finally {
            try { await admin.disconnect(); } catch { /* ignore */ }
            this._admin = undefined;
        }
    }

    async dispose(): Promise<void> {
        try { await this._admin?.disconnect(); } catch { /* ignore */ }
        this._admin = undefined;
    }
}
