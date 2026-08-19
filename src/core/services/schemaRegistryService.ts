/**
 * Schema Registry service for deserializing Kafka messages.
 * Uses @kafkajs/confluent-schema-registry to decode Avro/Protobuf/JSON Schema messages.
 */
import { SchemaRegistry } from '@kafkajs/confluent-schema-registry';

export class SchemaRegistryService {
    private _registry: SchemaRegistry | undefined;

    connect(url: string, username?: string, password?: string): void {
        const auth = username && password
            ? { username, password }
            : undefined;

        this._registry = new SchemaRegistry({
            host: url,
            auth,
        });
    }

    /**
     * Attempts to decode a message value using the schema registry.
     * Returns the decoded object or undefined if decoding is not possible.
     * Falls back to plain string if the message doesn't have a schema ID prefix.
     */
    async tryDecode(value: Buffer | null): Promise<any | undefined> {
        if (!this._registry || !value || value.length === 0) {
            return undefined;
        }

        // Confluent wire format starts with magic byte 0x00 followed by 4-byte schema ID
        if (value.length < 5 || value[0] !== 0x00) {
            return undefined; // Not a schema-registry-encoded message
        }

        try {
            return await this._registry.decode(value);
        } catch {
            return undefined;
        }
    }

    disconnect(): void {
        this._registry = undefined;
    }
}
