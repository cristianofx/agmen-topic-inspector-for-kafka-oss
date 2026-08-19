import { KafkaAuthMethod } from './kafkaAuthMethod';
import { ProfileEnvironment } from './profileEnvironment';

export interface ConnectionProfile {
    id: string;
    name: string;
    environment: ProfileEnvironment;
    sortOrder: number;

    // Kafka connection
    brokers: string;          // Comma-separated broker list e.g. "localhost:9092,broker2:9092"
    clientId: string;

    // SASL authentication
    authMethod: KafkaAuthMethod;
    saslUsername: string;
    saslPassword: string;     // Stored in VS Code SecretStorage; empty in profile JSON

    // SSL/TLS
    useSsl: boolean;
    sslRejectUnauthorized: boolean;

    // Schema Registry (optional)
    schemaRegistryUrl: string;
    schemaRegistryUsername: string;
    schemaRegistryPassword: string; // Stored in VS Code SecretStorage; empty in profile JSON
}

export function createDefaultProfile(): ConnectionProfile {
    return {
        id: crypto.randomUUID(),
        name: '',
        environment: ProfileEnvironment.Dev,
        sortOrder: 0,
        brokers: 'localhost:9092',
        clientId: 'kafka-inspector',
        authMethod: KafkaAuthMethod.None,
        saslUsername: '',
        saslPassword: '',
        useSsl: false,
        sslRejectUnauthorized: true,
        schemaRegistryUrl: '',
        schemaRegistryUsername: '',
        schemaRegistryPassword: '',
    };
}
