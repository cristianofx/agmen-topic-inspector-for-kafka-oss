import { Kafka, SASLOptions, logLevel } from 'kafkajs';
import * as tls from 'tls';
import { ConnectionProfile } from '../models/connectionProfile';
import { KafkaAuthMethod } from '../models/kafkaAuthMethod';
import { parseBrokerList } from './kafkaUrlValidator';

/**
 * Builds a kafkajs Kafka instance from a ConnectionProfile.
 */
export function buildKafkaClient(profile: ConnectionProfile, saslPassword?: string): Kafka {
    const brokers = parseBrokerList(profile.brokers);

    let sasl: SASLOptions | undefined;
    if (profile.authMethod && profile.authMethod !== KafkaAuthMethod.None) {
        sasl = {
            mechanism: profile.authMethod as 'plain' | 'scram-sha-256' | 'scram-sha-512',
            username: profile.saslUsername,
            password: saslPassword || profile.saslPassword || '',
        };
    }

    // Build SSL/TLS config — compatible with cloud providers like Aiven, Confluent, etc.
    let sslConfig: tls.ConnectionOptions | boolean | undefined;
    if (profile.useSsl) {
        sslConfig = {
            rejectUnauthorized: profile.sslRejectUnauthorized,
            minVersion: 'TLSv1.2' as tls.SecureVersion,
            // Omit checkServerIdentity when not verifying certificates
            ...(profile.sslRejectUnauthorized ? {} : { checkServerIdentity: () => undefined }),
        };
    }

    return new Kafka({
        clientId: profile.clientId || 'kafka-inspector',
        brokers,
        sasl,
        ssl: sslConfig,
        connectionTimeout: 10000,
        requestTimeout: 30000,
        logLevel: logLevel.WARN,
    });
}
