import * as vscode from 'vscode';
import { ConnectionProfile } from '../core/models/connectionProfile';

const PROFILES_KEY = 'kafkaInspector.connectionProfiles';

/**
 * Manages persistence of connection profiles in VS Code globalState.
 * Passwords are stored separately in SecretStorage.
 */
export class ConnectionProfileStore {
    constructor(
        private readonly _globalState: vscode.Memento,
        private readonly _secrets: vscode.SecretStorage,
    ) { }

    getProfiles(): ConnectionProfile[] {
        return this._globalState.get<ConnectionProfile[]>(PROFILES_KEY) ?? [];
    }

    async saveProfiles(profiles: ConnectionProfile[]): Promise<void> {
        await this._globalState.update(PROFILES_KEY, profiles);
    }

    async storeSaslPassword(profileId: string, password: string): Promise<void> {
        await this._secrets.store(`kafkaInspector.saslPassword.${profileId}`, password);
    }

    async getSaslPassword(profileId: string): Promise<string | undefined> {
        return this._secrets.get(`kafkaInspector.saslPassword.${profileId}`);
    }

    async deleteSaslPassword(profileId: string): Promise<void> {
        await this._secrets.delete(`kafkaInspector.saslPassword.${profileId}`);
    }

    async storeSchemaRegistryPassword(profileId: string, password: string): Promise<void> {
        await this._secrets.store(`kafkaInspector.schemaRegistryPassword.${profileId}`, password);
    }

    async getSchemaRegistryPassword(profileId: string): Promise<string | undefined> {
        return this._secrets.get(`kafkaInspector.schemaRegistryPassword.${profileId}`);
    }

    async deleteSchemaRegistryPassword(profileId: string): Promise<void> {
        await this._secrets.delete(`kafkaInspector.schemaRegistryPassword.${profileId}`);
    }
}
