import { ConnectionProfile } from '../core/models/connectionProfile';
import { ConnectionProfileStore } from './connectionProfileStore';

/**
 * Higher-level connection service.
 * Handles CRUD on profiles including password storage.
 */
export class ConnectionService {
    constructor(private readonly _store: ConnectionProfileStore) { }

    getProfiles(): ConnectionProfile[] {
        return this._store.getProfiles();
    }

    async saveProfile(profile: ConnectionProfile): Promise<void> {
        const profiles = this._store.getProfiles();
        const existing = profiles.findIndex(p => p.id === profile.id);

        // Store passwords securely
        if (profile.saslPassword) {
            await this._store.storeSaslPassword(profile.id, profile.saslPassword);
        }
        if (profile.schemaRegistryPassword) {
            await this._store.storeSchemaRegistryPassword(profile.id, profile.schemaRegistryPassword);
        }

        // Clear passwords from profile before persisting
        const profileToSave = {
            ...profile,
            saslPassword: '',
            schemaRegistryPassword: '',
        };

        if (existing >= 0) {
            profiles[existing] = profileToSave;
        } else {
            profiles.push(profileToSave);
        }

        await this._store.saveProfiles(profiles);
    }

    async deleteProfile(profileId: string): Promise<void> {
        const profiles = this._store.getProfiles().filter(p => p.id !== profileId);
        await this._store.saveProfiles(profiles);
        await this._store.deleteSaslPassword(profileId);
        await this._store.deleteSchemaRegistryPassword(profileId);
    }

    async getDecryptedSaslPassword(profileId: string): Promise<string | undefined> {
        return this._store.getSaslPassword(profileId);
    }

    async getDecryptedSchemaRegistryPassword(profileId: string): Promise<string | undefined> {
        return this._store.getSchemaRegistryPassword(profileId);
    }
}
