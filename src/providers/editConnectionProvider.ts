import * as vscode from 'vscode';
import { ConnectionProfile, createDefaultProfile } from '../core/models/connectionProfile';
import { ConnectionService } from '../services/connectionService';
import { buildKafkaClient } from '../core/services/kafkaConnectionBuilder';

/**
 * Manages the Edit Connection webview panel for Kafka.
 * Opens as a separate panel; resolves with the saved profile or undefined if canceled.
 */
export class EditConnectionProvider {
    private _panel: vscode.WebviewPanel | undefined;
    private _resolve: ((profile: ConnectionProfile | undefined) => void) | undefined;

    constructor(
        private readonly _extensionUri: vscode.Uri,
        private readonly _connectionService: ConnectionService,
    ) { }

    async openAsync(existingProfile?: ConnectionProfile): Promise<ConnectionProfile | undefined> {
        if (this._panel) {
            this._panel.reveal(vscode.ViewColumn.Two);
            return undefined;
        }

        const isEdit = !!existingProfile;
        const profile = existingProfile
            ? { ...existingProfile }
            : createDefaultProfile();

        return new Promise<ConnectionProfile | undefined>(async (resolve) => {
            this._resolve = resolve;

            this._panel = vscode.window.createWebviewPanel(
                'kafkaInspector.editConnection',
                isEdit ? `Edit: ${profile.name}` : 'New Connection',
                vscode.ViewColumn.Two,
                {
                    enableScripts: true,
                    retainContextWhenHidden: false,
                    localResourceRoots: [
                        vscode.Uri.joinPath(this._extensionUri, 'dist', 'webview'),
                    ],
                }
            );

            this._panel.webview.html = this._getHtmlForWebview(this._panel.webview);

            this._panel.webview.onDidReceiveMessage(async (msg) => {
                switch (msg.type) {
                    case 'ready':
                        await this._sendProfile(profile, isEdit);
                        break;
                    case 'save':
                        await this._onSave(msg.payload);
                        break;
                    case 'cancel':
                        this._close(undefined);
                        break;
                    case 'testConnection':
                        await this._testConnection(msg.payload);
                        break;
                }
            });

            this._panel.onDidDispose(() => {
                this._panel = undefined;
                if (this._resolve) {
                    this._resolve(undefined);
                    this._resolve = undefined;
                }
            });
        });
    }

    private async _sendProfile(profile: ConnectionProfile, isEdit: boolean): Promise<void> {
        let saslPassword = '';
        let schemaRegistryPassword = '';
        if (isEdit) {
            saslPassword = await this._connectionService.getDecryptedSaslPassword(profile.id) || '';
            schemaRegistryPassword = await this._connectionService.getDecryptedSchemaRegistryPassword(profile.id) || '';
        }

        this._panel?.webview.postMessage({
            type: 'loadProfile',
            payload: {
                ...profile,
                saslPassword,
                schemaRegistryPassword,
            },
        });
    }

    private async _onSave(payload: ConnectionProfile): Promise<void> {
        await this._connectionService.saveProfile(payload);
        this._close(payload);
    }

    private async _testConnection(payload: {
        brokers: string;
        clientId: string;
        authMethod: string;
        saslUsername: string;
        saslPassword: string;
        useSsl: boolean;
        sslRejectUnauthorized: boolean;
    }): Promise<void> {
        this._panel?.webview.postMessage({ type: 'testStarted' });

        try {
            const tempProfile = {
                ...createDefaultProfile(),
                brokers: payload.brokers,
                clientId: payload.clientId,
                authMethod: payload.authMethod as any,
                saslUsername: payload.saslUsername,
                saslPassword: payload.saslPassword,
                useSsl: payload.useSsl,
                sslRejectUnauthorized: payload.sslRejectUnauthorized,
            };

            const kafka = buildKafkaClient(tempProfile, payload.saslPassword);
            const admin = kafka.admin();

            await admin.connect();
            const topics = await admin.listTopics();
            await admin.disconnect();

            this._panel?.webview.postMessage({
                type: 'testResult',
                payload: {
                    success: true,
                    message: `Connected successfully! Found ${topics.length} topics.`,
                },
            });
        } catch (ex: unknown) {
            const msg = ex instanceof Error ? ex.message : String(ex);
            this._panel?.webview.postMessage({
                type: 'testResult',
                payload: {
                    success: false,
                    message: `Connection failed: ${msg}`,
                },
            });
        }
    }

    private _close(result: ConnectionProfile | undefined): void {
        if (this._resolve) {
            this._resolve(result);
            this._resolve = undefined;
        }
        this._panel?.dispose();
        this._panel = undefined;
    }

    private _getHtmlForWebview(webview: vscode.Webview): string {
        const scriptUri = webview.asWebviewUri(
            vscode.Uri.joinPath(this._extensionUri, 'dist', 'webview', 'editConnection.js')
        );
        const styleUri = webview.asWebviewUri(
            vscode.Uri.joinPath(this._extensionUri, 'dist', 'webview', 'editConnection.css')
        );
        const nonce = getNonce();

        return /*html*/ `<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <meta http-equiv="Content-Security-Policy"
          content="default-src 'none';
                   style-src ${webview.cspSource} 'unsafe-inline';
                   script-src 'nonce-${nonce}';
                   font-src ${webview.cspSource};">
    <link href="${styleUri}" rel="stylesheet">
    <title>Edit Connection</title>
</head>
<body>
    <div class="dialog-container">
        <div class="dialog-body">
            <!-- Name + Environment -->
            <div class="form-row">
                <div class="form-group flex-1">
                    <label class="form-label" for="connName">Name</label>
                    <input type="text" id="connName" class="input-field" placeholder="e.g., staging-kafka" autocomplete="off" />
                </div>
                <div class="form-group flex-shrink">
                    <label class="form-label" for="connEnv">Environment</label>
                    <select id="connEnv" class="input-field">
                        <option value="0">Dev</option>
                        <option value="1">Test</option>
                        <option value="2">Prod</option>
                    </select>
                </div>
            </div>

            <div class="separator"></div>

            <!-- Brokers -->
            <div class="form-group">
                <label class="form-label" for="brokers">Brokers</label>
                <input type="text" id="brokers" class="input-field" value="localhost:9092" placeholder="host:port, host:port" autocomplete="off" />
                <div id="brokersError" class="validation-error"></div>
            </div>

            <div class="form-group">
                <label class="form-label" for="clientId">Client ID</label>
                <input type="text" id="clientId" class="input-field" value="kafka-inspector" autocomplete="off" />
            </div>

            <!-- SSL -->
            <div class="form-group">
                <div style="display: flex; gap: 16px; font-size: 12px;">
                    <label><input type="checkbox" id="useSsl" /> Use SSL/TLS</label>
                    <label><input type="checkbox" id="sslRejectUnauthorized" checked /> Verify certificates</label>
                </div>
            </div>

            <div class="separator"></div>

            <!-- SASL Authentication (collapsible) -->
            <div class="section-header" id="saslAuthHeader">
                <span class="chevron" id="saslAuthChevron">&#9654;</span>
                <span>SASL Authentication</span>
            </div>
            <div class="section-content" id="saslAuthContent">
                <div class="form-group">
                    <label class="form-label" for="authMethod">Auth Method</label>
                    <select id="authMethod" class="input-field">
                        <option value="none">None</option>
                        <option value="plain">PLAIN</option>
                        <option value="scram-sha-256">SCRAM-SHA-256</option>
                        <option value="scram-sha-512">SCRAM-SHA-512</option>
                    </select>
                </div>
                <div class="form-group">
                    <label class="form-label" for="saslUsername">Username</label>
                    <input type="text" id="saslUsername" class="input-field" placeholder="leave empty if not required" autocomplete="off" />
                </div>
                <div class="form-group">
                    <label class="form-label" for="saslPassword">Password</label>
                    <input type="password" id="saslPassword" class="input-field" placeholder="leave empty if not required" autocomplete="off" />
                </div>
            </div>

            <div class="separator"></div>

            <!-- Schema Registry (collapsible) -->
            <div class="section-header" id="schemaRegistryHeader">
                <span class="chevron" id="schemaRegistryChevron">&#9654;</span>
                <span>Schema Registry</span>
            </div>
            <div class="section-content" id="schemaRegistryContent">
                <div class="form-group">
                    <label class="form-label" for="schemaRegistryUrl">URL</label>
                    <input type="text" id="schemaRegistryUrl" class="input-field" placeholder="http://localhost:8081" autocomplete="off" />
                </div>
                <div class="form-group">
                    <label class="form-label" for="schemaRegistryUsername">Username</label>
                    <input type="text" id="schemaRegistryUsername" class="input-field" placeholder="optional" autocomplete="off" />
                </div>
                <div class="form-group">
                    <label class="form-label" for="schemaRegistryPassword">Password</label>
                    <input type="password" id="schemaRegistryPassword" class="input-field" placeholder="optional" autocomplete="off" />
                </div>
            </div>
        </div>

        <!-- Footer -->
        <div class="dialog-footer">
            <div class="test-area">
                <div class="test-spinner" id="testSpinner"></div>
                <span class="test-result" id="testResult"></span>
            </div>
            <button id="btnTestConnection" class="btn btn-secondary" disabled>Test Connection</button>
            <span style="flex:1"></span>
            <button id="btnCancel" class="btn btn-secondary">Cancel</button>
            <button id="btnOk" class="btn" disabled>OK</button>
        </div>
    </div>
    <script nonce="${nonce}" src="${scriptUri}"></script>
</body>
</html>`;
    }
}

function getNonce(): string {
    let text = '';
    const possible = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
    for (let i = 0; i < 32; i++) {
        text += possible.charAt(Math.floor(Math.random() * possible.length));
    }
    return text;
}
