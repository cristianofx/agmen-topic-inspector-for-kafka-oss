import * as vscode from 'vscode';
import { Kafka, Producer } from 'kafkajs';
import { ConnectionProfile } from '../core/models/connectionProfile';
import { SearchHit } from '../core/models/searchHit';
import { createSearchOptions } from '../core/models/searchOptions';
import { ConnectionService } from '../services/connectionService';
import { buildKafkaClient } from '../core/services/kafkaConnectionBuilder';
import { TopicDiscoveryService } from '../core/services/topicDiscoveryService';
import { SearchRunner } from '../core/services/searchRunner';
import { TopicWatcher } from '../core/services/topicWatcher';
import { SchemaRegistryService } from '../core/services/schemaRegistryService';

/**
 * Main panel provider for the Kafka Inspector webview.
 */
export class MainPanelProvider implements vscode.WebviewViewProvider {
    public static readonly viewType = 'kafkaInspector.mainPanel';

    private _view: vscode.WebviewView | undefined;
    private _panel: vscode.WebviewPanel | undefined;
    private _kafka: Kafka | undefined;
    private _searchRunner: SearchRunner | undefined;
    private _topicWatcher: TopicWatcher | undefined;
    private _schemaRegistry: SchemaRegistryService | undefined;
    private _results: SearchHit[] = [];
    private _currentProfile: ConnectionProfile | undefined;

    constructor(
        private readonly _extensionUri: vscode.Uri,
        private readonly _connectionService: ConnectionService,
    ) {}

    /**
     * Opens as a full editor panel.
     */
    openPanel(): void {
        if (this._panel) {
            this._panel.reveal(vscode.ViewColumn.One);
            return;
        }

        this._panel = vscode.window.createWebviewPanel(
            'kafkaInspector.mainPanel',
            'Agmen Topic Inspector for Kafka',
            vscode.ViewColumn.One,
            {
                enableScripts: true,
                retainContextWhenHidden: true,
                localResourceRoots: [
                    vscode.Uri.joinPath(this._extensionUri, 'dist', 'webview'),
                ],
            }
        );

        this._panel.webview.html = this._getHtmlForWebview(this._panel.webview);
        this._setupMessageHandler(this._panel.webview);

        this._panel.onDidDispose(() => {
            this._panel = undefined;
            this._cleanup();
        });
    }

    /**
     * Refreshes the profile list in the webview.
     */
    refreshProfiles(): void {
        this._sendProfiles();
    }

    /**
     * Selects a profile by ID and notifies the webview.
     */
    selectProfile(profileId: string): void {
        const profile = this._connectionService.getProfiles().find(p => p.id === profileId);
        if (profile) {
            this._currentProfile = profile;
        }
        this._getWebview()?.postMessage({
            type: 'selectProfileAfterSave',
            payload: { profileId },
        });
    }

    resolveWebviewView(
        webviewView: vscode.WebviewView,
        _context: vscode.WebviewViewResolveContext,
        _token: vscode.CancellationToken,
    ): void {
        this._view = webviewView;
        webviewView.webview.options = {
            enableScripts: true,
            localResourceRoots: [
                vscode.Uri.joinPath(this._extensionUri, 'dist', 'webview'),
            ],
        };
        webviewView.webview.html = this._getHtmlForWebview(webviewView.webview);
        this._setupMessageHandler(webviewView.webview);
    }

    private _getWebview(): vscode.Webview | undefined {
        return this._panel?.webview ?? this._view?.webview;
    }

    private _setupMessageHandler(webview: vscode.Webview): void {
        webview.onDidReceiveMessage(async (msg) => {
            try {
                switch (msg.type) {
                    case 'ready':
                        await this._onReady();
                        break;
                    case 'addConnection':
                        await this._onAddConnection();
                        break;
                    case 'editConnection':
                        await this._onEditConnection(msg.payload.profileId);
                        break;
                    case 'deleteConnection':
                        await this._onDeleteConnection(msg.payload.profileId);
                        break;
                    case 'manageProfiles':
                        await this._onManageProfiles();
                        break;
                    case 'selectConnection':
                        await this._onSelectConnection(msg.payload.profileId);
                        break;
                    case 'fetchTopics':
                        await this._onFetchTopics(msg.payload.profileId);
                        break;
                    case 'startSearch':
                        await this._onStartSearch(msg.payload);
                        break;
                    case 'startWatch':
                        await this._onStartWatch(msg.payload);
                        break;
                    case 'cancel':
                        await this._onCancel();
                        break;
                    case 'selectResult':
                        this._onSelectResult(msg.payload.index);
                        break;
                    case 'exportJson':
                        await this._onExportJson();
                        break;
                    case 'exportCsv':
                        await this._onExportCsv();
                        break;
                    case 'replay':
                        await this._onReplay(msg.payload.hitIndices);
                        break;
                    case 'replayAll':
                        await this._onReplayAll();
                        break;
                }
            } catch (err) {
                const errMsg = err instanceof Error ? err.message : String(err);
                this._getWebview()?.postMessage({ type: 'error', payload: { message: errMsg } });
            }
        });
    }

    private async _onReady(): Promise<void> {
        const profiles = this._connectionService.getProfiles();
        this._getWebview()?.postMessage({
            type: 'stateUpdate',
            payload: {
                profiles: profiles.map(p => ({ id: p.id, name: p.name, environment: p.environment })),
                results: this._results.map(h => ({
                    topic: h.topic,
                    partition: h.partition,
                    offset: h.offset,
                    timestamp: h.timestamp,
                    timestampFormatted: h.timestampFormatted,
                })),
            },
        });
    }

    private async _onAddConnection(): Promise<void> {
        vscode.commands.executeCommand('kafkaInspector.addConnection');
    }

    private async _onEditConnection(profileId: string): Promise<void> {
        const profile = this._connectionService.getProfiles().find(p => p.id === profileId);
        if (!profile) { return; }
        vscode.commands.executeCommand('kafkaInspector.editConnection', profile);
    }

    private async _onDeleteConnection(profileId: string): Promise<void> {
        const profile = this._connectionService.getProfiles().find(p => p.id === profileId);
        if (!profile) { return; }

        const confirm = await vscode.window.showWarningMessage(
            `Delete connection "${profile.name}"?`,
            { modal: true },
            'Delete'
        );
        if (confirm !== 'Delete') { return; }

        await this._connectionService.deleteProfile(profileId);
        this._sendProfiles();
    }

    private async _onManageProfiles(): Promise<void> {
        vscode.commands.executeCommand('kafkaInspector.manageProfiles');
    }

    private async _onSelectConnection(profileId: string): Promise<void> {
        const profile = this._connectionService.getProfiles().find(p => p.id === profileId);
        if (profile) {
            this._currentProfile = profile;
        }
    }

    private async _onFetchTopics(profileId: string): Promise<void> {
        const profile = this._connectionService.getProfiles().find(p => p.id === profileId);
        if (!profile) { return; }

        this._currentProfile = profile;
        this._sendStatus('Connecting...', 'connecting');

        const saslPassword = await this._connectionService.getDecryptedSaslPassword(profile.id);
        const kafka = buildKafkaClient(profile, saslPassword || undefined);
        this._kafka = kafka;

        // Initialize Schema Registry if configured
        this._schemaRegistry?.disconnect();
        this._schemaRegistry = undefined;
        if (profile.schemaRegistryUrl) {
            const srPassword = await this._connectionService.getDecryptedSchemaRegistryPassword(profile.id);
            const sr = new SchemaRegistryService();
            sr.connect(
                profile.schemaRegistryUrl,
                profile.schemaRegistryUsername || undefined,
                srPassword || undefined,
            );
            this._schemaRegistry = sr;
        }

        const discoveryService = new TopicDiscoveryService(kafka);
        try {
            const topics = await discoveryService.discoverTopics();
            this._getWebview()?.postMessage({
                type: 'topicsDiscovered',
                payload: topics,
            });
            this._sendStatus('Connected.', 'done');
        } catch (err) {
            const errMsg = err instanceof Error ? err.message : String(err);
            this._sendStatus(`Connection failed: ${errMsg}`, 'error');
        } finally {
            await discoveryService.dispose();
        }
    }

    private async _onStartSearch(payload: any): Promise<void> {
        if (!this._kafka || !this._currentProfile) {
            this._sendStatus('Not connected. Fetch topics first.', 'error');
            return;
        }

        const opts = createSearchOptions({
            topics: payload.topics || [],
            findField: payload.findField || undefined,
            findEq: payload.findEq || undefined,
            jsonField: payload.jsonField || 'value',
            findLast: payload.findLast ?? 0,
            findMax: payload.findMax ?? 100,
            newestFirst: payload.newestFirst ?? false,
            findCaseInsensitive: payload.caseInsensitive ?? false,
            conditionalFilter: payload.useAdvancedFilters ? payload.conditionalFilter : undefined,
        });

        this._results = [];
        this._sendStatus('Searching...', 'searchStarted');

        const startTime = Date.now();
        const runner = new SearchRunner(this._kafka, this._schemaRegistry);
        this._searchRunner = runner;

        try {
            let count = 0;
            for await (const hit of runner.search(opts, (scanned) => {
                this._sendStatus(`Searching... (${scanned} scanned, ${count} matches)`, 'searching');
            })) {
                this._results.push(hit);
                count++;
                this._getWebview()?.postMessage({
                    type: 'searchResult',
                    payload: {
                        topic: hit.topic,
                        partition: hit.partition,
                        offset: hit.offset,
                        timestamp: hit.timestamp,
                        timestampFormatted: hit.timestampFormatted,
                    },
                });
            }

            const elapsed = Date.now() - startTime;
            if (count === 0) {
                this._sendStatus('No matches found.', 'noMatches');
            }
            this._getWebview()?.postMessage({
                type: 'searchComplete',
                payload: { count, elapsedMs: elapsed },
            });
        } catch (err) {
            const errMsg = err instanceof Error ? err.message : String(err);
            this._sendStatus(`Search error: ${errMsg}`, 'error');
        } finally {
            this._searchRunner = undefined;
        }
    }

    private async _onStartWatch(payload: any): Promise<void> {
        if (!this._kafka || !this._currentProfile) {
            this._sendStatus('Not connected. Fetch topics first.', 'error');
            return;
        }

        const opts = createSearchOptions({
            topics: payload.topics || [],
            findField: payload.findField || undefined,
            findEq: payload.findEq || undefined,
            jsonField: payload.jsonField || 'value',
            findLast: 0,
            findMax: 0,
            newestFirst: false,
            findCaseInsensitive: payload.caseInsensitive ?? false,
            conditionalFilter: payload.useAdvancedFilters ? payload.conditionalFilter : undefined,
        });

        this._results = [];
        this._sendStatus('Watching...', 'searchStarted');

        const watcher = new TopicWatcher(this._kafka);
        this._topicWatcher = watcher;

        await watcher.start(opts,
            (hit) => {
                this._results.push(hit);
                this._getWebview()?.postMessage({
                    type: 'searchResult',
                    payload: {
                        topic: hit.topic,
                        partition: hit.partition,
                        offset: hit.offset,
                        timestamp: hit.timestamp,
                        timestampFormatted: hit.timestampFormatted,
                    },
                });
            },
            (error) => {
                this._sendStatus(`Watch error: ${error.message}`, 'error');
            }
        );
    }

    private async _onCancel(): Promise<void> {
        this._searchRunner?.cancel();
        await this._topicWatcher?.stop();
        this._topicWatcher = undefined;
        this._sendStatus('Canceled.', 'canceled');
    }

    private _onSelectResult(index: number): void {
        if (index < 0 || index >= this._results.length) { return; }
        const hit = this._results[index];
        let formatted = hit.rawMessage;
        try {
            const parsed = JSON.parse(formatted);
            formatted = JSON.stringify(parsed, null, 2);
        } catch { /* not JSON, keep as-is */ }

        this._getWebview()?.postMessage({
            type: 'resultSelected',
            payload: { formattedMessage: formatted },
        });
    }

    private async _onExportJson(): Promise<void> {
        if (this._results.length === 0) {
            vscode.window.showInformationMessage('No results to export.');
            return;
        }

        const uri = await vscode.window.showSaveDialog({
            defaultUri: vscode.Uri.file(`kafka-results-${timestamp()}.json`),
            filters: { 'JSON': ['json'] },
        });
        if (!uri) { return; }

        const data = JSON.stringify(this._results, null, 2);
        await vscode.workspace.fs.writeFile(uri, Buffer.from(data, 'utf-8'));
        vscode.window.showInformationMessage(`Exported ${this._results.length} results.`);
    }

    private async _onExportCsv(): Promise<void> {
        if (this._results.length === 0) {
            vscode.window.showInformationMessage('No results to export.');
            return;
        }

        const uri = await vscode.window.showSaveDialog({
            defaultUri: vscode.Uri.file(`kafka-results-${timestamp()}.csv`),
            filters: { 'CSV': ['csv'] },
        });
        if (!uri) { return; }

        let csv = 'topic,partition,offset,timestamp,key,rawMessage\n';
        for (const hit of this._results) {
            csv += `"${escapeCsv(hit.topic)}",${hit.partition},"${hit.offset}","${hit.timestamp}","${escapeCsv(hit.key ?? '')}","${escapeCsv(hit.rawMessage)}"\n`;
        }

        await vscode.workspace.fs.writeFile(uri, Buffer.from(csv, 'utf-8'));
        vscode.window.showInformationMessage(`Exported ${this._results.length} results.`);
    }

    private async _onReplay(hitIndices: number[]): Promise<void> {
        const hits = hitIndices
            .filter(i => i >= 0 && i < this._results.length)
            .map(i => this._results[i]);

        if (hits.length === 0) { return; }

        // Open replay dialog to select target
        vscode.commands.executeCommand('kafkaInspector.replayDialog', hits);
    }

    private async _onReplayAll(): Promise<void> {
        if (this._results.length === 0) {
            vscode.window.showInformationMessage('No results to replay.');
            return;
        }

        vscode.commands.executeCommand('kafkaInspector.replayDialog', this._results);
    }

    /**
     * Replays messages to a target Kafka cluster.
     */
    async replayMessages(
        targetProfile: ConnectionProfile,
        messages: SearchHit[],
    ): Promise<void> {
        let producer: Producer | undefined;
        try {
            const saslPassword = await this._connectionService.getDecryptedSaslPassword(targetProfile.id);
            const kafka = buildKafkaClient(targetProfile, saslPassword || undefined);
            producer = kafka.producer();
            await producer.connect();

            for (const msg of messages) {
                await producer.send({
                    topic: msg.topic,
                    messages: [{
                        key: msg.key || null,
                        value: msg.rawMessage,
                        headers: msg.headers as Record<string, string>,
                    }],
                });
            }

            vscode.window.showInformationMessage(
                `Replayed ${messages.length} message${messages.length > 1 ? 's' : ''} to ${targetProfile.name}.`
            );
        } catch (err) {
            const errMsg = err instanceof Error ? err.message : String(err);
            vscode.window.showErrorMessage(`Replay failed: ${errMsg}`);
        } finally {
            try { await producer?.disconnect(); } catch { /* ignore */ }
        }
    }

    private _sendProfiles(): void {
        const profiles = this._connectionService.getProfiles();
        this._getWebview()?.postMessage({
            type: 'connectionProfiles',
            payload: profiles.map(p => ({ id: p.id, name: p.name, environment: p.environment })),
        });
    }

    private _sendStatus(status: string, statusType: string): void {
        this._getWebview()?.postMessage({
            type: 'statusUpdate',
            payload: { status, statusType },
        });
    }

    private async _cleanup(): Promise<void> {
        this._searchRunner?.cancel();
        await this._topicWatcher?.stop();
        this._topicWatcher = undefined;
        this._searchRunner = undefined;
    }

    private _getHtmlForWebview(webview: vscode.Webview): string {
        const scriptUri = webview.asWebviewUri(
            vscode.Uri.joinPath(this._extensionUri, 'dist', 'webview', 'main.js')
        );
        const styleUri = webview.asWebviewUri(
            vscode.Uri.joinPath(this._extensionUri, 'dist', 'webview', 'main.css')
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
    <title>Agmen Topic Inspector for Kafka</title>
</head>
<body>
    <div class="app-container">
        <!-- Options Pane (left) -->
        <div class="options-pane" id="optionsPane">
            <!-- Connection -->
            <div class="section">
                <span class="section-label">Connection</span>
                <select id="connectionSelect" class="input-field"></select>
                <div class="button-row" style="margin-top: 6px;">
                    <button id="btnAddConn" class="btn btn-small">+ Add</button>
                    <button id="btnEditConn" class="btn btn-small">Edit</button>
                    <button id="btnDeleteConn" class="btn btn-small">Delete</button>
                    <button id="btnManageProfiles" class="btn btn-small">Manage</button>
                </div>
            </div>

            <!-- Topics -->
            <div class="section">
                <span class="section-label">Topics</span>
                <div class="button-row">
                    <button id="btnFetchTopics" class="btn btn-small btn-primary">Fetch Topics</button>
                    <button id="btnSelectAll" class="btn btn-small">All</button>
                    <button id="btnDeselectAll" class="btn btn-small">None</button>
                </div>
                <input type="text" id="topicFilter" class="input-field" placeholder="Filter topics..." style="margin-bottom: 4px;" />
                <div id="topicList" class="stream-list"></div>
            </div>

            <!-- Search Options -->
            <div class="section">
                <span class="section-label">Search</span>
                <div class="form-group">
                    <label class="form-label" for="findField">Find Field</label>
                    <input type="text" id="findField" class="input-field" placeholder="e.g. type" />
                </div>
                <div class="form-group">
                    <label class="form-label" for="findEq">Find Equals</label>
                    <input type="text" id="findEq" class="input-field" placeholder="e.g. order" />
                </div>
                <div class="form-group">
                    <label class="form-label" for="jsonField">JSON Field</label>
                    <input type="text" id="jsonField" class="input-field" value="value" />
                </div>
                <div class="form-row">
                    <div class="form-group half">
                        <label class="form-label" for="findLast">Find Last</label>
                        <input type="number" id="findLast" class="input-field" placeholder="all" min="0" />
                    </div>
                    <div class="form-group half">
                        <label class="form-label" for="findMax">Find Max</label>
                        <input type="number" id="findMax" class="input-field" value="100" min="1" />
                    </div>
                </div>
                <div class="checkbox-row">
                    <label><input type="checkbox" id="newestFirst" /> Newest first</label>
                    <label><input type="checkbox" id="caseInsensitive" /> Case insensitive</label>
                </div>
            </div>

            <!-- Advanced Filters -->
            <div class="section">
                <div class="checkbox-row">
                    <label>
                        <input type="checkbox" id="useAdvancedFilters" />
                        Advanced Filters
                    </label>
                    <button id="filterHelpBtn" class="btn-icon info-icon" title="Help">ℹ</button>
                </div>
                <div id="advancedFiltersSection" style="display: none; margin-top: 8px;">
                    <div class="form-group">
                        <label class="form-label">Combine with</label>
                        <select id="rootOperator" class="input-field">
                            <option value="And">AND</option>
                            <option value="Or">OR</option>
                        </select>
                    </div>
                    <div id="conditionsList"></div>
                    <div class="button-row" style="margin-top: 4px;">
                        <button id="addConditionBtn" class="btn btn-small">+ Condition</button>
                        <button id="addGroupBtn" class="btn btn-small">+ Group</button>
                    </div>
                    <div id="nestedGroupsList"></div>
                </div>
            </div>

            <!-- Actions -->
            <div class="section">
                <div class="button-row">
                    <button id="btnSearch" class="btn btn-primary">Search</button>
                    <button id="btnWatch" class="btn">Watch</button>
                    <button id="btnCancel" class="btn" disabled>Cancel</button>
                </div>
                <div id="statusText" class="status-text"></div>
            </div>
        </div>

        <!-- Content Area (right) -->
        <div class="content-area">
            <!-- Toolbar -->
            <div class="toolbar">
                <button id="btnToggleOptions" class="btn-icon" title="Toggle options">☰</button>
                <span id="summaryText" class="summary-text"></span>
                <span class="toolbar-spacer"></span>
                <button id="btnReplay" class="btn btn-small" disabled>Replay</button>
                <button id="btnReplayAll" class="btn btn-small" disabled>Replay All</button>
                <button id="btnExportJson" class="btn btn-small">JSON</button>
                <button id="btnExportCsv" class="btn btn-small">CSV</button>
            </div>

            <!-- Find bar (hidden by default) -->
            <div id="findBar" class="find-bar" style="display: none;">
                <input type="text" id="findInput" class="input-field find-input" placeholder="Find in message..." />
                <button id="btnFindPrev" class="btn-icon">▲</button>
                <button id="btnFindNext" class="btn-icon">▼</button>
                <label><input type="checkbox" id="findMatchCase" /> Aa</label>
                <label><input type="checkbox" id="findWholeWord" /> ⌗</label>
                <span id="findStatus" class="find-status"></span>
                <button id="btnFindClose" class="btn-icon">✕</button>
            </div>

            <!-- Split: results + viewer -->
            <div class="split-container">
                <div id="resultsPanel" class="results-panel">
                    <div id="resultsList"></div>
                </div>
                <div id="splitter" class="splitter"></div>
                <div id="viewerPanel" class="viewer-panel">
                    <pre id="rawMessage" class="raw-message"></pre>
                </div>
            </div>
        </div>
    </div>

    <!-- Filter Help Modal -->
    <div id="filterHelpModal" class="modal-overlay" style="display: none;">
        <div class="modal-content">
            <h3>Advanced Filter Help</h3>
            <h4>How It Works</h4>
            <p>Advanced filters let you build complex conditions that messages must match. You can combine multiple conditions with AND/OR logic and group them for complex expressions.</p>

            <h4>Operators</h4>
            <ul>
                <li><strong>Equals</strong> — exact match</li>
                <li><strong>Not Equals</strong> — inverse exact match</li>
                <li><strong>Contains</strong> — substring match</li>
                <li><strong>Exists</strong> — field presence check</li>
            </ul>

            <div class="help-example">
                <strong>1. Simple equality</strong>
                <p class="help-desc">Find entries where the field "type" equals "order".</p>
                <code>type  Equals  order</code>
            </div>

            <div class="help-example">
                <strong>2. Combined AND filters</strong>
                <p class="help-desc">Find entries where status is "active" AND type is "order".</p>
                <code>Combine with: AND<br/>status  Equals  active<br/>type  Equals  order</code>
            </div>

            <div class="help-example">
                <strong>3. OR group</strong>
                <p class="help-desc">Find entries where status is "active" AND type is either "error" or "warning".</p>
                <code>Combine with: AND<br/>status  Equals  active<br/>Group (OR):<br/>&nbsp;&nbsp;type  Equals  error<br/>&nbsp;&nbsp;type  Equals  warning</code>
                <p class="help-result">Result: status = "active" AND (type = "error" OR type = "warning")</p>
            </div>

            <div class="help-example">
                <strong>4. Contains operator</strong>
                <p class="help-desc">Find entries where the message field contains the word "timeout".</p>
                <code>message  Contains  timeout</code>
            </div>

            <div class="help-example">
                <strong>5. Basic search + advanced filters</strong>
                <p class="help-desc">The basic search (Find Field / Find Equals) is always applied first. Advanced filters are then applied on top.</p>
                <code class="help-basic">Find Field:   enabled<br/>Find Equals:   true</code>
                <code>Combine with: AND<br/>Group (OR):<br/>&nbsp;&nbsp;category  Equals  network<br/>&nbsp;&nbsp;category  Equals  storage</code>
                <p class="help-result">Result: enabled = "true" AND (category = "network" OR category = "storage")</p>
            </div>

            <div class="help-tip-box">
                <strong>Tip:</strong> The top-level combinator joins root conditions with groups. Conditions inside a group use the group's own combinator. To build "A AND (B OR C)", keep A at the root (AND), and put B and C inside an OR group.
            </div>

            <div style="text-align: right; margin-top: 12px;">
                <button id="filterHelpCloseBtn" class="btn btn-primary">Close</button>
            </div>
        </div>
    </div>

    <script nonce="${nonce}" src="${scriptUri}"></script>
</body>
</html>`;
    }
}

// --- Utility Functions ---

function getNonce(): string {
    let text = '';
    const possible = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
    for (let i = 0; i < 32; i++) {
        text += possible.charAt(Math.floor(Math.random() * possible.length));
    }
    return text;
}

function timestamp(): string {
    const d = new Date();
    const pad = (n: number) => String(n).padStart(2, '0');
    return `${d.getFullYear()}${pad(d.getMonth() + 1)}${pad(d.getDate())}_${pad(d.getHours())}${pad(d.getMinutes())}${pad(d.getSeconds())}`;
}

function escapeCsv(value: string): string {
    return value.replace(/"/g, '""');
}
