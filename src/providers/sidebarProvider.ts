import * as vscode from 'vscode';

export class SidebarProvider implements vscode.WebviewViewProvider {
    public static readonly viewType = 'kafkaInspector.welcome';

    constructor(private readonly _extensionUri: vscode.Uri) { }

    resolveWebviewView(
        webviewView: vscode.WebviewView,
        _context: vscode.WebviewViewResolveContext,
        _token: vscode.CancellationToken
    ): void {
        webviewView.webview.options = { enableScripts: true };
        webviewView.webview.html = this._getHtml();

        webviewView.webview.onDidReceiveMessage((msg) => {
            if (msg.type === 'openInspector') {
                vscode.commands.executeCommand('kafkaInspector.open');
            } else if (msg.type === 'addConnection') {
                vscode.commands.executeCommand('kafkaInspector.addConnection');
            }
        });
    }

    private _getHtml(): string {
        return /*html*/ `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<style>
    body {
        padding: 12px;
        font-family: var(--vscode-font-family);
        font-size: var(--vscode-font-size);
        color: var(--vscode-foreground);
    }
    .logo {
        text-align: center;
        margin-bottom: 16px;
    }
    .logo svg {
        width: 48px;
        height: 48px;
        stroke: var(--vscode-foreground);
        opacity: 0.7;
    }
    h3 {
        text-align: center;
        margin: 0 0 4px 0;
        font-weight: 600;
    }
    .subtitle {
        text-align: center;
        opacity: 0.7;
        font-size: 0.9em;
        margin-bottom: 20px;
    }
    button {
        display: block;
        width: 100%;
        padding: 8px 12px;
        margin-bottom: 8px;
        border: none;
        border-radius: 3px;
        cursor: pointer;
        font-size: 13px;
        font-family: var(--vscode-font-family);
    }
    .primary {
        background: var(--vscode-button-background);
        color: var(--vscode-button-foreground);
    }
    .primary:hover {
        background: var(--vscode-button-hoverBackground);
    }
    .secondary {
        background: var(--vscode-button-secondaryBackground);
        color: var(--vscode-button-secondaryForeground);
    }
    .secondary:hover {
        background: var(--vscode-button-secondaryHoverBackground);
    }
    .shortcut {
        text-align: center;
        margin-top: 16px;
        font-size: 0.85em;
        opacity: 0.6;
    }
    kbd {
        padding: 2px 6px;
        border-radius: 3px;
        background: var(--vscode-keybindingLabel-background);
        border: 1px solid var(--vscode-keybindingLabel-border);
        color: var(--vscode-keybindingLabel-foreground);
        font-family: var(--vscode-editor-font-family);
        font-size: 0.9em;
    }
</style>
</head>
<body>
    <div class="logo">
        <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round">
            <path d="M12 2L2 7l10 5 10-5-10-5z"/>
            <path d="M2 17l10 5 10-5"/>
            <path d="M2 12l10 5 10-5"/>
        </svg>
    </div>
    <h3>Agmen Topic Inspector for Kafka</h3>
    <p class="subtitle">Search, monitor &amp; replay Kafka Topics</p>

    <button class="primary" onclick="send('openInspector')">Open Inspector</button>
    <button class="secondary" onclick="send('addConnection')">Add Connection</button>

    <p class="shortcut"><kbd>Ctrl</kbd>+<kbd>Shift</kbd>+<kbd>K</kbd> to open</p>

    <script>
        const vscode = acquireVsCodeApi();
        function send(type) { vscode.postMessage({ type }); }
    </script>
</body>
</html>`;
    }
}
