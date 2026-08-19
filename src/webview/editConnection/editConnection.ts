/**
 * Edit Connection webview script for Kafka Inspector.
 * Runs in the browser context inside the webview panel.
 */

interface VsCodeApi {
    postMessage(msg: unknown): void;
    getState(): unknown;
    setState(state: unknown): void;
}

declare function acquireVsCodeApi(): VsCodeApi;

const vscode = acquireVsCodeApi();

// --- DOM References ---
const nameInput = document.getElementById('connName') as HTMLInputElement;
const envSelect = document.getElementById('connEnv') as HTMLSelectElement;
const brokersInput = document.getElementById('brokers') as HTMLInputElement;
const brokersError = document.getElementById('brokersError') as HTMLElement;
const clientIdInput = document.getElementById('clientId') as HTMLInputElement;
const authMethodSelect = document.getElementById('authMethod') as HTMLSelectElement;
const saslUsernameInput = document.getElementById('saslUsername') as HTMLInputElement;
const saslPasswordInput = document.getElementById('saslPassword') as HTMLInputElement;
const useSslCheckbox = document.getElementById('useSsl') as HTMLInputElement;
const sslRejectUnauthorizedCheckbox = document.getElementById('sslRejectUnauthorized') as HTMLInputElement;

// Schema Registry
const schemaRegistryUrlInput = document.getElementById('schemaRegistryUrl') as HTMLInputElement;
const schemaRegistryUsernameInput = document.getElementById('schemaRegistryUsername') as HTMLInputElement;
const schemaRegistryPasswordInput = document.getElementById('schemaRegistryPassword') as HTMLInputElement;

const btnTestConnection = document.getElementById('btnTestConnection') as HTMLButtonElement;
const btnOk = document.getElementById('btnOk') as HTMLButtonElement;
const btnCancel = document.getElementById('btnCancel') as HTMLButtonElement;

const testSpinner = document.getElementById('testSpinner') as HTMLElement;
const testResult = document.getElementById('testResult') as HTMLElement;

const saslAuthHeader = document.getElementById('saslAuthHeader') as HTMLElement;
const saslAuthContent = document.getElementById('saslAuthContent') as HTMLElement;
const saslAuthChevron = document.getElementById('saslAuthChevron') as HTMLElement;

const schemaRegistryHeader = document.getElementById('schemaRegistryHeader') as HTMLElement;
const schemaRegistryContent = document.getElementById('schemaRegistryContent') as HTMLElement;
const schemaRegistryChevron = document.getElementById('schemaRegistryChevron') as HTMLElement;

let profileId = '';
let isTesting = false;

// --- Collapsible Sections ---
function toggleSection(content: HTMLElement, chevron: HTMLElement): void {
    const isOpen = content.classList.contains('open');
    if (isOpen) {
        content.classList.remove('open');
        chevron.classList.remove('open');
    } else {
        content.classList.add('open');
        chevron.classList.add('open');
    }
}

saslAuthHeader.addEventListener('click', () => toggleSection(saslAuthContent, saslAuthChevron));
schemaRegistryHeader.addEventListener('click', () => toggleSection(schemaRegistryContent, schemaRegistryChevron));

// --- Validation ---
function validateBrokerList(brokers: string): { valid: boolean; error: string } {
    const s = brokers?.trim();
    if (!s) {
        return { valid: false, error: 'Broker list is required.' };
    }

    const parts = s.split(',').map(p => p.trim()).filter(p => p.length > 0);
    if (parts.length === 0) {
        return { valid: false, error: 'At least one broker is required.' };
    }

    for (const part of parts) {
        const colonIdx = part.lastIndexOf(':');
        if (colonIdx >= 0) {
            const portStr = part.substring(colonIdx + 1);
            const port = parseInt(portStr, 10);
            if (isNaN(port)) {
                return { valid: false, error: `Port must be a number in "${part}".` };
            }
            if (port < 1 || port > 65535) {
                return { valid: false, error: `Port out of range in "${part}".` };
            }
        }
    }

    return { valid: true, error: '' };
}

let isBrokersValid = false;

function updateValidation(): void {
    const result = validateBrokerList(brokersInput.value);
    isBrokersValid = result.valid;

    if (result.valid) {
        brokersError.textContent = '';
        brokersInput.classList.remove('error');
    } else {
        brokersError.textContent = result.error;
        brokersInput.classList.add('error');
    }

    updateCanAccept();
}

function updateCanAccept(): void {
    const nameOk = (nameInput.value || '').trim().length > 0;
    btnOk.disabled = !(nameOk && isBrokersValid);
    btnTestConnection.disabled = !isBrokersValid || isTesting;
}

// --- Event Listeners ---
nameInput.addEventListener('input', updateCanAccept);
brokersInput.addEventListener('input', updateValidation);

btnCancel.addEventListener('click', () => {
    vscode.postMessage({ type: 'cancel' });
});

btnOk.addEventListener('click', () => {
    const profile = {
        id: profileId,
        name: nameInput.value.trim(),
        brokers: brokersInput.value.trim(),
        clientId: clientIdInput.value.trim() || 'kafka-inspector',
        authMethod: authMethodSelect.value,
        saslUsername: saslUsernameInput.value.trim(),
        saslPassword: saslPasswordInput.value,
        useSsl: useSslCheckbox.checked,
        sslRejectUnauthorized: sslRejectUnauthorizedCheckbox.checked,
        schemaRegistryUrl: schemaRegistryUrlInput.value.trim(),
        schemaRegistryUsername: schemaRegistryUsernameInput.value.trim(),
        schemaRegistryPassword: schemaRegistryPasswordInput.value,
        environment: parseInt(envSelect.value, 10),
        sortOrder: 0,
    };
    vscode.postMessage({ type: 'save', payload: profile });
});

btnTestConnection.addEventListener('click', () => {
    if (!isBrokersValid || isTesting) { return; }
    vscode.postMessage({
        type: 'testConnection',
        payload: {
            brokers: brokersInput.value.trim(),
            clientId: clientIdInput.value.trim() || 'kafka-inspector',
            authMethod: authMethodSelect.value,
            saslUsername: saslUsernameInput.value.trim(),
            saslPassword: saslPasswordInput.value,
            useSsl: useSslCheckbox.checked,
            sslRejectUnauthorized: sslRejectUnauthorizedCheckbox.checked,
        },
    });
});

// --- Incoming Messages from Extension ---
window.addEventListener('message', (event: MessageEvent) => {
    const msg = event.data;
    switch (msg.type) {
        case 'loadProfile': {
            const p = msg.payload;
            profileId = p.id;
            nameInput.value = p.name || '';
            envSelect.value = String(p.environment ?? 0);
            brokersInput.value = p.brokers || 'localhost:9092';
            clientIdInput.value = p.clientId || 'kafka-inspector';
            authMethodSelect.value = p.authMethod || 'none';
            saslUsernameInput.value = p.saslUsername || '';
            saslPasswordInput.value = p.saslPassword || '';
            useSslCheckbox.checked = p.useSsl ?? false;
            sslRejectUnauthorizedCheckbox.checked = p.sslRejectUnauthorized ?? true;
            schemaRegistryUrlInput.value = p.schemaRegistryUrl || '';
            schemaRegistryUsernameInput.value = p.schemaRegistryUsername || '';
            schemaRegistryPasswordInput.value = p.schemaRegistryPassword || '';

            // Auto-expand sections if they have data
            if (p.authMethod && p.authMethod !== 'none') {
                saslAuthContent.classList.add('open');
                saslAuthChevron.classList.add('open');
            }
            if (p.schemaRegistryUrl) {
                schemaRegistryContent.classList.add('open');
                schemaRegistryChevron.classList.add('open');
            }

            updateValidation();
            nameInput.focus();
            break;
        }
        case 'testResult': {
            isTesting = false;
            testSpinner.classList.remove('visible');
            testResult.textContent = msg.payload.message;
            testResult.className = 'test-result ' + (msg.payload.success ? 'success' : 'error');
            updateCanAccept();
            break;
        }
        case 'testStarted': {
            isTesting = true;
            testSpinner.classList.add('visible');
            testResult.textContent = '';
            testResult.className = 'test-result';
            updateCanAccept();
            break;
        }
    }
});

// Signal ready
vscode.postMessage({ type: 'ready' });
