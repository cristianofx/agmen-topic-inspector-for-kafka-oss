/**
 * Validates Kafka broker list format.
 * Accepts comma-separated "host:port" entries.
 */

export interface ValidationResult {
    valid: boolean;
    error: string;
}

export function validateBrokerList(brokers: string): ValidationResult {
    const s = brokers?.trim();
    if (!s) {
        return { valid: false, error: 'Broker list is required.' };
    }

    const parts = s.split(',').map(p => p.trim()).filter(p => p.length > 0);
    if (parts.length === 0) {
        return { valid: false, error: 'At least one broker is required.' };
    }

    for (const part of parts) {
        const result = validateSingleBroker(part);
        if (!result.valid) {
            return result;
        }
    }

    return { valid: true, error: '' };
}

/**
 * Strip scheme prefixes (https://, http://, kafka://) and user-info
 * so users can paste a full URL and it still works.
 */
function stripScheme(broker: string): string {
    let b = broker.trim();
    // Remove scheme
    b = b.replace(/^(https?|kafka):\/\//i, '');
    // Remove user-info (e.g. "user:pass@host:port" → "host:port")
    const atIdx = b.indexOf('@');
    if (atIdx >= 0) {
        b = b.substring(atIdx + 1);
    }
    // Remove path (e.g. "host:port/path" → "host:port")
    const slashIdx = b.indexOf('/');
    if (slashIdx >= 0) {
        b = b.substring(0, slashIdx);
    }
    return b;
}

function validateSingleBroker(broker: string): ValidationResult {
    const cleaned = stripScheme(broker);

    // Simple host:port format
    const colonIdx = cleaned.lastIndexOf(':');
    if (colonIdx < 0) {
        // Just a hostname is valid (default port 9092)
        if (!cleaned || cleaned.includes(' ')) {
            return { valid: false, error: `Invalid broker: "${broker}".` };
        }
        return { valid: true, error: '' };
    }

    const host = cleaned.substring(0, colonIdx);
    const portStr = cleaned.substring(colonIdx + 1);

    if (!host) {
        return { valid: false, error: `Host is required in "${broker}".` };
    }

    const port = parseInt(portStr, 10);
    if (isNaN(port)) {
        return { valid: false, error: `Port must be a number in "${broker}".` };
    }
    if (port < 1 || port > 65535) {
        return { valid: false, error: `Port out of range in "${broker}".` };
    }

    return { valid: true, error: '' };
}

/**
 * Parses a comma-separated broker string into an array of "host:port".
 * Strips scheme prefixes, user-info, and paths automatically.
 */
export function parseBrokerList(brokers: string): string[] {
    return brokers
        .split(',')
        .map(b => stripScheme(b.trim()))
        .filter(b => b.length > 0);
}
