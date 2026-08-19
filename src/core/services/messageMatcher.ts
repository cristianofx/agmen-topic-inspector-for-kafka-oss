import { SearchOptions } from '../models/searchOptions';
import { SearchHit } from '../models/searchHit';
import { formatKafkaTimestamp } from '../models/kafkaOffset';
import * as conditionalMatcher from './conditionalMatcher';

const MAX_JSON_SEARCH_DEPTH = 50;

/**
 * Checks if a Kafka message matches the search criteria.
 * The entryFields is a Record<string, string> representing the deserialized message.
 * For Kafka, the default JSON field is "value" (the message body).
 */
export function matches(
    entryFields: Record<string, string>,
    opts: SearchOptions,
): { matched: boolean; rawMessage?: string | undefined } {
    // Advanced conditional filters take precedence over the basic field matcher.
    if (opts.conditionalFilter &&
        (opts.conditionalFilter.conditions.length > 0 ||
            opts.conditionalFilter.nestedGroups?.length)) {
        return conditionalMatcher.matches(entryFields, opts.conditionalFilter, opts);
    }

    // Legacy single-field filter logic
    const caseInsensitive = opts.findCaseInsensitive;
    const jsonFieldName = opts.jsonField || 'value';
    const noFieldFilter = !opts.findField || opts.findField === '';
    const noEqFilter = opts.findEq === undefined || opts.findEq === null || opts.findEq === '';

    // If no filters at all, return the raw value as a match
    if (noFieldFilter && noEqFilter) {
        const rawValue = entryFields[jsonFieldName] || entryFields['value'] || '';
        if (rawValue) {
            // Try to pretty-format JSON, otherwise return raw
            let formatted = rawValue;
            try {
                const parsed = JSON.parse(rawValue);
                formatted = JSON.stringify(parsed);
            } catch { /* keep as-is */ }
            return { matched: true, rawMessage: formatted };
        }
        return { matched: false, rawMessage: undefined };
    }

    for (const [key, value] of Object.entries(entryFields)) {
        if (!keyEquals(key, jsonFieldName, caseInsensitive)) { continue; }
        if (!value || !value.trim()) { continue; }

        let root = tryExtractJsonRoot(value);

        if (root === undefined) {
            // Try secondary decode: JSON string literal
            try {
                const parsed = JSON.parse(value);
                if (typeof parsed === 'string') {
                    const innerRoot = tryExtractJsonRoot(parsed);
                    if (innerRoot !== undefined) {
                        root = innerRoot;
                    } else {
                        // plain string case
                        if (opts.findField !== undefined && opts.findField !== '') {
                            if (!opts.findEq || stringEquals(parsed, opts.findEq, caseInsensitive)) {
                                return { matched: true, rawMessage: parsed };
                            }
                        } else if (!opts.findField) {
                            return { matched: true, rawMessage: parsed };
                        }
                        continue;
                    }
                } else {
                    continue;
                }
            } catch {
                // Not JSON at all — if we have a findEq, check if the value contains it
                if (noFieldFilter && opts.findEq) {
                    const haystack = caseInsensitive ? value.toLowerCase() : value;
                    const needle = caseInsensitive ? opts.findEq.toLowerCase() : opts.findEq;
                    if (haystack.includes(needle)) {
                        return { matched: true, rawMessage: value };
                    }
                }
                continue;
            }
        }

        // We have a JSON root
        let extracted: string | undefined;

        if (opts.jsonPath) {
            const result = tryGetByPath(root, opts.jsonPath);
            if (result !== undefined) {
                extracted = jsonValueToString(result);
            }
        } else if (opts.findField) {
            const result = tryFindFirstByKey(root, opts.findField, caseInsensitive, 0);
            if (result !== undefined) {
                extracted = jsonValueToString(result);
            }
        } else {
            extracted = jsonValueToString(root);
        }

        if (extracted !== undefined) {
            if ((!opts.findField || opts.findField === '') && opts.findEq) {
                // No field specified but equality value: contains check
                if (extracted.includes(opts.findEq)) {
                    return { matched: true, rawMessage: getRawMessageValue(root, opts) };
                }
            } else {
                const eqOk = opts.findEq === undefined || opts.findEq === null ||
                    stringEquals(extracted, opts.findEq, caseInsensitive);
                if (eqOk) {
                    return { matched: true, rawMessage: getRawMessageValue(root, opts) };
                }
            }
        }
    }

    return { matched: false, rawMessage: undefined };
}

/** Creates a SearchHit from a Kafka message. */
export function toHit(
    topic: string,
    partition: number,
    offset: string,
    timestamp: string,
    rawMessage: string | undefined,
    key?: string,
    headers?: Record<string, string>,
): SearchHit {
    return {
        topic,
        partition,
        offset,
        timestamp,
        timestampFormatted: formatKafkaTimestamp(timestamp),
        rawMessage: rawMessage ?? '',
        key,
        headers,
    };
}

// --- Internal helpers ---

function getRawMessageValue(root: unknown, opts: SearchOptions): string | undefined {
    if (opts.messageOnly) {
        return JSON.stringify(root);
    }
    if (typeof root === 'string') { return root; }
    if (typeof root === 'object' && root !== null) { return JSON.stringify(root); }
    return undefined;
}

function tryExtractJsonRoot(value: string): unknown | undefined {
    try {
        const s = value.trim();
        if (s.length === 0) { return undefined; }

        // Case 1: direct JSON object/array
        if (s[0] === '{' || s[0] === '[') {
            return JSON.parse(s);
        }

        // Case 2: JSON string literal that itself contains JSON
        if (s[0] === '"') {
            const outer = JSON.parse(s);
            if (typeof outer === 'string') {
                const inner = outer.trim();
                if (inner.startsWith('{') || inner.startsWith('[')) {
                    return JSON.parse(inner);
                }
            }
        }
    } catch { /* swallow parse errors */ }
    return undefined;
}

function tryGetByPath(root: unknown, path: string): unknown | undefined {
    let cur: unknown = root;
    const segs = path.split('.').filter(s => s.length > 0);

    for (const raw of segs) {
        let name = raw;
        let arrIndex: number | undefined;

        const lb = raw.indexOf('[');
        if (lb >= 0 && raw.endsWith(']')) {
            const idxStr = raw.substring(lb + 1, raw.length - 1);
            const idx = parseInt(idxStr, 10);
            if (!isNaN(idx)) {
                name = raw.substring(0, lb);
                arrIndex = idx;
            }
        }

        if (name) {
            if (typeof cur !== 'object' || cur === null || Array.isArray(cur)) {
                return undefined;
            }
            if (!(name in (cur as Record<string, unknown>))) {
                return undefined;
            }
            cur = (cur as Record<string, unknown>)[name];
        }

        if (arrIndex !== undefined) {
            if (!Array.isArray(cur) || arrIndex < 0 || arrIndex >= cur.length) {
                return undefined;
            }
            cur = cur[arrIndex];
        }
    }

    return cur;
}

function tryFindFirstByKey(
    root: unknown,
    key: string,
    caseInsensitive: boolean,
    depth: number,
): unknown | undefined {
    if (depth > MAX_JSON_SEARCH_DEPTH) { return undefined; }

    if (typeof root === 'object' && root !== null && !Array.isArray(root)) {
        for (const [propName, propValue] of Object.entries(root)) {
            if (keyEquals(propName, key, caseInsensitive)) {
                return propValue;
            }
            const found = tryFindFirstByKey(propValue, key, caseInsensitive, depth + 1);
            if (found !== undefined) { return found; }
        }
    } else if (Array.isArray(root)) {
        for (const item of root) {
            const found = tryFindFirstByKey(item, key, caseInsensitive, depth + 1);
            if (found !== undefined) { return found; }
        }
    }

    return undefined;
}

function jsonValueToString(value: unknown): string {
    if (value === null) { return 'null'; }
    if (value === undefined) { return ''; }
    if (typeof value === 'string') { return value; }
    if (typeof value === 'number' || typeof value === 'boolean') { return String(value); }
    return JSON.stringify(value);
}

function keyEquals(a: string, b: string, caseInsensitive: boolean): boolean {
    if (caseInsensitive) {
        return a.toLowerCase() === b.toLowerCase();
    }
    return a === b;
}

function stringEquals(a: string, b: string, caseInsensitive: boolean): boolean {
    if (caseInsensitive) {
        return a.toLowerCase() === b.toLowerCase();
    }
    return a === b;
}
