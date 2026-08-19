/**
 * Kafka offset utilities.
 * Converts between timestamps and display-friendly formats.
 */

/**
 * Formats a Kafka timestamp (epoch ms string) to a human-readable date-time string.
 */
export function formatKafkaTimestamp(timestampMs: string | undefined): string {
    if (!timestampMs) { return ''; }
    const ms = parseInt(timestampMs, 10);
    if (isNaN(ms) || ms <= 0) { return timestampMs; }
    const d = new Date(ms);
    const pad = (n: number) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${String(d.getMilliseconds()).padStart(3, '0')}`;
}

/**
 * Parses a date-time string to epoch milliseconds.
 * Accepts ISO 8601 or "YYYY-MM-DD HH:mm:ss" format.
 * Returns undefined if the value is not a valid date.
 */
export function parseTimestampToMs(value: string): number | undefined {
    if (!value || !value.trim()) { return undefined; }
    const trimmed = value.trim();

    // Try numeric (already epoch ms)
    const numeric = Number(trimmed);
    if (!isNaN(numeric) && numeric > 0) { return numeric; }

    // Try Date constructor
    const d = new Date(trimmed);
    if (!isNaN(d.getTime())) { return d.getTime(); }

    return undefined;
}

/**
 * Returns a display string for an offset: "partition:offset"
 */
export function formatPartitionOffset(partition: number, offset: string): string {
    return `P${partition}:${offset}`;
}
