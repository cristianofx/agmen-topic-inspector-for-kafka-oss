import { ConditionalFilterGroup } from './conditionalFilterGroup';

export interface SearchOptions {
    /** Topics to search. */
    topics: string[];
    /** Partitions to restrict search to (empty = all). */
    partitions: number[];
    /** JSON field key to search for (e.g., "type"). */
    findField?: string;
    /** Value to match against findField. */
    findEq?: string;
    /** Root JSON field name containing the payload (default: "value"). */
    jsonField: string;
    /** JSON path for nested field extraction (e.g., "data.items[0].id"). */
    jsonPath?: string;
    /** How many recent messages to scan per partition. 0 = unlimited. */
    findLast: number;
    /** Maximum total results. */
    findMax: number;
    /** Search from timestamp (epoch ms). */
    findFromTimestamp?: number;
    /** Search to timestamp (epoch ms). */
    findToTimestamp?: number;
    /** Search from offset (per partition). */
    findFromOffset?: string;
    /** If true, search newest messages first. */
    newestFirst: boolean;
    /** If true, matching is case-insensitive. */
    findCaseInsensitive: boolean;
    /** If true, only return the value field in output. */
    messageOnly: boolean;
    /** Whether to use schema registry for deserialization. */
    useSchemaRegistry: boolean;
    /** Advanced conditional filter group (optional). */
    conditionalFilter?: ConditionalFilterGroup;
}

export function createSearchOptions(overrides: Partial<SearchOptions> & { topics: string[] }): SearchOptions {
    return {
        topics: overrides.topics,
        partitions: overrides.partitions ?? [],
        findField: overrides.findField,
        findEq: overrides.findEq,
        jsonField: overrides.jsonField ?? 'value',
        jsonPath: overrides.jsonPath,
        findLast: overrides.findLast ?? 0,
        findMax: overrides.findMax ?? 100,
        findFromTimestamp: overrides.findFromTimestamp,
        findToTimestamp: overrides.findToTimestamp,
        findFromOffset: overrides.findFromOffset,
        newestFirst: overrides.newestFirst ?? false,
        findCaseInsensitive: overrides.findCaseInsensitive ?? false,
        messageOnly: overrides.messageOnly ?? false,
        useSchemaRegistry: overrides.useSchemaRegistry ?? false,
        conditionalFilter: overrides.conditionalFilter,
    };
}
