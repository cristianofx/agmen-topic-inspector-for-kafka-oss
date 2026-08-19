/**
 * Message protocol between extension host and webview.
 */

// ---- Extension → Webview ----

export interface StateUpdatePayload {
    profiles: Array<{ id: string; name: string; environment: number }>;
    results: SearchResultPayload[];
}

export interface SearchResultPayload {
    topic: string;
    partition: number;
    offset: string;
    timestamp: string;
    timestampFormatted?: string;
    rawMessage?: string;
    key?: string;
}

export interface SearchCompletePayload {
    count: number;
    elapsedMs: number;
}

export interface StatusUpdatePayload {
    status: string;
    statusType: 'searching' | 'watching' | 'connecting' | 'done' | 'noMatches' | 'canceled' | 'error';
}

// ---- Webview → Extension ----

export interface SearchOptionsDto {
    topics: string[];
    partitions: number[];
    findField: string;
    findEq: string;
    jsonField: string;
    findLast?: number;
    findMax?: number;
    newestFirst: boolean;
    caseInsensitive: boolean;
    useAdvancedFilters: boolean;
    conditionalFilter?: any;
    useSchemaRegistry?: boolean;
}

// Message types:
// Extension → Webview: stateUpdate, connectionProfiles, selectProfileAfterSave,
//                      topicsDiscovered, searchResult, searchComplete, statusUpdate,
//                      resultSelected, error
// Webview → Extension: ready, addConnection, editConnection, deleteConnection,
//                      manageProfiles, selectConnection, fetchTopics,
//                      startSearch, startWatch, cancel,
//                      selectResult, exportJson, exportCsv,
//                      replay, replayAll
