import http from 'k6/http';
import { Counter, Rate, Trend } from 'k6/metrics';

const port = __ENV.MCP_LOAD_PORT || '18787';
if (!/^\d{1,5}$/.test(port) || Number(port) < 1024 || Number(port) > 65535) {
    throw new Error('Use an unprivileged loopback port for the isolated fixture.');
}
const clients = Number(__ENV.MCP_LOAD_CLIENTS || 10);
if (![10, 100, 1000].includes(clients)) {
    throw new Error('MCP_LOAD_CLIENTS must be 10, 100, or 1000.');
}

// Reference fixture: 64 slots, 2 CPU, 768 MiB. Stress allows shedding
// only above the completion floor. Rejections never count towards the p95.
const budget = {
    10: { minFraction: 1, p95: 250 },
    100: { minFraction: 0.45, p95: 1000 },
    1000: { minFraction: 0.10, p95: 4000 },
}[clients];
const iterations = 3;
export const options = {
    scenarios: {
        sessions: {
            executor: 'per-vu-iterations',
            vus: clients,
            iterations,
            maxDuration: '90s',
        },
    },
    summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(50)', 'p(95)', 'p(99)'],
    thresholds: {
        iterations: [`count==${clients * iterations}`],
        mcp_unexpected_error: ['rate==0'],
        mcp_sessions_completed: [`count>=${Math.ceil(clients * iterations * budget.minFraction)}`],
        mcp_successful_session_ms: [`p(95)<=${budget.p95}`],
        mcp_recovery_ok: ['count==1'],
    },
    maxRedirects: 0,
};

const base = `http://127.0.0.1:${port}`;
const protocol = '2025-06-18';
const overload = new Counter('mcp_controlled_overload');
const errors = new Rate('mcp_unexpected_error');
const completed = new Counter('mcp_sessions_completed');
const sessionDuration = new Trend('mcp_successful_session_ms', true);
const recovery = new Counter('mcp_recovery_ok');
const rejected = new Counter('mcp_initialize_503');
const cleanupFailures = new Counter('mcp_cleanup_failures');

function request(method, name, params, session, confirmClosed = false) {
    const headers = {
        'Accept': 'application/json, text/event-stream',
        'MCP-Protocol-Version': protocol,
    };
    if (session) headers['Mcp-Session-Id'] = session;
    let payload = null;
    if (name) {
        headers['Content-Type'] = 'application/json';
        const message = { jsonrpc: '2.0', method: name };
        if (name !== 'notifications/initialized') {
            message.id = name === 'initialize' ? 1 : 2;
            message.params = params;
        }
        payload = JSON.stringify(message);
    }
    const requestOptions = {
        headers, redirects: 0, timeout: '10s',
        tags: { name: confirmClosed ? 'verify-closed' : name || 'delete-session' },
    };
    if (confirmClosed) requestOptions.responseCallback = http.expectedStatuses(404);
    return http.request(method, `${base}/mcp`, payload, requestOptions);
}

// The stateful transport may send empty SSE priming frames before its reply.
function rpcResult(response, id) {
    if (response.status !== 200 || !response.body) return null;
    const type = (response.headers['Content-Type'] || '').split(';')[0].trim().toLowerCase();
    let payloads;
    if (type === 'text/event-stream') {
        payloads = response.body.split(/\r?\n\r?\n/).map(event => event.split(/\r?\n/)
            .filter(line => line.startsWith('data:'))
            .map(line => line.slice(5).trimStart()).join('\n'));
    } else if (type === 'application/json') {
        payloads = [response.body];
    } else {
        return null;
    }
    try {
        for (const payload of payloads) {
            if (!payload.trim()) continue;
            const message = JSON.parse(payload);
            if (message.jsonrpc !== '2.0' || message.id !== id) continue;
            return 'error' in message ? null : message.result;
        }
    } catch {
        return null;
    }
    return null;
}

function ready() {
    const response = http.get(`${base}/readyz`, { redirects: 0, timeout: '3s' });
    return response.status === 200 && response.body === 'ready';
}

export function setup() {
    if (!ready()) throw new Error('Isolated MCP fixture is not ready.');
}

function listTools(opened, session) {
    const info = rpcResult(opened, 1);
    if (info?.protocolVersion !== protocol || !info.serverInfo?.name) return false;
    const initialized = request('POST', 'notifications/initialized', null, session);
    if (initialized.status !== 202 || initialized.body) return false;
    const result = rpcResult(request('POST', 'tools/list', {}, session), 2);
    return Array.isArray(result?.tools) && result.tools.some(tool => tool?.name === 'list_members');
}

function sessionCycle(probe) {
    const opened = request('POST', 'initialize', {
        protocolVersion: protocol,
        capabilities: {},
        clientInfo: { name: 'local-k6-schema', version: '1' },
    });
    const session = opened.headers['Mcp-Session-Id'];
    if (!probe) rejected.add(opened.status === 503 ? 1 : 0);
    if (opened.status === 503 && opened.headers['Retry-After'] === '1' && session === undefined) {
        return 'overload';
    }
    if (!/^[A-Za-z0-9_-]{1,256}$/.test(session || '')) return 'failed';

    // A bad handshake or list response still leaves a live session to delete.
    let listed = false;
    let closed = false;
    try {
        listed = listTools(opened, session);
    } finally {
        const response = request('DELETE', null, null, session);
        closed = response.status === 202 && !response.body;
        if (!probe) cleanupFailures.add(closed ? 0 : 1);
    }
    if (!listed || !closed) return 'failed';
    if (probe && request('POST', 'tools/list', {}, session, true).status !== 404) return 'failed';
    return 'completed';
}

export default function () {
    const started = Date.now();
    const outcome = sessionCycle(false);
    const success = outcome === 'completed';
    completed.add(success ? 1 : 0);
    if (success) sessionDuration.add(Date.now() - started);
    overload.add(outcome === 'overload' ? 1 : 0);
    errors.add(outcome === 'failed' || (clients === 10 && outcome === 'overload'));
}

export function teardown() {
    // Separate from the workload counters so this cannot rescue a failed run.
    const ok = ready() && sessionCycle(true) === 'completed';
    recovery.add(ok ? 1 : 0);
    if (!ok) throw new Error('MCP did not complete a fresh session and invalidate it after DELETE.');
}
