import http from 'k6/http';
import { Counter, Rate } from 'k6/metrics';

const port = __ENV.MCP_LOAD_PORT || '18787';
if (!/^\d{1,5}$/.test(port) || Number(port) < 1024 || Number(port) > 65535) {
    throw new Error('Use an unprivileged loopback port for the isolated fixture.');
}
const clients = Number(__ENV.MCP_LOAD_CLIENTS || 10);
if (![10, 100, 1000].includes(clients)) {
    throw new Error('MCP_LOAD_CLIENTS must be 10, 100, or 1000.');
}

export const options = {
    scenarios: {
        sessions: {
            executor: 'per-vu-iterations',
            vus: clients,
            iterations: 3,
            maxDuration: '90s',
        },
    },
    summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(50)', 'p(95)', 'p(99)'],
    thresholds: { mcp_unexpected_error: ['rate==0'] },
    maxRedirects: 0,
};

const base = `http://127.0.0.1:${port}`;
const protocol = '2025-06-18';
const overload = new Counter('mcp_controlled_overload');
const errors = new Rate('mcp_unexpected_error');

function request(method, name, params, session) {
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
            message.id = 1;
            message.params = params;
        }
        payload = JSON.stringify(message);
    }
    return http.request(method, `${base}/mcp`, payload, {
        headers, redirects: 0, timeout: '10s', tags: { name: name || 'delete-session' },
    });
}

export function setup() {
    const ready = http.get(`${base}/readyz`, { redirects: 0, timeout: '3s' });
    if (ready.status !== 200) throw new Error('Isolated MCP fixture is not ready.');
}

export default function () {
    const opened = request('POST', 'initialize', {
        protocolVersion: protocol,
        capabilities: {},
        clientInfo: { name: 'local-k6-schema', version: '1' },
    });
    overload.add(opened.status === 503 ? 1 : 0);
    if (opened.status === 503) {
        errors.add(false);
        return;
    }
    const session = opened.headers['Mcp-Session-Id'];
    if (opened.status !== 200 || !session) {
        errors.add(true);
        return;
    }
    const initialized = request('POST', 'notifications/initialized', null, session);
    const listed = request('POST', 'tools/list', {}, session);
    const closed = request('DELETE', null, null, session);
    errors.add(
        ![200, 202, 204].includes(initialized.status)
        || listed.status !== 200
        || !/"tools"\s*:\s*\[/.test(listed.body || '')
        || ![200, 202, 204].includes(closed.status),
    );
}
