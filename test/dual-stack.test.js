import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { runScenario } from '../src/scenario.js';
import { ERROR_CODES } from '../src/client.js';
import { bindAccepts, parseEndpoint } from '../src/endpoint.js';

describe('双栈：IPv4 / IPv6 与通配 bind', () => {
  it(':: 通配同时接收 IPv6 与 IPv4-mapped 连接，0.0.0.0 只接收 IPv4', () => {
    assert.equal(bindAccepts(parseEndpoint('[::]:9092'), parseEndpoint('10.0.0.1:9092')), true);
    assert.equal(bindAccepts(parseEndpoint('[::]:9092'), parseEndpoint('[2001:db8::1]:9092')), true);
    assert.equal(bindAccepts(parseEndpoint('0.0.0.0:9092'), parseEndpoint('10.0.0.1:9092')), true);
    assert.equal(bindAccepts(parseEndpoint('0.0.0.0:9092'), parseEndpoint('[2001:db8::1]:9092')), false);
    assert.equal(bindAccepts(parseEndpoint('10.0.0.9:9092'), parseEndpoint('10.0.0.1:9092')), false);
  });

  it('双栈客户端优先尝试 IPv6，v6 不可达时回退 IPv4', () => {
    const report = runScenario({
      brokers: [
        {
          id: 'broker-1',
          listeners: [
            { id: 'ext', scope: 'external', bind: '[::]:9092', advertised: 'kafka.example.com:9092' },
          ],
        },
      ],
      dns: [
        {
          host: 'kafka.example.com',
          atMs: 0,
          records: [
            { ip: '10.0.0.10', ttlMs: 30_000 },
            { ip: '2001:db8::10', ttlMs: 30_000 },
          ],
        },
      ],
      clients: [
        { id: 'dual', scopes: ['external'], bootstrap: ['kafka.example.com:9092'], ipPreference: 'any' },
        { id: 'v4-only', scopes: ['external'], bootstrap: ['kafka.example.com:9092'], ipPreference: 'v4' },
      ],
      events: [
        { type: 'client_attempt', atMs: 1_000, clientId: 'dual' },
        { type: 'client_attempt', atMs: 1_000, clientId: 'v4-only' },
      ],
    });

    const dual = report.clients.find((client) => client.clientId === 'dual');
    assert.equal(dual.reachable, true);
    assert.equal(dual.effectiveReachable[0].socket, '[2001:db8::10]:9092');

    const v4Only = report.clients.find((client) => client.clientId === 'v4-only');
    assert.equal(v4Only.reachable, true);
    assert.equal(v4Only.effectiveReachable[0].socket, '10.0.0.10:9092');
  });

  it('仅 IPv6 的 advertised 对 v4-only 客户端报 DNS_FAMILY_MISMATCH', () => {
    const report = runScenario({
      brokers: [
        {
          id: 'broker-1',
          listeners: [
            { id: 'ext', scope: 'external', bind: '[::]:9092', advertised: 'kafka-v6.example.com:9092' },
          ],
        },
      ],
      dns: [
        { host: 'kafka-v6.example.com', atMs: 0, records: [{ ip: '2001:db8::11', ttlMs: 30_000 }] },
      ],
      clients: [
        { id: 'v4-only', scopes: ['external'], bootstrap: ['kafka-v6.example.com:9092'], ipPreference: 'v4' },
      ],
      events: [{ type: 'client_attempt', atMs: 1_000, clientId: 'v4-only' }],
    });

    const attempt = report.timeline.find((event) => event.type === 'client_attempt');
    assert.equal(attempt.reachable, false);
    assert.ok(attempt.errorCodes.includes(ERROR_CODES.DNS_FAMILY_MISMATCH));
    assert.deepEqual(report.unreachableClients, ['v4-only']);
  });

  it('internal/external scope 隔离：外部客户端看不到 internal advertised', () => {
    const report = runScenario({
      brokers: [
        {
          id: 'broker-1',
          listeners: [
            { id: 'ext', scope: 'external', reusable: true, bind: '0.0.0.0:9092', advertised: 'kafka.example.com:9092' },
            { id: 'int', scope: 'internal', reusable: true, bind: '0.0.0.0:9092', advertised: 'kafka.internal:9092' },
          ],
        },
      ],
      dns: [
        { host: 'kafka.example.com', atMs: 0, records: [{ ip: '10.0.0.10', ttlMs: 1_000 }] },
        { host: 'kafka.internal', atMs: 0, records: [{ ip: '172.16.0.10', ttlMs: 1_000 }] },
      ],
      clients: [
        { id: 'external-app', scopes: ['external'], bootstrap: ['kafka.example.com:9092'] },
        { id: 'internal-app', scopes: ['internal'], bootstrap: ['kafka.internal:9092'] },
      ],
      events: [
        { type: 'client_attempt', atMs: 1_000, clientId: 'external-app' },
        { type: 'client_attempt', atMs: 1_000, clientId: 'internal-app' },
      ],
    });

    const external = report.clients.find((client) => client.clientId === 'external-app');
    const internal = report.clients.find((client) => client.clientId === 'internal-app');
    assert.equal(external.reachable, true);
    assert.equal(internal.reachable, true);
    assert.equal(external.effectiveReachable[0].listenerId, 'ext');
    assert.equal(internal.effectiveReachable[0].listenerId, 'int');
  });
});
