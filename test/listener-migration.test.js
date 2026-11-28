import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { runScenario } from '../src/scenario.js';
import { ERROR_CODES } from '../src/client.js';

function codes(report, clientId) {
  return report.timeline
    .filter((event) => event.type === 'client_attempt' && event.clientId === clientId)
    .map((event) => event.errorCodes);
}

const BASE = {
  brokers: [
    {
      id: 'broker-1',
      listeners: [
        { id: 'ext', scope: 'external', bind: '10.0.0.10:9092', advertised: 'kafka.example.com:9092' },
        { id: 'mgmt', scope: 'external', reusable: true, bootstrapOnly: true, bind: '0.0.0.0:9100', advertised: 'mgmt.example.com:9100' },
        { id: 'int', scope: 'internal', bind: '0.0.0.0:9093', advertised: 'kafka.internal:9093' },
      ],
    },
  ],
  dns: [
    { host: 'mgmt.example.com', atMs: 0, records: [{ ip: '10.0.0.1', ttlMs: 120_000 }] },
    { host: 'kafka.internal', atMs: 0, records: [{ ip: '172.16.0.10', ttlMs: 1_000 }] },
  ],
};

describe('listener 迁移：bind / advertised / DNS TTL', () => {
  it('迁移后旧 DNS 缓存返回已下线 IP，TTL 过期后新解析恢复可达', () => {
    const report = runScenario({
      ...BASE,
      dns: [
        ...BASE.dns,
        { host: 'kafka.example.com', atMs: 0, records: [{ ip: '10.0.0.10', ttlMs: 120_000 }] },
      ],
      clients: [
        {
          id: 'app',
          scopes: ['external'],
          bootstrap: ['mgmt.example.com:9100'],
          metadataMaxAgeMs: 5_000,
        },
      ],
      events: [
        { type: 'client_attempt', atMs: 1_000, clientId: 'app' },
        {
          type: 'listener_migration',
          atMs: 10_000,
          brokerId: 'broker-1',
          restartRequired: false,
          changes: [
            { listenerId: 'ext', bind: '10.0.0.20:9094', advertised: 'kafka.example.com:9094' },
          ],
        },
        {
          type: 'dns_publish',
          atMs: 10_000,
          host: 'kafka.example.com',
          records: [{ ip: '10.0.0.20', ttlMs: 5_000 }],
        },
        { type: 'client_attempt', atMs: 12_000, clientId: 'app' },
        { type: 'client_attempt', atMs: 130_000, clientId: 'app' },
      ],
    });

    const observed = codes(report, 'app');
    assert.deepEqual(observed[0], []);
    assert.ok(observed[1].includes(ERROR_CODES.DNS_STALE));
    assert.deepEqual(observed[2], []);

    const finalState = report.clients.find((client) => client.clientId === 'app');
    assert.equal(finalState.reachable, true);
    assert.equal(finalState.effectiveReachable[0].socket, '10.0.0.20:9094');
    assert.equal(finalState.effectiveReachable[0].advertised, 'kafka.example.com:9094');

    const staleError = report.errorAddresses.find((row) => row.code === ERROR_CODES.DNS_STALE);
    assert.deepEqual(staleError.staleIps, ['10.0.0.10']);
    assert.equal(staleError.socket, '10.0.0.10:9094');

    assert.deepEqual(report.unreachableClients, []);
    assert.ok(report.repairPlan.map((step) => step.phase).includes('flush-dns-cache'));
  });

  it('restartRequired 迁移在重启前保留旧 bind/advertised，重启后同时切换', () => {
    const report = runScenario({
      ...BASE,
      dns: [
        ...BASE.dns,
        { host: 'kafka.example.com', atMs: 0, records: [{ ip: '10.0.0.10', ttlMs: 1_000 }] },
        { host: 'kafka-new.example.com', atMs: 9_000, records: [{ ip: '10.0.0.20', ttlMs: 60_000 }] },
      ],
      clients: [
        {
          id: 'app',
          scopes: ['external'],
          bootstrap: ['mgmt.example.com:9100'],
          metadataMaxAgeMs: 2_000,
        },
        {
          id: 'app-int-only',
          scopes: ['internal'],
          bootstrap: ['kafka.internal:9093'],
        },
      ],
      events: [
        { type: 'client_attempt', atMs: 1_000, clientId: 'app' },
        {
          type: 'listener_migration',
          atMs: 5_000,
          brokerId: 'broker-1',
          restartRequired: true,
          changes: [
            { listenerId: 'ext', bind: '10.0.0.20:9094', advertised: 'kafka-new.example.com:9094' },
          ],
        },
        { type: 'client_attempt', atMs: 7_000, clientId: 'app' },
        { type: 'broker_restart', atMs: 10_000, brokerId: 'broker-1' },
        { type: 'client_attempt', atMs: 12_000, clientId: 'app' },
      ],
    });

    const observed = codes(report, 'app');
    assert.deepEqual(observed[0], []);
    assert.ok(observed[1].includes(ERROR_CODES.RESTART_PENDING));
    assert.deepEqual(observed[2], []);

    assert.equal(report.finalMetadata['broker-1'].epoch, 1);
    assert.deepEqual(
      report.finalMetadata['broker-1'].listeners.map((entry) => entry.endpoint).sort(),
      ['kafka-new.example.com:9094', 'kafka.internal:9093'],
    );

    const finalApp = report.clients.find((client) => client.clientId === 'app');
    assert.equal(finalApp.reachable, true);
    assert.equal(finalApp.effectiveReachable[0].socket, '10.0.0.20:9094');

    const intOnly = report.clients.find((client) => client.clientId === 'app-int-only');
    assert.equal(intOnly.reachable, true);

    const restartStep = report.repairPlan.find((step) => step.phase === 'restart-broker');
    assert.ok(restartStep);
    assert.equal(restartStep.target, 'broker:broker-1');
  });
});
