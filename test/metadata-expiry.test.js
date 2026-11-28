import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { runScenario } from '../src/scenario.js';
import { ERROR_CODES } from '../src/client.js';

const BASE = {
  brokers: [
    {
      id: 'broker-1',
      listeners: [
        { id: 'ext', scope: 'external', bind: '0.0.0.0:9092', advertised: 'old.example.com:9092' },
        { id: 'mgmt', scope: 'external', reusable: true, bootstrapOnly: true, bind: '0.0.0.0:9100', advertised: 'mgmt.example.com:9100' },
      ],
    },
  ],
  dns: [
    { host: 'old.example.com', atMs: 0, records: [{ ip: '10.0.0.10', ttlMs: 60_000 }] },
    { host: 'new.example.com', atMs: 9_000, records: [{ ip: '10.0.0.20', ttlMs: 60_000 }] },
    { host: 'mgmt.example.com', atMs: 0, records: [{ ip: '10.0.0.1', ttlMs: 60_000 }] },
  ],
};

describe('metadata 过期与 epoch 失效', () => {
  it('metadataMaxAge 内使用缓存，迁移后旧 advertised 不可达并标记 METADATA_STALE', () => {
    const report = runScenario({
      ...BASE,
      clients: [
        {
          id: 'app',
          scopes: ['external'],
          bootstrap: ['mgmt.example.com:9100'],
          metadataMaxAgeMs: 30_000,
        },
      ],
      events: [
        { type: 'client_attempt', atMs: 1_000, clientId: 'app' },
        {
          type: 'listener_migration',
          atMs: 5_000,
          brokerId: 'broker-1',
          restartRequired: false,
          changes: [
            { listenerId: 'ext', bind: '0.0.0.0:9094', advertised: 'new.example.com:9094' },
          ],
        },
        { type: 'client_attempt', atMs: 6_000, clientId: 'app' },
      ],
    });

    const attempts = report.timeline.filter((event) => event.type === 'client_attempt');
    assert.equal(attempts[0].reachable, true);
    assert.equal(attempts[1].reachable, false);
    assert.ok(attempts[1].errorCodes.includes(ERROR_CODES.METADATA_STALE));

    const staleRow = report.errorAddresses.find(
      (row) => row.code === ERROR_CODES.BIND_NOT_FOUND && row.endpoint === 'old.example.com:9092',
    );
    assert.equal(staleRow.socket, '10.0.0.10:9092');
    assert.deepEqual(report.unreachableClients, ['app']);

    const repair = report.repairPlan.map((step) => step.phase);
    assert.ok(repair.includes('fix-advertised'));
  });

  it('metadataMaxAge 到期后重新拉取，客户端改走新 advertised 地址', () => {
    const report = runScenario({
      ...BASE,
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
          atMs: 5_000,
          brokerId: 'broker-1',
          restartRequired: false,
          changes: [
            { listenerId: 'ext', bind: '0.0.0.0:9094', advertised: 'new.example.com:9094' },
          ],
        },
        { type: 'client_attempt', atMs: 12_000, clientId: 'app' },
      ],
    });

    const attempts = report.timeline.filter((event) => event.type === 'client_attempt');
    assert.equal(attempts[0].reachable, true);
    assert.equal(attempts[1].reachable, true);

    const finalState = report.clients[0];
    assert.equal(finalState.effectiveReachable[0].advertised, 'new.example.com:9094');
    assert.equal(finalState.effectiveReachable[0].socket, '10.0.0.20:9094');
    assert.deepEqual(report.unreachableClients, []);
  });

  it('broker 重启递增 epoch 并应用 pending 配置，重启后首次尝试拉到新 metadata', () => {
    const report = runScenario({
      ...BASE,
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
          atMs: 5_000,
          brokerId: 'broker-1',
          restartRequired: true,
          changes: [
            { listenerId: 'ext', bind: '0.0.0.0:9094', advertised: 'new.example.com:9094' },
          ],
        },
        { type: 'broker_restart', atMs: 10_000, brokerId: 'broker-1' },
        { type: 'client_attempt', atMs: 11_000, clientId: 'app' },
      ],
    });

    const attempts = report.timeline.filter((event) => event.type === 'client_attempt');
    assert.equal(attempts[0].reachable, true);
    assert.equal(attempts[1].reachable, true);
    assert.equal(report.finalMetadata['broker-1'].epoch, 1);

    const restart = report.timeline.find((event) => event.type === 'broker_restart');
    assert.equal(restart.appliedPending, true);

    const finalState = report.clients[0];
    assert.equal(finalState.effectiveReachable[0].advertised, 'new.example.com:9094');
  });
});
