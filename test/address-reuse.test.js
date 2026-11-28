import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { Broker } from '../src/broker.js';
import { runScenario } from '../src/scenario.js';
import { ERROR_CODES } from '../src/client.js';

describe('地址复用：internal/external listener 与冲突检测', () => {
  it('未声明 reusable 的同 bind 复用在构造时直接报错', () => {
    assert.throws(
      () =>
        new Broker({
          id: 'broker-1',
          listeners: [
            { id: 'ext', scope: 'external', bind: '0.0.0.0:9092', advertised: 'kafka.example.com:9092' },
            { id: 'int', scope: 'internal', bind: '0.0.0.0:9092', advertised: 'kafka.internal:9092' },
          ],
        }),
      /reusable/,
    );
  });

  it('同 scope 同 bind 即使声明 reusable 也视为冲突', () => {
    assert.throws(
      () =>
        new Broker({
          id: 'broker-1',
          listeners: [
            { id: 'ext-a', scope: 'external', reusable: true, bind: '0.0.0.0:9092', advertised: 'a.example.com:9092' },
            { id: 'ext-b', scope: 'external', reusable: true, bind: '0.0.0.0:9092', advertised: 'b.example.com:9092' },
          ],
        }),
      /reusable/,
    );
  });

  it('跨 scope 显式 reusable 复用通配 bind，按客户端 scope 精确路由', () => {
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
        { id: 'ext-app', scopes: ['external'], bootstrap: ['kafka.example.com:9092'] },
        { id: 'int-app', scopes: ['internal'], bootstrap: ['kafka.internal:9092'] },
      ],
      events: [],
    });

    assert.deepEqual(report.unreachableClients, []);
    const ext = report.clients.find((client) => client.clientId === 'ext-app');
    const internal = report.clients.find((client) => client.clientId === 'int-app');
    assert.equal(ext.effectiveReachable[0].listenerId, 'ext');
    assert.equal(internal.effectiveReachable[0].listenerId, 'int');
    assert.equal(ext.effectiveReachable[0].socket, '10.0.0.10:9092');
    assert.equal(internal.effectiveReachable[0].socket, '172.16.0.10:9092');
  });

  it('迁移后两个 listener 意外落到同一 bind 时在迁移点抛出配置错误', () => {
    assert.throws(() =>
      runScenario({
        brokers: [
          {
            id: 'broker-1',
            listeners: [
              { id: 'ext', scope: 'external', reusable: true, bind: '0.0.0.0:9092', advertised: 'kafka.example.com:9092' },
              { id: 'int', scope: 'internal', bind: '0.0.0.0:9093', advertised: 'kafka.internal:9093' },
            ],
          },
        ],
        dns: [
          { host: 'kafka.example.com', atMs: 0, records: [{ ip: '10.0.0.10', ttlMs: 1_000 }] },
          { host: 'kafka.internal', atMs: 0, records: [{ ip: '172.16.0.10', ttlMs: 1_000 }] },
        ],
        clients: [
          { id: 'app', scopes: ['external', 'internal'], bootstrap: ['kafka.example.com:9092'] },
        ],
        events: [
          {
            type: 'listener_migration',
            atMs: 5_000,
            brokerId: 'broker-1',
            restartRequired: false,
            changes: [{ listenerId: 'int', bind: '0.0.0.0:9092' }],
          },
        ],
      }),
    );
  });

  it('NXDOMAIN 与 bind 缺失产生不同错误码，便于区分 DNS 与监听面问题', () => {
    const report = runScenario({
      brokers: [
        {
          id: 'broker-1',
          listeners: [
            { id: 'ext', scope: 'external', bind: '10.0.0.10:9092', advertised: 'kafka.example.com:9092' },
          ],
        },
      ],
      dns: [
        { host: 'kafka.example.com', atMs: 0, records: [{ ip: '10.0.0.10', ttlMs: 1_000 }] },
      ],
      clients: [
        { id: 'nx', scopes: ['external'], bootstrap: ['missing.example.com:9092'] },
        { id: 'dead-bind', scopes: ['external'], bootstrap: ['gone.example.com:9092'] },
      ],
      events: [
        { type: 'client_attempt', atMs: 1_000, clientId: 'nx' },
        {
          type: 'dns_publish',
          atMs: 2_000,
          host: 'gone.example.com',
          records: [{ ip: '10.0.0.99', ttlMs: 1_000 }],
        },
        { type: 'client_attempt', atMs: 3_000, clientId: 'dead-bind' },
      ],
    });

    const nx = report.timeline.find((event) => event.clientId === 'nx');
    assert.ok(nx.errorCodes.includes(ERROR_CODES.DNS_NXDOMAIN));

    const dead = report.timeline.find((event) => event.clientId === 'dead-bind');
    assert.equal(dead.reachable, false);
    assert.ok(dead.errorCodes.includes(ERROR_CODES.BIND_NOT_FOUND));
  });
});
