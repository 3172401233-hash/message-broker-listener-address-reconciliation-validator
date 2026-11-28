/**
 * 场景编排：按模拟时钟顺序应用 DNS 发布、listener 迁移、broker 重启与
 * 客户端连接事件，并汇总错误地址、不可达客户端和修复顺序。
 *
 * 全程纯内存模拟，不连接任何 broker，也不发起真实 DNS 查询。
 */

import { Broker } from './broker.js';
import { Client } from './client.js';
import { DnsRegistry } from './dns.js';
import { buildRepairPlan } from './repair.js';

const EVENT_TYPE_ORDER = Object.freeze({
  dns_publish: 0,
  listener_migration: 1,
  broker_restart: 2,
  client_attempt: 3,
});

/**
 * @typedef {Object} ScenarioInput
 * @property {Array<Object>} brokers
 * @property {Array<Object>} clients
 * @property {Array<Object>} dns 初始 DNS 记录 [{host, atMs?, records}]
 * @property {Array<Object>} events
 */

/**
 * 执行完整场景。
 * @param {ScenarioInput} input
 * @returns {Object}
 */
export function runScenario(input) {
  const dnsRegistry = new DnsRegistry();
  const brokers = new Map();
  const clients = new Map();

  for (const brokerConfig of input.brokers ?? []) {
    brokers.set(brokerConfig.id, new Broker(brokerConfig));
  }
  for (const dnsConfig of input.dns ?? []) {
    dnsRegistry.publish(dnsConfig.host, dnsConfig.records, dnsConfig.atMs ?? 0);
  }
  for (const clientConfig of input.clients ?? []) {
    clients.set(clientConfig.id, new Client({ ...clientConfig, dnsRegistry }));
  }

  const events = (input.events ?? []).slice().sort(compareEvents);
  const timeline = [];
  const explicitAttempts = new Set();
  let clock = 0;

  for (const event of events) {
    clock = Math.max(clock, event.atMs);
    timeline.push(applyEvent(event, brokers, dnsRegistry, clients, explicitAttempts));
  }

  // 未在事件中显式尝试的客户端，在时间线末尾统一评估一次。
  for (const [clientId, client] of clients) {
    if (!explicitAttempts.has(clientId)) {
      const attempt = client.attempt(brokers, clock);
      timeline.push({ type: 'client_attempt', atMs: clock, clientId, implicit: true, reachable: attempt.reachable });
    }
  }

  return summarize(clients, brokers, timeline);
}

/**
 * @param {Object} a
 * @param {Object} b
 * @returns {number}
 */
function compareEvents(a, b) {
  if (a.atMs !== b.atMs) {
    return a.atMs - b.atMs;
  }
  const typeDiff = (EVENT_TYPE_ORDER[a.type] ?? 99) - (EVENT_TYPE_ORDER[b.type] ?? 99);
  if (typeDiff !== 0) {
    return typeDiff;
  }
  return JSON.stringify(a).localeCompare(JSON.stringify(b));
}

/**
 * @param {Object} event
 * @param {Map<string, Broker>} brokers
 * @param {DnsRegistry} dnsRegistry
 * @param {Map<string, Client>} clients
 * @param {Set<string>} explicitAttempts
 * @returns {Object}
 */
function applyEvent(event, brokers, dnsRegistry, clients, explicitAttempts) {
  switch (event.type) {
    case 'dns_publish':
      dnsRegistry.publish(event.host, event.records, event.atMs);
      return { type: event.type, atMs: event.atMs, host: event.host };

    case 'listener_migration': {
      const broker = requireBroker(brokers, event.brokerId);
      broker.applyMigration(event, event.atMs);
      return {
        type: event.type,
        atMs: event.atMs,
        brokerId: broker.id,
        restartRequired: Boolean(event.restartRequired),
        epoch: broker.epoch,
        hasPendingChanges: broker.hasPendingChanges,
      };
    }

    case 'broker_restart': {
      const broker = requireBroker(brokers, event.brokerId);
      const applied = broker.restart();
      return {
        type: event.type,
        atMs: event.atMs,
        brokerId: broker.id,
        appliedPending: applied,
        epoch: broker.epoch,
      };
    }

    case 'client_attempt': {
      const client = requireClient(clients, event.clientId);
      const attempt = client.attempt(brokers, event.atMs);
      explicitAttempts.add(client.id);
      return {
        type: event.type,
        atMs: event.atMs,
        clientId: client.id,
        reachable: attempt.reachable,
        errorCodes: [...new Set(attempt.errors.map((error) => error.code))],
      };
    }

    default:
      throw new Error(`未知事件类型: ${event.type}`);
  }
}

/**
 * @param {Map<string, Broker>} brokers
 * @param {string} id
 * @returns {Broker}
 */
function requireBroker(brokers, id) {
  const broker = brokers.get(id);
  if (!broker) {
    throw new Error(`场景引用了未定义的 broker: ${id}`);
  }
  return broker;
}

/**
 * @param {Map<string, Client>} clients
 * @param {string} id
 * @returns {Client}
 */
function requireClient(clients, id) {
  const client = clients.get(id);
  if (!client) {
    throw new Error(`场景引用了未定义的 client: ${id}`);
  }
  return client;
}

/**
 * @param {Map<string, Client>} clients
 * @param {Map<string, Broker>} brokers
 * @param {Object[]} timeline
 * @returns {Object}
 */
function summarize(clients, brokers, timeline) {
  const allAttempts = [];
  const clientSummaries = [];

  for (const client of clients.values()) {
    allAttempts.push(...client.attempts);
    const last = client.attempts[client.attempts.length - 1] ?? null;
    clientSummaries.push({
      clientId: client.id,
      reachable: Boolean(last?.reachable),
      lastAttemptAtMs: last?.atMs ?? null,
      effectiveReachable: last?.effectiveReachable ?? [],
      unreachableAdvertised: last?.advertised.unreachableEndpoints ?? [],
      attemptCount: client.attempts.length,
    });
  }

  const errorAddresses = collectErrorAddresses(allAttempts);

  return {
    timeline,
    finalMetadata: Object.fromEntries(
      [...brokers.values()].map((broker) => [broker.id, broker.metadata()]),
    ),
    finalBinds: Object.fromEntries(
      [...brokers.values()].map((broker) => [broker.id, broker.describeBinds()]),
    ),
    clients: clientSummaries,
    unreachableClients: clientSummaries
      .filter((summary) => !summary.reachable)
      .map((summary) => summary.clientId),
    errorAddresses,
    repairPlan: buildRepairPlan(allAttempts),
  };
}

/**
 * 把错误扁平化为“错误地址”清单，展开 DNS_STALE 的底层 socket 错误。
 * @param {Object[]} attempts
 * @returns {Object[]}
 */
function collectErrorAddresses(attempts) {
  const rows = [];
  for (const attempt of attempts) {
    for (const error of attempt.errors) {
      if (!error.endpoint && !error.details?.brokerId) {
        continue;
      }
      rows.push({
        clientId: attempt.clientId,
        atMs: attempt.atMs,
        stage: error.stage,
        code: error.code,
        endpoint: error.endpoint ?? null,
        socket: error.details?.socket ?? null,
        scope: error.details?.scope ?? null,
        staleIps: error.details?.staleIps ?? [],
        message: error.message,
      });
      for (const underlying of error.details?.underlying ?? []) {
        rows.push({
          clientId: attempt.clientId,
          atMs: attempt.atMs,
          stage: error.stage,
          code: underlying.code,
          endpoint: error.endpoint ?? null,
          socket: underlying.details?.socket ?? null,
          scope: underlying.details?.scope ?? null,
          staleIps: [],
          message: underlying.message,
        });
      }
    }
  }
  return rows;
}
