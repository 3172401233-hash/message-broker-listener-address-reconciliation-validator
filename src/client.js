/**
 * 客户端连接模拟器。
 *
 * 模拟一次真实客户端的连接过程，但不打开任何 socket：
 * 1. 遍历 bootstrap 地址，走客户端 DNS 缓存解析并与 broker 的 bind 对账；
 * 2. 通过 bootstrap 连接拉取 broker metadata（受 metadataMaxAgeMs 缓存约束）；
 * 3. 按客户端可达网络（scope）与双栈偏好选择 advertised 地址；
 * 4. 逐个解析 advertised 并与 bind 对账，得出实际可达地址与错误地址。
 */

import { classifyHost, formatEndpoint, parseEndpoint } from './endpoint.js';
import { DnsCache } from './dns.js';

export const ERROR_CODES = Object.freeze({
  DNS_NXDOMAIN: 'DNS_NXDOMAIN',
  DNS_FAMILY_MISMATCH: 'DNS_FAMILY_MISMATCH',
  DNS_STALE: 'DNS_STALE',
  BIND_NOT_FOUND: 'BIND_NOT_FOUND',
  BIND_AMBIGUOUS: 'BIND_AMBIGUOUS',
  SCOPE_MISMATCH: 'SCOPE_MISMATCH',
  METADATA_STALE: 'METADATA_STALE',
  ADVERTISED_UNREACHABLE: 'ADVERTISED_UNREACHABLE',
  BOOTSTRAP_UNREACHABLE: 'BOOTSTRAP_UNREACHABLE',
  RESTART_PENDING: 'RESTART_PENDING',
});

export class Client {
  /**
 * @param {Object} config
 * @param {string} config.id
 * @param {Array<'internal'|'external'>} config.scopes 客户端可达的网络
 * @param {string[]} config.bootstrap
 * @param {import('./dns.js').DnsRegistry} config.dnsRegistry
 * @param {'v4'|'v6'|'any'} [config.ipPreference]
 * @param {number} [config.metadataMaxAgeMs]
 */
  constructor(config) {
    this.id = config.id;
    this.scopes = config.scopes ?? ['external'];
    this.bootstrap = (config.bootstrap ?? []).map((raw) => parseEndpoint(raw));
    this.ipPreference = config.ipPreference ?? 'any';
    this.metadataMaxAgeMs = config.metadataMaxAgeMs ?? 30_000;
    this.dnsCache = new DnsCache(config.dnsRegistry);
    /** @type {Map<string, {fetchedAtMs: number, snapshot: Object}>} */
    this.metadataCache = new Map();
    /** @type {Object[]} */
    this.attempts = [];
  }

  /**
 * 执行一次完整连接尝试。
 * @param {Map<string, import('./broker.js').Broker>} brokers
 * @param {number} nowMs
 * @returns {Object}
 */
  attempt(brokers, nowMs) {
    const errors = [];
    const bootstrap = this.tryBootstrap(brokers, nowMs, errors);

    const result = {
      clientId: this.id,
      atMs: nowMs,
      reachable: false,
      bootstrap: {
        ok: bootstrap !== null,
        used: bootstrap ? bootstrap.socket : null,
        brokerId: bootstrap ? bootstrap.broker.id : null,
        attempts: this.bootstrapAttempts,
      },
      metadata: null,
      advertised: { entries: [], reachableEndpoints: [], unreachableEndpoints: [] },
      effectiveReachable: [],
      errors,
    };

    if (!bootstrap) {
      errors.push({
        code: ERROR_CODES.BOOTSTRAP_UNREACHABLE,
        stage: 'bootstrap',
        message: '所有 bootstrap 地址均不可达，无法拉取 metadata',
        details: { attempted: this.bootstrap.map(formatEndpoint) },
      });
      this.attempts.push(result);
      return result;
    }

    const broker = bootstrap.broker;
    const metadata = this.obtainMetadata(broker, nowMs, errors);
    result.metadata = metadata;

    if (broker.hasPendingChanges) {
      errors.push({
        code: ERROR_CODES.RESTART_PENDING,
        stage: 'broker',
        message: `broker ${broker.id} 存在待重启生效的 listener 配置，当前 metadata 仍是旧地址`,
        details: { brokerId: broker.id },
      });
    }

    this.evaluateAdvertised(brokers, broker, metadata, nowMs, result, errors);
    result.reachable = result.advertised.reachableEndpoints.length > 0;
    this.attempts.push(result);
    return result;
  }

  /**
 * @param {Map<string, import('./broker.js').Broker>} brokers
 * @param {number} nowMs
 * @param {Object[]} errors
 * @returns {{broker: import('./broker.js').Broker, socket: string}|null}
 */
  tryBootstrap(brokers, nowMs, errors) {
    this.bootstrapAttempts = [];
    for (const endpoint of this.bootstrap) {
      for (const scope of this.scopes) {
        const outcome = this.connectTo(brokers, endpoint, scope, nowMs, 'bootstrap', errors);
        this.bootstrapAttempts.push({
          endpoint: formatEndpoint(endpoint),
          scope,
          ok: outcome.ok,
          socket: outcome.socket ?? null,
          listenerId: outcome.listener?.id ?? null,
          error: outcome.primaryError ?? null,
        });
        if (outcome.ok) {
          return { broker: outcome.broker, socket: outcome.socket };
        }
      }
    }
    return null;
  }

  /**
 * 解析一个逻辑 endpoint 并与所有 broker 的 active bind 对账。
 * @param {Map<string, import('./broker.js').Broker>} brokers
 * @param {import('./endpoint.js').Endpoint} endpoint
 * @param {'internal'|'external'} scope
 * @param {number} nowMs
 * @param {'bootstrap'|'advertised'} stage
 * @param {Object[]} errors
 * @returns {Object}
 */
  connectTo(brokers, endpoint, scope, nowMs, stage, errors) {
    const family = this.ipPreference === 'v6' ? 'ipv6' : this.ipPreference === 'v4' ? 'ipv4' : 'any';
    const lookup = this.dnsCache.lookup(endpoint.host, nowMs, family);

    if (lookup.nxdomain) {
      const error = {
        code: ERROR_CODES.DNS_NXDOMAIN,
        stage,
        message: `DNS 中不存在主机名 ${endpoint.host}`,
        endpoint: formatEndpoint(endpoint),
        details: { scope, cached: false },
      };
      errors.push(error);
      return { ok: false, primaryError: error };
    }
    if (lookup.records.length === 0) {
      const error = {
        code: ERROR_CODES.DNS_FAMILY_MISMATCH,
        stage,
        message: `主机名 ${endpoint.host} 没有符合客户端地址族偏好(${this.ipPreference})的记录`,
        endpoint: formatEndpoint(endpoint),
        details: { scope, preference: this.ipPreference },
      };
      errors.push(error);
      return { ok: false, primaryError: error };
    }

    const records = orderRecords(lookup.records, this.ipPreference);
    const bindFailures = [];
    for (const record of records) {
      const target = parseEndpoint(
        classifyHost(record.ip) === 'ipv6'
          ? `[${record.ip}]:${endpoint.port}`
          : `${record.ip}:${endpoint.port}`,
      );
      const match = this.matchBind(brokers, target, scope, stage, endpoint, errors);
      if (match.ok) {
        return {
          ok: true,
          broker: match.broker,
          listener: match.listener,
          socket: formatEndpoint(target),
          cached: lookup.cached,
        };
      }
      bindFailures.push({ socket: formatEndpoint(target), error: match.error });
    }

    const staleIps = endpoint.kind === 'dns' ? this.dnsCache.staleIps(endpoint.host, nowMs) : [];
    let primaryError = bindFailures[0]?.error;
    if (staleIps.length > 0) {
      primaryError = {
        code: ERROR_CODES.DNS_STALE,
        stage,
        message: `客户端 DNS 缓存仍持有已下线的旧地址 ${staleIps.join(', ')}（TTL 未到期）`,
        endpoint: formatEndpoint(endpoint),
        details: {
          scope,
          cached: true,
          staleIps,
          socket: bindFailures[0]?.socket ?? null,
          underlying: bindFailures.map((failure) => failure.error),
        },
      };
      errors.push(primaryError);
    }
    return { ok: false, primaryError };
  }

  /**
 * @param {Map<string, import('./broker.js').Broker>} brokers
 * @param {import('./endpoint.js').Endpoint} target
 * @param {'internal'|'external'} scope
 * @param {'bootstrap'|'advertised'} stage
 * @param {import('./endpoint.js').Endpoint} logical
 * @param {Object[]} errors
 * @returns {Object}
 */
  matchBind(brokers, target, scope, stage, logical, errors) {
    let ambiguous = [];
    for (const broker of brokers.values()) {
      const found = broker.findBind(target, scope);
      if (found.ambiguous.length > 0) {
        ambiguous.push({ broker, listeners: found.ambiguous });
      } else if (found.listener) {
        return { ok: true, broker, listener: found.listener };
      }
    }

    if (ambiguous.length > 0) {
      const error = {
        code: ERROR_CODES.BIND_AMBIGUOUS,
        stage,
        message: `地址 ${formatEndpoint(target)} 同时被多个同 scope listener 接收，连接去向不确定`,
        endpoint: formatEndpoint(logical),
        details: {
          socket: formatEndpoint(target),
          scope,
          listeners: ambiguous.flatMap((item) =>
            item.listeners.map((listener) => `${item.broker.id}/${listener.id}`)),
        },
      };
      errors.push(error);
      return { ok: false, error };
    }

    const error = {
      code: ERROR_CODES.BIND_NOT_FOUND,
      stage,
      message: `没有 active listener 在 ${formatEndpoint(target)}（${scope} 网络）上监听`,
      endpoint: formatEndpoint(logical),
      details: { socket: formatEndpoint(target), scope },
    };
    errors.push(error);
    return { ok: false, error };
  }

  /**
 * metadata 在 maxAge 内直接用缓存（模拟真实客户端的 metadata 缓存行为），
 * 过期后才向 broker 重新拉取。
 * @param {import('./broker.js').Broker} broker
 * @param {number} nowMs
 * @param {Object[]} errors
 * @returns {{source: 'cache'|'refresh', epoch: number, ageMs: number|null, stale: boolean, snapshot: Object}}
 */
  obtainMetadata(broker, nowMs, errors) {
    const cached = this.metadataCache.get(broker.id);
    if (cached && nowMs - cached.fetchedAtMs <= this.metadataMaxAgeMs) {
      const epochMismatch = cached.snapshot.epoch !== broker.epoch;
      return {
        source: 'cache',
        epoch: cached.snapshot.epoch,
        ageMs: nowMs - cached.fetchedAtMs,
        stale: epochMismatch,
        snapshot: cached.snapshot,
      };
    }
    const snapshot = broker.metadata();
    this.metadataCache.set(broker.id, { fetchedAtMs: nowMs, snapshot });
    return {
      source: 'refresh',
      epoch: snapshot.epoch,
      ageMs: 0,
      stale: false,
      snapshot,
    };
  }

  /**
 * @param {import('./broker.js').Broker} broker
 * @param {Object} metadata
 * @param {number} nowMs
 * @param {Object} result
 * @param {Object[]} errors
 */
  evaluateAdvertised(brokers, broker, metadata, nowMs, result, errors) {
    const entries = metadata.snapshot.listeners.filter((entry) => this.scopes.includes(entry.scope));
    if (entries.length === 0) {
      const error = {
        code: ERROR_CODES.SCOPE_MISMATCH,
        stage: 'metadata',
        message: `metadata 中没有客户端可达 scope(${this.scopes.join('/')})的 listener`,
        details: {
          brokerId: broker.id,
          advertisedScopes: metadata.snapshot.listeners.map((entry) => entry.scope),
        },
      };
      errors.push(error);
      return;
    }

    for (const entry of entries) {
      const logical = parseEndpoint(entry.endpoint);
      const entryErrors = [];
      const outcome = this.connectTo(brokers, logical, entry.scope, nowMs, 'advertised', entryErrors);
      const reachable = Boolean(outcome.ok);
      const row = {
        endpoint: entry.endpoint,
        scope: entry.scope,
        listenerId: entry.listenerId,
        reachable,
        socket: outcome.socket ?? null,
        errors: entryErrors,
      };
      result.advertised.entries.push(row);
      if (reachable) {
        result.advertised.reachableEndpoints.push(entry.endpoint);
        result.effectiveReachable.push({
          advertised: entry.endpoint,
          socket: outcome.socket,
          brokerId: broker.id,
          listenerId: outcome.listener.id,
          cachedDns: Boolean(outcome.cached),
        });
      } else {
        result.advertised.unreachableEndpoints.push(entry.endpoint);
        errors.push(...entryErrors);
      }
    }

    if (result.advertised.reachableEndpoints.length === 0) {
      const hasStaleMetadata = metadata.source === 'cache' && metadata.stale;
      const code = hasStaleMetadata
        ? ERROR_CODES.METADATA_STALE
        : ERROR_CODES.ADVERTISED_UNREACHABLE;
      errors.push({
        code,
        stage: 'metadata',
        message: hasStaleMetadata
          ? `缓存的 metadata(epoch ${metadata.epoch}) 已过期，broker 当前 epoch 为 ${broker.epoch}`
          : 'metadata 中的 advertised 地址全部不可达',
        details: {
          brokerId: broker.id,
          metadataSource: metadata.source,
          cachedEpoch: metadata.epoch,
          currentEpoch: broker.epoch,
          advertised: entries.map((entry) => entry.endpoint),
        },
      });
    }
  }
}

/**
 * any 模式下按客户端偏好排序记录；指定 v4/v6 时记录已在 lookup 阶段过滤。
 * @param {Array<{ip: string, ttlMs: number}>} records
 * @param {'v4'|'v6'|'any'} preference
 * @returns {Array<{ip: string, ttlMs: number}>}
 */
function orderRecords(records, preference) {
  if (preference !== 'any') {
    return records.slice();
  }
  return records
    .slice()
    .sort((a, b) => (classifyHost(a.ip) === classifyHost(b.ip) ? 0 : classifyHost(a.ip) === 'ipv6' ? -1 : 1));
}
