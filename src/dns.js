/**
 * 模拟 DNS：权威注册表（迁移时切换记录）+ 客户端缓存（TTL 语义）。
 *
 * 这里完全是内存数据结构，不会调用 dns.lookup / getaddrinfo，也不会发起
 * 任何网络请求。时间由调用方以模拟时钟（毫秒）显式传入。
 */

import { classifyHost } from './endpoint.js';

/**
 * @typedef {Object} DnsRecord
 * @property {string} ip        字面量 IP（IPv4 / IPv6）
 * @property {number} ttlMs     该记录的 TTL（毫秒）
 */

/**
 * @typedef {Object} DnsVersion
 * @property {number} sinceMs
 * @property {DnsRecord[]} records
 */

export class DnsRegistry {
  constructor() {
    /** @type {Map<string, DnsVersion[]>} */
    this.hosts = new Map();
  }

  /**
 * 写入某个主机在 nowMs 时刻生效的新记录版本（模拟迁移切换 DNS）。
 * @param {string} host
 * @param {Array<{ip: string, ttlMs: number}>} records
 * @param {number} nowMs
 * @returns {void}
 */
  publish(host, records, nowMs) {
    if (classifyHost(host) !== 'dns') {
      throw new Error(`只能为 DNS 名称发布记录: ${host}`);
    }
    const normalized = records.map((record) => {
      if (!record || classifyHost(record.ip) === 'dns') {
        throw new Error(`DNS 记录必须是字面量 IP: ${JSON.stringify(record)}`);
      }
      if (!Number.isInteger(record.ttlMs) || record.ttlMs <= 0) {
        throw new Error(`DNS 记录 TTL 必须为正整数毫秒: ${host}`);
      }
      return { ip: record.ip, ttlMs: record.ttlMs };
    });
    const versions = this.hosts.get(host) ?? [];
    const last = versions[versions.length - 1];
    if (last && nowMs < last.sinceMs) {
      throw new Error(`DNS 发布时间不能早于上一版本: ${host}`);
    }
    versions.push({ sinceMs: nowMs, records: normalized });
    this.hosts.set(host, versions);
  }

  /**
 * 权威侧在 nowMs 时刻应返回的记录；无任何版本返回 null（模拟 NXDOMAIN）。
 * @param {string} host
 * @param {number} nowMs
 * @returns {DnsRecord[]|null}
 */
  resolve(host, nowMs) {
    const versions = this.hosts.get(host);
    if (!versions || versions.length === 0) {
      return null;
    }
    let current = versions[0];
    for (const version of versions) {
      if (version.sinceMs <= nowMs) {
        current = version;
      } else {
        break;
      }
    }
    return current.records;
  }

  /**
 * 返回权威记录的发布时间，用于判断客户端缓存里的 IP 是否已经过期。
 * @param {string} host
 * @returns {number|null}
 */
  lastPublishedAt(host) {
    const versions = this.hosts.get(host);
    if (!versions || versions.length === 0) {
      return null;
    }
    return versions[versions.length - 1].sinceMs;
  }
}

/**
 * 客户端解析器缓存：按 TTL 缓存权威应答，过期后重新查询。
 */
export class DnsCache {
  /**
 * @param {DnsRegistry} registry
 */
  constructor(registry) {
    this.registry = registry;
    /** @type {Map<string, {fetchedAtMs: number, expiresAtMs: number, records: DnsRecord[]}>} */
    this.entries = new Map();
  }

  /**
 * 解析主机名。字面量 IP 直接返回单元素列表，不走缓存。
 * @param {string} host
 * @param {number} nowMs
 * @param {'ipv4'|'ipv6'|'any'} [family]
 * @returns {{records: DnsRecord[], cached: boolean, nxdomain: boolean}}
 */
  lookup(host, nowMs, family = 'any') {
    const kind = classifyHost(host);
    if (kind !== 'dns') {
      return {
        records: filterByFamily([{ ip: host, ttlMs: 0 }], family),
        cached: false,
        nxdomain: false,
      };
    }

    const cached = this.entries.get(host);
    if (cached && cached.expiresAtMs > nowMs) {
      return {
        records: filterByFamily(cached.records, family),
        cached: true,
        nxdomain: false,
      };
    }

    const authoritative = this.registry.resolve(host, nowMs);
    if (authoritative === null) {
      this.entries.delete(host);
      return { records: [], cached: false, nxdomain: true };
    }
    const minTtl = Math.min(...authoritative.map((record) => record.ttlMs));
    this.entries.set(host, {
      fetchedAtMs: nowMs,
      expiresAtMs: nowMs + minTtl,
      records: authoritative,
    });
    return {
      records: filterByFamily(authoritative, family),
      cached: false,
      nxdomain: false,
    };
  }

  /**
 * 缓存中是否还保留已被权威侧淘汰的旧 IP（用于输出 stale 诊断信息）。
 * @param {string} host
 * @param {number} nowMs
 * @returns {string[]}
 */
  staleIps(host, nowMs) {
    const cached = this.entries.get(host);
    if (!cached || cached.expiresAtMs <= nowMs) {
      return [];
    }
    const current = this.registry.resolve(host, nowMs) ?? [];
    const currentIps = new Set(current.map((record) => record.ip));
    return cached.records
      .map((record) => record.ip)
      .filter((ip) => !currentIps.has(ip));
  }
}

/**
 * @param {DnsRecord[]} records
 * @param {'ipv4'|'ipv6'|'any'} family
 * @returns {DnsRecord[]}
 */
function filterByFamily(records, family) {
  if (family === 'any') {
    return records.slice();
  }
  const wanted = family === 'ipv4' ? 'ipv4' : 'ipv6';
  return records.filter((record) => classifyHost(record.ip) === wanted);
}
