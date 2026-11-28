import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { DnsCache, DnsRegistry } from '../src/dns.js';
import { classifyHost, formatEndpoint, parseEndpoint, sameEndpoint } from '../src/endpoint.js';

describe('endpoint 解析', () => {
  it('支持 IPv4、IPv6 字面量与 DNS 名称分类', () => {
    assert.equal(classifyHost('10.0.0.1'), 'ipv4');
    assert.equal(classifyHost('2001:db8::1'), 'ipv6');
    assert.equal(classifyHost('kafka.example.com'), 'dns');

    assert.deepEqual(parseEndpoint('[2001:db8::1]:9092'), {
      host: '2001:db8::1',
      port: 9092,
      kind: 'ipv6',
    });
    assert.equal(formatEndpoint(parseEndpoint('[2001:db8::1]:9092')), '[2001:db8::1]:9092');
    assert.equal(sameEndpoint('10.0.0.1:9092', '10.0.0.1:9092'), true);
  });

  it('非法输入抛出明确错误', () => {
    assert.throws(() => parseEndpoint('10.0.0.1'), /端口/);
    assert.throws(() => parseEndpoint('[::1]:99999'), /端口/);
    assert.throws(() => parseEndpoint('[::1:9092'), /IPv6/);
  });
});

describe('DnsRegistry / DnsCache TTL 语义', () => {
  it('缓存 TTL 内返回旧记录，过期后查询权威新版本', () => {
    const registry = new DnsRegistry();
    registry.publish('kafka.example.com', [{ ip: '10.0.0.10', ttlMs: 10_000 }], 0);
    const cache = new DnsCache(registry);

    const first = cache.lookup('kafka.example.com', 1_000);
    assert.equal(first.cached, false);
    assert.deepEqual(first.records.map((record) => record.ip), ['10.0.0.10']);

    registry.publish('kafka.example.com', [{ ip: '10.0.0.20', ttlMs: 5_000 }], 5_000);

    const withinTtl = cache.lookup('kafka.example.com', 9_000);
    assert.equal(withinTtl.cached, true);
    assert.deepEqual(withinTtl.records.map((record) => record.ip), ['10.0.0.10']);
    assert.deepEqual(cache.staleIps('kafka.example.com', 9_000), ['10.0.0.10']);

    const afterTtl = cache.lookup('kafka.example.com', 11_001);
    assert.equal(afterTtl.cached, false);
    assert.deepEqual(afterTtl.records.map((record) => record.ip), ['10.0.0.20']);
    assert.deepEqual(cache.staleIps('kafka.example.com', 11_001), []);
  });

  it('NXDOMAIN 与地址族过滤', () => {
    const registry = new DnsRegistry();
    registry.publish('v6.example.com', [{ ip: '2001:db8::1', ttlMs: 1_000 }], 0);
    const cache = new DnsCache(registry);

    assert.equal(cache.lookup('missing.example.com', 0).nxdomain, true);
    assert.deepEqual(cache.lookup('v6.example.com', 0, 'ipv4').records, []);
    assert.deepEqual(cache.lookup('v6.example.com', 0, 'ipv6').records.map((r) => r.ip), ['2001:db8::1']);
  });
});
