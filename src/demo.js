/**
 * 内置演示场景：external listener 从旧地址迁移到新地址。
 *
 * 覆盖：立即生效迁移、restartRequired 迁移、broker 重启、DNS TTL 缓存、
 * metadata 缓存、internal/external scope 与不可达客户端。所有数据均为
 * 模拟值，不涉及真实 broker 或真实 DNS。
 */
export function demoScenario() {
  return {
    brokers: [
      {
        id: 'broker-1',
        listeners: [
          {
            id: 'ext',
            scope: 'external',
            bind: '10.0.0.10:9092',
            advertised: 'kafka.example.com:9092',
          },
          {
            id: 'int',
            scope: 'internal',
            bind: '172.16.0.10:9093',
            advertised: 'kafka.internal:9093',
          },
          {
            id: 'mgmt',
            scope: 'external',
            reusable: true,
            bootstrapOnly: true,
            bind: '10.0.0.1:9100',
            advertised: 'mgmt.example.com:9100',
          },
        ],
      },
    ],
    dns: [
      { host: 'kafka.example.com', atMs: 0, records: [{ ip: '10.0.0.10', ttlMs: 120_000 }] },
      { host: 'kafka.internal', atMs: 0, records: [{ ip: '172.16.0.10', ttlMs: 60_000 }] },
      { host: 'mgmt.example.com', atMs: 0, records: [{ ip: '10.0.0.1', ttlMs: 120_000 }] },
      { host: 'kafka-new.example.com', atMs: 9_000, records: [{ ip: '10.0.0.20', ttlMs: 10_000 }] },
    ],
    clients: [
      {
        id: 'app-external',
        scopes: ['external'],
        bootstrap: ['mgmt.example.com:9100'],
        ipPreference: 'v4',
        metadataMaxAgeMs: 5_000,
      },
      {
        id: 'app-internal',
        scopes: ['internal'],
        bootstrap: ['kafka.internal:9093'],
        ipPreference: 'v4',
        metadataMaxAgeMs: 5_000,
      },
      {
        id: 'app-stale-dns',
        scopes: ['external'],
        bootstrap: ['kafka.example.com:9092'],
        ipPreference: 'v4',
      },
    ],
    events: [
      { type: 'client_attempt', atMs: 1_000, clientId: 'app-external' },
      { type: 'client_attempt', atMs: 1_000, clientId: 'app-stale-dns' },
      {
        type: 'dns_publish',
        atMs: 9_000,
        host: 'kafka.example.com',
        records: [{ ip: '10.0.0.20', ttlMs: 10_000 }],
      },
      {
        type: 'listener_migration',
        atMs: 10_000,
        brokerId: 'broker-1',
        restartRequired: false,
        changes: [
          { listenerId: 'ext', bind: '10.0.0.20:9094', advertised: 'kafka-new.example.com:9094' },
        ],
      },
      { type: 'client_attempt', atMs: 12_000, clientId: 'app-external' },
      { type: 'client_attempt', atMs: 12_000, clientId: 'app-stale-dns' },
      {
        type: 'listener_migration',
        atMs: 20_000,
        brokerId: 'broker-1',
        restartRequired: true,
        changes: [
          { listenerId: 'ext', bind: '10.0.0.20:9095', advertised: 'kafka-new.example.com:9095' },
        ],
      },
      { type: 'client_attempt', atMs: 22_000, clientId: 'app-external' },
      { type: 'broker_restart', atMs: 30_000, brokerId: 'broker-1' },
      { type: 'client_attempt', atMs: 32_000, clientId: 'app-external' },
      { type: 'client_attempt', atMs: 45_000, clientId: 'app-internal' },
    ],
  };
}
