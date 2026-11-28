/**
 * Broker / Listener 状态机。
 *
 * 每个 listener 同时持有：
 * - bind：真实 socket 绑定地址（可能是 0.0.0.0 / :: 通配）
 * - advertised：写进 metadata 返回给客户端的地址
 * - scope：internal 或 external，用于地址复用场景下消歧
 *
 * 迁移事件可以立即生效，也可以标记为 pending，等待 broker 重启后生效。
 */

import { bindAccepts, formatEndpoint, isWildcardBind, parseEndpoint } from './endpoint.js';

export const SCOPES = Object.freeze(['internal', 'external']);

export class Listener {
  /**
 * @param {Object} config
 * @param {string} config.id
 * @param {'internal'|'external'} config.scope
 * @param {string} config.bind
 * @param {string} config.advertised
 * @param {boolean} [config.reusable]
 * @param {boolean} [config.active]
 */
  constructor(config) {
    if (!SCOPES.includes(config.scope)) {
      throw new Error(`listener scope 必须是 internal/external: ${config.scope}`);
    }
    this.id = config.id;
    this.scope = config.scope;
    this.reusable = Boolean(config.reusable);
    this.bootstrapOnly = Boolean(config.bootstrapOnly);
    this.active = config.active !== false;
    this.bind = parseEndpoint(config.bind);
    this.advertised = parseEndpoint(config.advertised);
    /** 待重启生效的配置，null 表示没有 pending 变更。 */
    this.pending = null;
  }

  /**
 * @returns {{listenerId: string, scope: string, endpoint: string}}
 */
  metadataEntry() {
    return {
      listenerId: this.id,
      scope: this.scope,
      endpoint: formatEndpoint(this.advertised),
    };
  }
}

export class Broker {
  /**
 * @param {Object} config
 * @param {string} config.id
 * @param {Array<Object>} config.listeners
 */
  constructor(config) {
    this.id = config.id;
    this.epoch = 0;
    /** @type {Map<string, Listener>} */
    this.listeners = new Map();
    for (const listenerConfig of config.listeners ?? []) {
      const listener = new Listener(listenerConfig);
      this.listeners.set(listener.id, listener);
    }
    this.assertNoBindConflict(this.activeListeners());
  }

  /**
 * @returns {Listener[]}
 */
  activeListeners() {
    return [...this.listeners.values()].filter((listener) => listener.active);
  }

  /**
 * 是否存在等待重启才生效的 listener 配置。
 * @returns {boolean}
 */
  get hasPendingChanges() {
    return [...this.listeners.values()].some((listener) => listener.pending !== null);
  }

  /**
 * 应用 listener 迁移事件。
 *
 * restartRequired=true 时只写入 pending，下一次 broker_restart 才真正切换
 * bind/advertised；否则立即生效并递增 epoch（metadata 随之变化）。
 * @param {Object} event
 * @param {number} nowMs
 * @returns {void}
 */
  applyMigration(event, nowMs) {
    const staged = [];
    for (const change of event.changes ?? []) {
      const listener = this.listeners.get(change.listenerId);
      if (!listener) {
        throw new Error(`broker ${this.id} 不存在 listener: ${change.listenerId}`);
      }
      const next = {
        bind: change.bind ? parseEndpoint(change.bind) : listener.bind,
        advertised: change.advertised ? parseEndpoint(change.advertised) : listener.advertised,
        active: change.active === undefined ? listener.active : Boolean(change.active),
      };
      staged.push({ listener, next });
    }

    if (event.restartRequired) {
      for (const { listener, next } of staged) {
        listener.pending = { ...next, sinceMs: nowMs };
      }
      return;
    }

    for (const { listener, next } of staged) {
      listener.bind = next.bind;
      listener.advertised = next.advertised;
      listener.active = next.active;
      listener.pending = null;
    }
    this.assertNoBindConflict(this.activeListeners());
    this.epoch += 1;
  }

  /**
 * 重启：应用所有 pending 配置，epoch 递增（旧 metadata 缓存随之失效）。
 * @returns {void}
 */
  restart() {
    let applied = false;
    for (const listener of this.listeners.values()) {
      if (listener.pending) {
        listener.bind = listener.pending.bind;
        listener.advertised = listener.pending.advertised;
        listener.active = listener.pending.active;
        listener.pending = null;
        applied = true;
      }
    }
    this.assertNoBindConflict(this.activeListeners());
    this.epoch += 1;
    return applied;
  }

  /**
 * 当前 metadata 快照，只包含 active listener 的 advertised 地址。
 * @returns {{brokerId: string, epoch: number, listeners: Array<Object>}}
 */
  metadata() {
    return {
      brokerId: this.id,
      epoch: this.epoch,
      listeners: this.activeListeners()
        .filter((listener) => !listener.bootstrapOnly)
        .map((listener) => listener.metadataEntry()),
    };
  }

  /**
 * 查找能接收 target（已解析 IP:port）连接的 active listener。
 *
 * 先按 scope 过滤以支持地址复用；多个 listener 同时命中视为配置冲突。
 * @param {import('./endpoint.js').Endpoint} target
 * @param {'internal'|'external'} scope
 * @returns {{listener: Listener|null, ambiguous: Listener[]}}
 */
  findBind(target, scope) {
    const candidates = this.activeListeners().filter(
      (listener) => listener.scope === scope && bindAccepts(listener.bind, target),
    );
    if (candidates.length <= 1) {
      return { listener: candidates[0] ?? null, ambiguous: [] };
    }
    return { listener: null, ambiguous: candidates };
  }

  /**
 * 同 scope 下 bind 完全相同必须显式声明 reusable；不同 scope 复用同一 bind
 * 也要求双方 reusable，避免误配导致连接被错误 listener 接收。
 * @param {Listener[]} listeners
 */
  assertNoBindConflict(listeners) {
    /** @type {Map<string, Listener[]>} */
    const groups = new Map();
    for (const listener of listeners) {
      const key = formatEndpoint(listener.bind);
      const group = groups.get(key) ?? [];
      group.push(listener);
      groups.set(key, group);
    }
    for (const [key, group] of groups) {
      if (group.length < 2) {
        continue;
      }
      const sameScope = group.some(
        (listener, index) => group.slice(index + 1).some((other) => other.scope === listener.scope),
      );
      // 同 scope 同 bind 永远冲突；跨 scope 复用要求所有参与方显式 reusable。
      if (sameScope || group.some((listener) => !listener.reusable)) {
        const ids = group.map((listener) => listener.id).join(', ');
        throw new Error(`broker ${this.id} bind ${key} 被多个 listener 复用但未声明 reusable: ${ids}`);
      }
    }
  }

  /**
 * 仅供报告使用：列出通配 bind，方便解释“地址复用/通配接收”的判定。
 * @returns {Array<{listenerId: string, scope: string, bind: string, wildcard: boolean}>}
 */
  describeBinds() {
    return this.activeListeners().map((listener) => ({
      listenerId: listener.id,
      scope: listener.scope,
      bind: formatEndpoint(listener.bind),
      wildcard: isWildcardBind(listener.bind),
    }));
  }
}
