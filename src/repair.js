/**
 * 修复顺序生成。
 *
 * 把一次场景中收集到的错误码归并为有序的修复步骤：先恢复监听面
 * （bind / 重启），再修正控制面（advertised / metadata），最后处理
 * 客户端与 DNS 缓存。同一阶段内按目标名称排序保证输出确定。
 */

import { ERROR_CODES } from './client.js';

/**
 * @typedef {Object} RepairStep
 * @property {number} order
 * @property {string} phase
 * @property {string} target
 * @property {string} title
 * @property {string} rationale
 * @property {string[]} evidenceCodes
 */

const PHASES = [
  {
    phase: 'fix-bind',
    title: '修复或恢复 broker bind listener',
    rationale: '没有可用 bind 时，任何 DNS/advertised 调整都无法让连接成功，必须先恢复监听。',
    codes: [ERROR_CODES.BIND_NOT_FOUND],
  },
  {
    phase: 'restart-broker',
    title: '重启 broker 使 pending listener 配置生效',
    rationale: '迁移配置处于 pending 状态时，metadata 仍广播旧 advertised，重启才能让新 bind/advertised 同时生效。',
    codes: [ERROR_CODES.RESTART_PENDING],
  },
  {
    phase: 'disambiguate-bind',
    title: '消除同地址多 listener 的接收歧义',
    rationale: '多个同 scope listener 接收同一地址会导致连接去向不确定，需拆分 bind 或显式声明复用。',
    codes: [ERROR_CODES.BIND_AMBIGUOUS],
  },
  {
    phase: 'fix-advertised',
    title: '修正 advertised listener 与 metadata 广播地址',
    rationale: '控制面广播的地址必须指向真实可达的 bind，否则客户端 bootstrap 成功后仍会被引导到不可达地址。',
    codes: [ERROR_CODES.ADVERTISED_UNREACHABLE, ERROR_CODES.METADATA_STALE],
  },
  {
    phase: 'fix-dns',
    title: '更新权威 DNS 记录并降低迁移期 TTL',
    rationale: '权威侧仍未指向新地址时，任何新解析都会得到旧 IP；先改记录再处理缓存。',
    codes: [ERROR_CODES.DNS_NXDOMAIN],
  },
  {
    phase: 'flush-dns-cache',
    title: '等待 TTL 过期或刷新客户端/解析器 DNS 缓存',
    rationale: '权威 DNS 已正确但客户端缓存仍是旧 IP，只能等 TTL 到期或主动 flush。',
    codes: [ERROR_CODES.DNS_STALE],
  },
  {
    phase: 'align-client-network',
    title: '对齐客户端网络 scope 与双栈能力',
    rationale: 'scope 不互通或地址族不匹配属于客户端侧网络规划问题，需在服务端地址正确后单独处理。',
    codes: [ERROR_CODES.SCOPE_MISMATCH, ERROR_CODES.DNS_FAMILY_MISMATCH],
  },
];

/**
 * 从所有客户端尝试结果生成去重、有序的修复计划。
 * @param {Array<{clientId: string, errors: Object[]}>} attempts
 * @returns {RepairStep[]}
 */
export function buildRepairPlan(attempts) {
  /** @type {Map<string, Map<string, Set<string>>>} phase -> target -> codes */
  const evidence = new Map();

  for (const attempt of attempts) {
    for (const error of attempt.errors) {
      const phase = PHASES.find((item) => item.codes.includes(error.code));
      if (!phase) {
        continue;
      }
      const target = errorTarget(error, attempt.clientId);
      if (!evidence.has(phase.phase)) {
        evidence.set(phase.phase, new Map());
      }
      const targets = evidence.get(phase.phase);
      if (!targets.has(target)) {
        targets.set(target, new Set());
      }
      targets.get(target).add(error.code);
    }
  }

  const steps = [];
  PHASES.forEach((phase, index) => {
    const targets = evidence.get(phase.phase);
    if (!targets) {
      return;
    }
    for (const target of [...targets.keys()].sort()) {
      steps.push({
        order: steps.length + 1,
        phase: phase.phase,
        target,
        title: phase.title,
        rationale: phase.rationale,
        evidenceCodes: [...targets.get(target)].sort(),
      });
    }
  });
  return steps;
}

/**
 * @param {Object} error
 * @param {string} clientId
 * @returns {string}
 */
function errorTarget(error, clientId) {
  if (error.details?.brokerId) {
    return `broker:${error.details.brokerId}`;
  }
  if (error.endpoint) {
    return `endpoint:${error.endpoint}`;
  }
  return `client:${clientId}`;
}
