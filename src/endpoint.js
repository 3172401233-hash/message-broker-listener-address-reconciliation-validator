/**
 * Endpoint 表示与解析工具。
 *
 * 一个 endpoint 是 "host:port" 形式的逻辑地址，host 可以是 IPv4、IPv6
 * （使用 [::1]:9092 形式）或 DNS 名称。纯字符串工具，不发起任何解析。
 */

/**
 * @typedef {Object} Endpoint
 * @property {string} host
 * @property {number} port
 * @property {'ipv4'|'ipv6'|'dns'} kind
 */

const IPV4_RE = /^(?:\d{1,3}\.){3}\d{1,3}$/;

/**
 * 解析 "host:port"，IPv6 需写成 "[::1]:9092"，裸 "::1" 不允许，避免歧义。
 * @param {string} raw
 * @returns {Endpoint}
 */
export function parseEndpoint(raw) {
  if (typeof raw !== 'string' || raw.length === 0) {
    throw new Error(`非法 endpoint: ${String(raw)}`);
  }
  let host;
  let portText;
  if (raw.startsWith('[')) {
    const close = raw.indexOf(']');
    if (close === -1 || raw[close + 1] !== ':') {
      throw new Error(`IPv6 endpoint 必须写成 [addr]:port: ${raw}`);
    }
    host = raw.slice(1, close);
    portText = raw.slice(close + 2);
  } else {
    const lastColon = raw.lastIndexOf(':');
    if (lastColon === -1) {
      throw new Error(`endpoint 缺少端口: ${raw}`);
    }
    host = raw.slice(0, lastColon);
    portText = raw.slice(lastColon + 1);
  }
  const port = Number(portText);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`endpoint 端口非法: ${raw}`);
  }
  if (host.length === 0) {
    throw new Error(`endpoint 主机为空: ${raw}`);
  }
  return { host, port, kind: classifyHost(host) };
}

/**
 * @param {string} host
 * @returns {'ipv4'|'ipv6'|'dns'}
 */
export function classifyHost(host) {
  if (IPV4_RE.test(host)) {
    return 'ipv4';
  }
  if (host.includes(':')) {
    return 'ipv6';
  }
  return 'dns';
}

/**
 * @param {Endpoint|string} endpoint
 * @returns {string}
 */
export function formatEndpoint(endpoint) {
  const value = typeof endpoint === 'string' ? parseEndpoint(endpoint) : endpoint;
  return value.kind === 'ipv6' ? `[${value.host}]:${value.port}` : `${value.host}:${value.port}`;
}

/**
 * 同 host:port 比较（字符串规范化后比较）。
 * @param {string} a
 * @param {string} b
 * @returns {boolean}
 */
export function sameEndpoint(a, b) {
  return formatEndpoint(parseEndpoint(a)) === formatEndpoint(parseEndpoint(b));
}

/**
 * 判断一个 IP 是否为通配绑定地址：0.0.0.0（IPv4）或 ::（IPv6，含双栈通配）。
 * @param {Endpoint} endpoint
 * @returns {boolean}
 */
export function isWildcardBind(endpoint) {
  return endpoint.kind === 'ipv4'
    ? endpoint.host === '0.0.0.0'
    : endpoint.host === '::';
}

/**
 * 判断 bind 是否能接收发往 target 地址的连接。
 *
 * - 精确匹配：bind 与 target host 相同且端口相同。
 * - 通配匹配：bind 为 0.0.0.0 / ::，端口相同且地址族兼容。
 * - IPv4-mapped：Linux/双栈下 :: 通配通常也接受 IPv4 映射连接。
 *
 * @param {Endpoint} bind
 * @param {Endpoint} target
 * @returns {boolean}
 */
export function bindAccepts(bind, target) {
  if (bind.port !== target.port) {
    return false;
  }
  if (bind.host === target.host) {
    return true;
  }
  if (!isWildcardBind(bind)) {
    return false;
  }
  if (bind.kind === 'ipv4') {
    return target.kind === 'ipv4';
  }
  // bind.kind === 'ipv6' 且 host 为 '::'：默认 dual-stack 接受 v6 与 v4-mapped。
  return target.kind === 'ipv6' || target.kind === 'ipv4';
}
