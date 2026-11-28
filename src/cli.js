#!/usr/bin/env node

/**
 * 命令行入口：读取场景 JSON（文件参数或 stdin），输出对账报告 JSON。
 * 不带输入时运行内置演示场景。该工具不连接任何 broker。
 */

import { readFile } from 'node:fs/promises';
import { runScenario } from './scenario.js';
import { demoScenario } from './demo.js';

async function readInput() {
  const file = process.argv[2];
  if (file) {
    return readFile(file, 'utf8');
  }
  if (process.stdin.readable && process.stdin.isTTY !== true) {
    return new Promise((resolve, reject) => {
      let text = '';
      process.stdin.setEncoding('utf8');
      process.stdin.on('data', (chunk) => {
        text += chunk;
      });
      process.stdin.on('end', () => resolve(text));
      process.stdin.on('error', reject);
    });
  }
  return null;
}

const input = await readInput();
const scenario = input === null || input.trim() === '' ? demoScenario() : JSON.parse(input);
const report = runScenario(scenario);
console.log(JSON.stringify(report, null, 2));
