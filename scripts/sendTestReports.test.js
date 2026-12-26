'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');

// No live imports, credentials, scheduled jobs or delivery, even on failure.
const command = fs.readFileSync(path.join(__dirname, 'sendTestReports.js'), 'utf8');
for (const scenario of ['test discovery', 'import', 'no opt-in', 'invalid frequency']) {
  test(`manual report script cannot send during ${scenario}`, () => {
    const module = {};
    const process = {
      argv: ['node', 'sendTestReports.js'],
      env: scenario === 'test discovery' ? { NODE_TEST_CONTEXT: 'child-v8' } : {}
    };
    if (scenario !== 'no opt-in') process.argv.push('--send', scenario === 'invalid frequency' ? 'other' : 'weekly');
    const require = () => assert.fail('unexpected dependency or external connection');
    require.main = scenario === 'import' ? {} : module;
    vm.runInNewContext(`(function () { ${command} })()`, { require, module, process, console: { error() {} } });
    if (scenario === 'no opt-in' || scenario === 'invalid frequency') assert.equal(process.exitCode, 1);
  });
}
