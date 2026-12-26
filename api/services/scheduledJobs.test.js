'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const cron = require('node-cron');
const { registerScheduledJobs } = require('./scheduledJobs');

for (const [season, day, admin, client, noon, evening] of [
  ['winter', '2026-12-05', '2026-12-07T06:00Z', '2026-12-07T08:00Z', '2026-12-05T20:00Z', '2026-12-06T02:00Z'],
  ['summer', '2026-06-06', '2026-06-08T05:00Z', '2026-06-08T07:00Z', '2026-06-06T19:00Z', '2026-06-07T01:00Z']
]) {
  test(`scheduled jobs use the planned Pacific date in ${season} without sending or connecting`, t => {
    const now = Date.parse(day + 'T12:00Z');
    t.mock.timers.enable({ apis: ['Date'], now });
    const entries = [];
    const reports = [];
    const unexpected = () => assert.fail('Unscheduled side effect');
    const drive = registerScheduledJobs({
      confirmations: unexpected, participantEmails: unexpected, offboarding: unexpected, driveSync: unexpected,
      report: options => reports.push(options)
    }, (pattern, handler, options) => {
      // Never start timers, import server.js or contact the live report services.
      const task = cron.createTask(pattern, unexpected, options);
      t.after(() => task.destroy());
      entries.push({ handler, task });
      return task;
    });
    assert.equal(entries.length, 8);
    const next = task => task.getNextRuns(1)[0];
    assert.deepEqual(entries.slice(0, 3).map(({ task }) => next(task) - now), [15000, 10000, 3600000]);
    assert.deepEqual(drive.getNextRuns(2), [new Date(noon), new Date(evening)]);
    for (const { task, handler } of entries.slice(3, 7)) {
      handler({ date: next(task), triggeredAt: new Date(now + 86400000) });
    }
    assert.deepEqual(reports, ['weekly', 'monthly'].flatMap(frequency => [
      { scheduledDate: new Date(admin), frequency, audience: 'admin' },
      { scheduledDate: new Date(client), frequency, audience: 'client' }
    ]));
  });
}
