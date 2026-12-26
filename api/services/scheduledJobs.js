'use strict';

const cron = require('node-cron');
const timezone = 'America/Los_Angeles';

function registerScheduledJobs({ confirmations, participantEmails, offboarding, report, driveSync }, schedule = cron.schedule) {
  schedule('*/15 * * * * *', confirmations);
  schedule('*/10 * * * * *', participantEmails);
  schedule('0 * * * *', offboarding);

  // reportPeriod decides which weekly tick also sends the monthly report.
  // Use the planned date, even when the event loop is busy at midnight.
  for (const frequency of ['weekly', 'monthly']) {
    for (const [audience, expression] of [['admin', '0 22 * * 0'], ['client', '0 0 * * 1']]) {
      schedule(expression, ({ date }) => report({ scheduledDate: date, frequency, audience }), { timezone });
    }
  }
  return schedule('0 12,18 * * *', driveSync, { timezone });
}

module.exports = { registerScheduledJobs };
