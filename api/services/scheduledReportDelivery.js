'use strict';

const moment = require('moment-timezone');

const zone = 'America/Los_Angeles';

function reportPeriod(scheduledDate, frequency, audience) {
  const run = moment.tz(scheduledDate, zone);
  const monthly = frequency === 'monthly';
  if (monthly && run.date() > 7) return null;

  const admin = audience === 'admin';
  const month = monthly && !admin ? run.clone().subtract(1, 'month') : run;
  const end = monthly && !admin
    ? month.clone().endOf('month').endOf('isoWeek')
    : (admin ? run.clone() : run.clone().subtract(1, 'day')).endOf('day');
  const start = monthly
    ? month.clone().startOf('month').startOf('isoWeek')
    : end.clone().startOf('isoWeek');
  return {
    fromDate: start.format('YYYY-MM-DD'),
    toDate: end.format('YYYY-MM-DD'),
    displayRange: `from ${start.format('MM-DD-YYYY')} to ${end.format('MM-DD-YYYY')}`,
    label: monthly ? month.format('MMMM YYYY') : run.format('MM-DD-YYYY')
  };
}

function errorDetails(error) {
  const code = String(error?.code || '');
  const smtpStatus = Number(error?.responseCode);
  return `code=${/^[A-Z][A-Z0-9_]{0,48}$/.test(code) ? code : 'UNKNOWN'}` +
    (Number.isInteger(smtpStatus) && smtpStatus >= 400 && smtpStatus <= 599 ? ` smtp=${smtpStatus}` : '');
}

async function runScheduledReports({ scheduledDate, frequency, audience, findRecipients, send, logger }) {
  const period = reportPeriod(scheduledDate, frequency, audience);
  if (!period) return;
  const scope = `frequency=${frequency} audience=${audience} from=${period.fromDate} to=${period.toDate}`;
  let rows;
  try {
    rows = await findRecipients(audience);
  } catch (error) {
    logger.error(`Report recipient lookup failed ${scope} ${errorDetails(error)}`);
    return;
  }

  const clients = new Map();
  for (const row of rows) {
    if (!clients.has(row.client_id)) clients.set(row.client_id, []);
    clients.get(row.client_id).push(row);
  }
  for (const [clientId, recipients] of clients) {
    const context = `${scope} clientId=${clientId}`;
    try {
      const emails = [...new Set(recipients.map(row => row.email))];
      const result = await send({ frequency, audience, period, clientId, clientName: recipients[0].client_name, emails });
      if (result.status === 200) {
        logger.info(`Report accepted by SMTP ${context} recipientIds=${recipients.map(row => row.recipient_id)}`);
        continue;
      }
      // Record only configured recipient row IDs and standard error codes. SMTP
      // replies and report-generation exceptions can contain addresses or data.
      const idsFor = addresses => recipients.filter(row => addresses.includes(row.email)).map(row => row.recipient_id);
      logger.error(`Report delivery failed ${context} acceptedIds=${idsFor(result.accepted)}` +
        ` rejectedIds=${idsFor(result.rejected)} unconfirmedIds=${idsFor(result.unconfirmed)} ${errorDetails(result.error)}`);
    } catch (error) {
      logger.error(`Report failed ${context} recipientIds=${recipients.map(row => row.recipient_id)} ${errorDetails(error)}`);
    }
  }
}

module.exports = { runScheduledReports };
