'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const nodemailer = require('nodemailer');
const { runScheduledReports } = require('../services/scheduledReportDelivery');
const { reportPassword } = require('./reportPassword');

test('client archives require an explicit password and preserve its exact value', () => {
  for (const value of [undefined, '', '   ']) {
    assert.throws(() => reportPassword({ REPORT_ZIP_PASSWORD: value }), { code: 'EREPORTPASSWORD' });
  }
  assert.equal(reportPassword({ REPORT_ZIP_PASSWORD: ' fixture ' }), ' fixture ');
});

const aid = 'admin@example.org';
const operations = 'operations@example.org';
const third = 'third@example.org';
const receipts = new Map();
const transport = {
  async sendMail(options) {
    const receipt = receipts.get(options.subject);
    assert.ok(receipt, 'unexpected mail');
    if (receipt instanceof Error) throw receipt;
    return receipt;
  }
};
const originalCreate = nodemailer.createTransport;
nodemailer.createTransport = () => transport;
let mail;
try {
  mail = require('./email');
} finally {
  nodemailer.createTransport = originalCreate;
}

function separate(subject, recipients) {
  return mail.sendReportEmailWithSeparateAttachments(subject, 'report', [], null, recipients);
}

test('encrypted report marks partial SMTP acceptance as failure and preserves the receipt', async () => {
  const error = Object.assign(new Error('private SMTP reply'), { code: 'EENVELOPE', responseCode: 550 });
  receipts.set('partial', {
    accepted: [aid.toUpperCase()], rejected: [operations], rejectedErrors: [error], messageId: '<report>'
  });
  const data = Buffer.from('fixture');
  const result = await mail.sendEmailWithExcelAttachment(
    'partial', 'report', data, data, { excelBuffer: data }, data, 'fixture-password', [aid, operations, third]
  );
  assert.equal(result.status, 500);
  assert.equal(result.error, error);
  assert.deepEqual(result.accepted, [aid]);
  assert.deepEqual(result.rejected, [operations]);
  assert.deepEqual(result.unconfirmed, [third]);
  assert.equal(result.messageId, '<report>');
});

test('admin report requires acceptance for every address, including when SMTP returns no receipt', async () => {
  receipts.set('complete', { accepted: [aid], rejected: [], messageId: '<complete>' });
  const complete = await separate('complete', [aid]);
  assert.equal(complete.status, 200);
  assert.equal(complete.error, null);
  assert.deepEqual(complete.accepted, [aid]);
  receipts.set('missing', {});
  const missing = await separate('missing', [aid]);
  assert.equal(missing.status, 500);
  assert.deepEqual(missing.unconfirmed, [aid]);
});

test('SMTP failure records confirmed rejections separately from uncertain delivery', async () => {
  const failure = Object.assign(new Error('private SMTP reply'), {
    code: 'EENVELOPE', responseCode: 550, rejected: [operations], accepted: [aid]
  });
  receipts.set('failed', failure);
  const result = await separate('failed', [aid, operations]);
  assert.equal(result.status, 500);
  assert.equal(result.error, failure);
  assert.deepEqual(result.accepted, []);
  assert.deepEqual(result.rejected, [operations]);
  assert.deepEqual(result.unconfirmed, [aid]);
});

const runs = [
  ['weekly', 'admin', '2026-12-07T06:00:00Z', '2026-11-30', '2026-12-06', '12-06-2026'],
  ['weekly', 'client', '2026-12-07T08:00:00Z', '2026-11-30', '2026-12-06', '12-07-2026'],
  ['monthly', 'admin', '2026-12-07T06:00:00Z', '2026-11-30', '2026-12-06', 'December 2026'],
  ['monthly', 'client', '2026-12-07T08:00:00Z', '2026-10-26', '2026-12-06', 'November 2026']
];
for (const [frequency, audience, scheduledDate, fromDate, toDate, label] of runs) {
  test(`${frequency} ${audience} continues after generation and SMTP failures and logs affected recipient IDs`, async () => {
    const failures = [];
    const successes = [];
    const ids = [];
    const recipients = [
      { client_id: 1, client_name: 'First', recipient_id: 7, email: aid },
      { client_id: 2, client_name: 'Second', recipient_id: 8, email: aid },
      { client_id: 2, client_name: 'Second', recipient_id: 9, email: operations },
      { client_id: 3, client_name: 'Third', recipient_id: 10, email: third }
    ];
    receipts.set('second', { accepted: [aid], rejected: [operations] });
    receipts.set('third', { accepted: [third] });
    await runScheduledReports({
      frequency, audience, scheduledDate,
      findRecipients: async target => { assert.equal(target, audience); return recipients; },
      send: async ({ clientId, period, emails }) => {
        ids.push(clientId);
        assert.equal(period.fromDate, fromDate);
        assert.equal(period.toDate, toDate);
        assert.equal(period.label, label);
        if (clientId === 1) throw Object.assign(new Error('sensitive example'), { code: 'ER_BAD_FIELD_ERROR' });
        return separate(clientId === 2 ? 'second' : 'third', emails);
      },
      logger: { info: line => successes.push(line), error: line => failures.push(line) }
    });
    assert.deepEqual(ids, [1, 2, 3]);
    assert.equal(successes.length, 1);
    assert.match(successes[0], /clientId=3 recipientIds=10/);
    assert.equal(failures.length, 2);
    assert.match(failures[0], /clientId=1 recipientIds=7 code=ER_BAD_FIELD_ERROR/);
    assert.ok(failures[1].includes(`from=${fromDate} to=${toDate} clientId=2 acceptedIds=8 rejectedIds=9`));
    assert.doesNotMatch(failures.join(' '), /example/);
  });
}

test('monthly reports skip the later Sundays and Mondays; failed recipient lookup has a scoped diagnostic', async () => {
  let lookups = 0;
  const failures = [];
  const options = {
    frequency: 'monthly', audience: 'admin',
    findRecipients: async () => { lookups++; throw Object.assign(new Error('sensitive SQL'), { code: 'ECONNRESET' }); },
    logger: { error: line => failures.push(line) }
  };
  await runScheduledReports({ ...options, scheduledDate: '2026-12-14T06:00:00Z' });
  await runScheduledReports({ ...options, audience: 'client', scheduledDate: '2026-12-14T08:00:00Z' });
  assert.equal(lookups, 0);
  await runScheduledReports({ ...options, scheduledDate: '2026-12-07T06:00:00Z' });
  assert.equal(lookups, 1);
  assert.equal(failures.length, 1);
  assert.match(failures[0], /monthly audience=admin from=2026-11-30 to=2026-12-06 code=ECONNRESET/);
  assert.doesNotMatch(failures[0], /sensitive SQL/);
});
