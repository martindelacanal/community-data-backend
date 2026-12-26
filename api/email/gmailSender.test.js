'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const nodemailer = require('nodemailer');

test('Gmail authentication and outgoing messages use the same configured or default account', async t => {
  const previousUser = process.env.GMAIL_USER;
  const mailPath = require.resolve('./email');
  t.after(() => {
    if (previousUser === undefined) delete process.env.GMAIL_USER;
    else process.env.GMAIL_USER = previousUser;
    delete require.cache[mailPath];
  });
  const messages = [];
  const transport = t.mock.method(nodemailer, 'createTransport', () => ({
    async sendMail(message) {
      messages.push(message);
      return { accepted: [message.to], rejected: [] };
    }
  }));

  const recipient = 'recipient@example.test';
  for (const user of [undefined, 'notifications@example.test']) {
    if (user === undefined) delete process.env.GMAIL_USER;
    else process.env.GMAIL_USER = user;
    const expected = user || 'bienestarcommunity@gmail.com';
    delete require.cache[mailPath];
    const mail = require('./email');
    assert.equal(transport.mock.calls.at(-1).arguments[0].auth.user, expected);

    messages.length = 0;
    await mail.sendReportEmailWithSeparateAttachments('report', 'message', [], null, [recipient]);
    await mail.sendContactMessageNotification({ subject: 'contact', text: 'message', html: '<p>message</p>' });
    await mail.sendStaffPasswordRecoveryEmail({ email: recipient, token: 'example', language: 'en' });
    assert.deepEqual(messages.map(({ from, to }) => [from, to]), [
      [expected, recipient],
      [expected, 'community@bienestariswellbeing.org'],
      [expected, recipient]
    ]);
    messages.length = 0;
    for (const language of ['en', 'es']) {
      const credentials = { username: 'sample&name', password: 'fixture-secret' };
      const details = { to: recipient, language, eventNameEn: 'A & B', eventNameEs: 'A & B' };
      await mail.sendHealthEventVolunteerCredentials({ ...details, ...credentials });
      await mail.sendHealthEventBeneficiaryConfirmation({ ...details, credentials });
    }
    assert.equal(messages.length, 4);
    for (const { text, html } of messages) {
      assert.match(text, /sample&name/);
      assert.match(html, /sample&amp;name/);
      assert.match(html, /A &amp; B/);
      assert.doesNotMatch(text + html, /fixture-secret/);
    }
  }
});
