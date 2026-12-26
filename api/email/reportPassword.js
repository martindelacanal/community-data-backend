'use strict';

// Never fall back to a shared default or produce an unprotected client ZIP.
function reportPassword(env = process.env) {
  const password = env.REPORT_ZIP_PASSWORD;
  if (!password?.trim()) {
    throw Object.assign(new Error('REPORT_ZIP_PASSWORD is required for client reports'), {
      code: 'EREPORTPASSWORD'
    });
  }
  return password;
}

module.exports = { reportPassword };
