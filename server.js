const http = require('http');
const app = require('./app');

const port = process.env.PORT || 3000;

const server = http.createServer(app);
const mysqlConnection = require('./api/connection/connection.js');
const schedule = require('node-schedule');
const { RecurrenceRule } = require('node-schedule');

const logger = require('./api/utils/logger.js');
const { runScheduledReports } = require('./api/services/scheduledReportDelivery');
const email = require('./api/email/email.js');
const { processDueConfirmations } = require('./api/services/healthEventConfirmation');
const { processQueue: processParticipantEmailQueue } = require('./api/services/healthEventParticipantEmails');
const {
    isHealthMetricsDriveSyncEnabled,
    syncScheduledDriveCsvsToDrive
} = require('./api/services/healthMetricsDriveSync');
const {
    getRawDataExcel
} = require('./api/services/rawDataReport');
const {
    buildSpecificReportsForClient
} = require('./api/services/specificHealthReports');
const { getNewRegistrationsExcel, getNewRegistrationsWithoutHealthInsuranceExcel, getSummaryExcel } = require('./api/services/reportWorkbooks');

let isHealthMetricsDriveSyncRunning = false;

let processingClinicConfirmations = false;
schedule.scheduleJob('*/15 * * * * *', async () => {
    if (processingClinicConfirmations) return;
    processingClinicConfirmations = true;
    try {
        await processDueConfirmations(mysqlConnection.promise(), email.sendHealthEventBeneficiaryConfirmation, logger);
    } catch (error) {
        logger.error('Clinic confirmation queue unavailable: ' + (error.code || error.name));
    } finally {
        processingClinicConfirmations = false;
    }
});

let processingParticipantEmails = false;
schedule.scheduleJob('*/10 * * * * *', async () => {
    if (processingParticipantEmails) return;
    processingParticipantEmails = true;
    try {
        await processParticipantEmailQueue(mysqlConnection.promise(), email.sendHealthEventParticipantEmail);
    } catch (error) {
        logger.error('Health event participant email queue: ' + (error.code || error.name));
    } finally {
        processingParticipantEmails = false;
    }
});

schedule.scheduleJob('0 * * * *', async () => { // Se ejecuta cada hora
    // Modificar todos los delivery_log con operation_id = 3 y offboarding_date = null que hayan sido creados hace más de 5 horas y agregarle la fecha actual
    const [rows] = await mysqlConnection.promise().query(`
        UPDATE delivery_log dl
        JOIN user u ON dl.user_id = u.id
        SET dl.offboarding_date = NOW(),
            u.user_status_id = 4,
            u.location_id = NULL
        WHERE dl.operation_id = 3
          AND dl.offboarding_date IS NULL
          AND dl.creation_date < DATE_SUB(NOW(), INTERVAL 5 HOUR)
    `);
});

// Build the "specific" health report CSVs (Eligibility + Members Exclusive)
// for the scheduled report emails. Only IEHP (client 1) and Molina (client 2)
// receive them; every other client (and any failure) yields an empty list so
// the rest of the email is unaffected. `fromDate`/`toDate` are YYYY-MM-DD.
async function buildSpecificReportZipFiles(clientId, fromDate, toDate) {
    const numericClientId = Number(clientId);
    if (numericClientId !== 1 && numericClientId !== 2) {
        return [];
    }

    try {
        const reports = await buildSpecificReportsForClient({
            clientId: numericClientId,
            filters: { from_date: fromDate, to_date: toDate },
            language: 'en'
        });
        return reports.map(report => ({
            name: report.fileName,
            content: Buffer.from(report.csvData, 'utf8')
        }));
    } catch (error) {
        logger.error(`Failed to build specific reports for client ${clientId}: ${error.message}`);
        return [];
    }
}

const adminReportEmail = 'administration@bienestariswellbeing.org';

async function findReportRecipients(audience) {
    const operator = audience === 'admin' ? '=' : '!=';
    const [rows] = await mysqlConnection.promise().query(
        `SELECT ce.id AS recipient_id, ce.email, ce.client_id, c.name AS client_name
         FROM client_email AS ce
         INNER JOIN client AS c ON ce.client_id = c.id
         WHERE ce.enabled = 'Y' AND ce.email ${operator} ?
         ORDER BY ce.client_id, ce.id`,
        [adminReportEmail]
    );
    return rows;
}

async function sendScheduledReport({ frequency, audience, period, clientId, clientName, emails }) {
    const { fromDate, toDate, label, displayRange } = period;
    const monthly = frequency === 'monthly';
    const admin = audience === 'admin';
    const subject = `${monthly ? 'Monthly ' : ''}Bienestar Community report for ${clientName} - ${label}`;
    const attachmentNote = admin
        ? 'The files are attached separately and open directly, without a password.'
        : 'The file is password protected.';
    const message = `Dear recipient,\n\nAttached you will find the ${monthly ? 'monthly ' : ''}Bienestar Community report for ${label}. The report covers the period ${displayRange}. ${attachmentNote}\n\nBest regards,\nBienestar Community Team`;
    const raw = await getRawDataExcel(`${fromDate} 00:00:00`, `${toDate} 23:59:59`, clientId);
    if (!raw?.length) throw Object.assign(new Error('No raw report'), { code: 'ENORAWDATA' });
    const summary = await getSummaryExcel(fromDate, toDate, clientId, raw);
    if (!summary?.excelBuffer || !summary.emailReportData) {
        throw Object.assign(new Error('No summary report'), { code: 'ENOSUMMARY' });
    }
    const options = { newUserIds: summary.newUserIds };
    const uninsured = await getNewRegistrationsWithoutHealthInsuranceExcel(raw, fromDate, toDate, options);
    const registrations = await getNewRegistrationsExcel(raw, fromDate, toDate, options);
    const specific = await buildSpecificReportZipFiles(clientId, fromDate, toDate);
    if (admin) {
        return email.sendReportEmailWithSeparateAttachments(subject, message, [
            { filename: 'raw-data.xlsx', content: raw },
            { filename: 'new-registrations-without-health-insurance.xlsx', content: uninsured },
            { filename: 'new-registrations.xlsx', content: registrations },
            { filename: 'summary.xlsx', content: summary.excelBuffer },
            ...specific.map(file => ({ filename: file.name, content: file.content }))
        ], summary, emails);
    }
    return email.sendEmailWithExcelAttachment(
        subject, message, raw, uninsured, summary, registrations, 'bienestarcommunity', emails, specific
    );
}

function scheduleReports(frequency, audience, dayOfWeek, hour) {
    const rule = new RecurrenceRule();
    rule.dayOfWeek = dayOfWeek;
    rule.hour = hour;
    rule.minute = 0;
    rule.tz = 'America/Los_Angeles';
    schedule.scheduleJob(rule, scheduledDate => runScheduledReports({
        scheduledDate, frequency, audience, findRecipients: findReportRecipients, send: sendScheduledReport, logger
    }));
}

scheduleReports('weekly', 'admin', 0, 22);
scheduleReports('weekly', 'client', 1, 0);
scheduleReports('monthly', 'admin', 0, 22);
scheduleReports('monthly', 'client', 1, 0);

const healthMetricsDriveSyncRule = new RecurrenceRule();
healthMetricsDriveSyncRule.hour = [12, 18];
healthMetricsDriveSyncRule.minute = 0;
healthMetricsDriveSyncRule.tz = 'America/Los_Angeles';

const DRIVE_SYNC_ALERT_EMAILS = ['martin.delacanalerbetta@gmail.com'];

const driveSyncJob = schedule.scheduleJob(healthMetricsDriveSyncRule, async () => {
    if (!isHealthMetricsDriveSyncEnabled()) {
        logger.info('Scheduled Drive CSV sync is disabled. Skipping scheduled execution.');
        return;
    }

    if (isHealthMetricsDriveSyncRunning) {
        logger.warn('Scheduled Drive CSV sync is already running. Skipping overlapping execution.');
        return;
    }

    isHealthMetricsDriveSyncRunning = true;
    try {
        const result = await syncScheduledDriveCsvsToDrive({
            notifyOnError: { emails: DRIVE_SYNC_ALERT_EMAILS, sendEmail: email.sendAlertEmail }
        });
        if (!result.skipped) {
            logger.info(`Scheduled Drive CSV sync finished. synced=${result.results.length}, errors=${result.errors.length}`);
        }
    } catch (error) {
        logger.error(`Scheduled Drive CSV sync failed: ${error.message}`);
        try {
            await email.sendAlertEmail(
                '[community-data] Drive CSV sync failed (top-level)',
                `Scheduled Drive CSV sync threw an unhandled error.\n\n${error && error.stack ? error.stack : error}`,
                DRIVE_SYNC_ALERT_EMAILS
            );
        } catch (mailErr) {
            logger.error(`Failed to send Drive sync alert email: ${mailErr.message}`);
        }
    } finally {
        isHealthMetricsDriveSyncRunning = false;
    }
});

const driveSyncNextRun = driveSyncJob && driveSyncJob.nextInvocation();
logger.info(
    `Drive CSV sync scheduler registered. enabled=${isHealthMetricsDriveSyncEnabled()}, ` +
    `tz=America/Los_Angeles, hours=12,18, nextRun=${driveSyncNextRun ? driveSyncNextRun.toISOString() : 'none'}`
);

module.exports = {
    getRawDataExcel,
    getNewRegistrationsExcel,
    getNewRegistrationsWithoutHealthInsuranceExcel,
    getSummaryExcel
};

server.listen(port, () => logger.info(`Server running on port ${port}`));
