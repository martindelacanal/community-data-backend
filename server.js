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
const moment = require('moment-timezone');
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
const {
    getParticipantRegisterSummary
} = require('./api/services/participantRegistrationMetrics');

const XLSX = require('xlsx-js-style');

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

function getUniqueRawDataRecordsByUserId(records) {
    const uniqueRecordsByUserId = new Map();

    records.forEach(record => {
        const userId = Number(record['User ID']);
        if (Number.isNaN(userId) || uniqueRecordsByUserId.has(userId)) {
            return;
        }

        uniqueRecordsByUserId.set(userId, record);
    });

    return Array.from(uniqueRecordsByUserId.values());
}

function normalizeUserIdSet(userIds) {
    if (!Array.isArray(userIds)) {
        return null;
    }

    return new Set(
        userIds
            .map(userId => Number(userId))
            .filter(userId => Number.isFinite(userId))
    );
}

function filterNewRegistrationRecords(uniqueJsonData, from_date, to_date, options = {}) {
    const newUserIdsSet = normalizeUserIdSet(options.newUserIds);

    if (newUserIdsSet) {
        if (newUserIdsSet.size === 0) {
            return [];
        }

        return uniqueJsonData.filter(record => {
            const userId = Number(record['User ID']);
            return Number.isFinite(userId) && newUserIdsSet.has(userId);
        });
    }

    const fromDate = moment(from_date, "YYYY-MM-DD");
    const toDate = moment(to_date, "YYYY-MM-DD").endOf('day');

    return uniqueJsonData.filter(record => {
        const registrationDate = moment(record['Registration date'], "MM/DD/YYYY");
        return registrationDate.isBetween(fromDate, toDate, 'day', '[]');
    });
}

const ACTIVE_MEDICAL_COVERAGE_HEADER = 'Do you currently have active Medi-Cal coverage?';
const OTHER_HEALTH_INSURANCE_HEADER = 'Do you have any other health insurance?';
const LEGACY_HEALTH_INSURANCE_HEADER = 'Health Insurance?';
const HEALTH_COVERAGE_TYPE_HEADER = 'If you have health coverage, what type is it?';
const NO_HEALTH_COVERAGE_VALUE = 'i do not have any health coverage';

function normalizeReportAnswer(value) {
    return (value ?? '').toString().trim().toLowerCase();
}

function getHealthInsuranceValue(record) {
    const healthCoverageType = normalizeReportAnswer(record?.[HEALTH_COVERAGE_TYPE_HEADER]);
    if (healthCoverageType) {
        if (healthCoverageType === NO_HEALTH_COVERAGE_VALUE) {
            return 'no';
        }

        if (healthCoverageType !== 'not sure') {
            return 'yes';
        }
    }

    const legacyHealthInsurance = normalizeReportAnswer(record?.[LEGACY_HEALTH_INSURANCE_HEADER]);
    if (legacyHealthInsurance === 'yes' || legacyHealthInsurance === 'no') {
        return legacyHealthInsurance;
    }

    const activeMediCalCoverage = normalizeReportAnswer(record?.[ACTIVE_MEDICAL_COVERAGE_HEADER]);
    const otherHealthInsurance = normalizeReportAnswer(record?.[OTHER_HEALTH_INSURANCE_HEADER]);

    if (activeMediCalCoverage === 'yes' || otherHealthInsurance === 'yes') {
        return 'yes';
    }

    if (activeMediCalCoverage === 'no' && otherHealthInsurance === 'no') {
        return 'no';
    }

    return '';
}

function isHealthInsuranceYes(record) {
    return getHealthInsuranceValue(record) === 'yes';
}

function isHealthInsuranceNo(record) {
    return getHealthInsuranceValue(record) === 'no';
}

async function getNewRegistrationsExcel(excelRawData, from_date, to_date, options = {}) {
    const workbook = XLSX.read(excelRawData, { type: 'buffer' });
    const worksheet = workbook.Sheets['Raw Data'];
    const jsonData = XLSX.utils.sheet_to_json(worksheet);
    const uniqueJsonData = getUniqueRawDataRecordsByUserId(jsonData);

    if (uniqueJsonData.length === 0) {
        return Buffer.alloc(0);
    }

    const filteredRecords = filterNewRegistrationRecords(uniqueJsonData, from_date, to_date, options);
    const newWorkbook = XLSX.utils.book_new();
    const newWorksheet = XLSX.utils.json_to_sheet(filteredRecords);
    XLSX.utils.book_append_sheet(newWorkbook, newWorksheet, 'New Registrations');

    return XLSX.write(newWorkbook, { bookType: 'xlsx', type: 'buffer' });
}

async function getNewRegistrationsWithoutHealthInsuranceExcel(excelRawData, from_date, to_date, options = {}) {
    const workbook = XLSX.read(excelRawData, { type: 'buffer' });
    const worksheet = workbook.Sheets['Raw Data'];
    const jsonData = XLSX.utils.sheet_to_json(worksheet);
    const uniqueJsonData = getUniqueRawDataRecordsByUserId(jsonData);

    if (uniqueJsonData.length === 0) {
        return Buffer.alloc(0);
    }

    const filteredRecords = filterNewRegistrationRecords(uniqueJsonData, from_date, to_date, options)
        .filter(record => isHealthInsuranceNo(record));
    const newWorkbook = XLSX.utils.book_new();
    const newWorksheet = XLSX.utils.json_to_sheet(filteredRecords);
    XLSX.utils.book_append_sheet(newWorkbook, newWorksheet, 'No Health Insurance');

    return XLSX.write(newWorkbook, { bookType: 'xlsx', type: 'buffer' });
}

async function getSummaryExcel(from_date, to_date, client_id, excelRawData) {
    const workbook = XLSX.read(excelRawData, { type: 'buffer' });
    const worksheet = workbook.Sheets['Raw Data'];
    const records = XLSX.utils.sheet_to_json(worksheet);
    const uniqueRecords = getUniqueRawDataRecordsByUserId(records);
    const parsedClientId = Number.parseInt(client_id, 10);

    let clientName = 'Unknown Client';
    try {
        const [clientRows] = await mysqlConnection.promise().query(
            `SELECT name FROM client WHERE id = ?`,
            [client_id]
        );
        if (clientRows.length > 0) {
            clientName = clientRows[0].name;
        }
    } catch (error) {
        logger.error(`Error fetching client name for client_id ${client_id}:`, error);
    }

    const displayFromDate = moment(from_date, "YYYY-MM-DD").format("MM/DD/YYYY");
    const displayToDate = moment(to_date, "YYYY-MM-DD").format("MM/DD/YYYY");
    const dateRangeDisplay = `${displayFromDate} - ${displayToDate}`;

    let allClientLocations = [];
    try {
        let locationQuery = `SELECT l.id, l.community_city as name FROM location l JOIN client_location cl ON l.id = cl.location_id WHERE cl.client_id = ?`;
        if (parsedClientId === 2) {
            locationQuery += ` AND l.id != 32`;
        }
        locationQuery += ` ORDER BY l.id`;
        [allClientLocations] = await mysqlConnection.promise().query(locationQuery, [client_id]);
    } catch (error) {
        logger.error(`Error fetching locations for client_id ${client_id}:`, error);
    }

    const locationIds = allClientLocations.map(loc => Number(loc.id)).filter(locationId => Number.isFinite(locationId));
    const hasLocationFilter = locationIds.length > 0;

    let reportMetrics = {
        new: 0,
        recurring: 0,
        newUserIds: [],
        recurringUserIds: [],
        newPerLocationMap: {},
        recurringPerLocationMap: {}
    };

    try {
        reportMetrics = await getParticipantRegisterSummary(
            { role: 'client', client_id: parsedClientId },
            { from_date, to_date, locations: locationIds },
            { includeDetails: true, clientId: parsedClientId }
        );
    } catch (error) {
        logger.error(`Error fetching participant register metrics for client_id ${client_id}:`, error);
    }

    const newUserIds = Array.isArray(reportMetrics.newUserIds) ? reportMetrics.newUserIds : [];
    const newCount = Number(reportMetrics.new || newUserIds.length || 0);
    const recurringCount = Number(reportMetrics.recurring || 0);
    const newPerLocationMap = reportMetrics.newPerLocationMap || {};
    const recurringPerLocationMap = reportMetrics.recurringPerLocationMap || {};

    const rawRecordByUserId = new Map();
    uniqueRecords.forEach(record => {
        const userId = Number(record['User ID']);
        if (Number.isFinite(userId) && !rawRecordByUserId.has(userId)) {
            rawRecordByUserId.set(userId, record);
        }
    });

    let newHealthPlanYes = 0;
    let newHealthPlanNo = 0;
    let newHealthPlanUnanswered = 0;
    newUserIds.forEach(userId => {
        const rawRecord = rawRecordByUserId.get(Number(userId));
        if (isHealthInsuranceYes(rawRecord)) {
            newHealthPlanYes++;
        } else if (isHealthInsuranceNo(rawRecord)) {
            newHealthPlanNo++;
        } else {
            newHealthPlanUnanswered++;
        }
    });

    const totalNewRecurring = newCount + recurringCount;
    const totalNewHealthPlan = newHealthPlanYes + newHealthPlanNo + newHealthPlanUnanswered;

    const summaryPartRows = [
        { col1: 'Client Name', col2: clientName, col3: '', col4: '', col5: '' },
        { col1: 'Date Range', col2: dateRangeDisplay, col3: '', col4: '', col5: '' },
        { col1: '', col2: '', col3: '', col4: '', col5: '' },
        { col1: 'New', col2: newCount, col3: '', col4: '', col5: '' },
        { col1: 'Recurring', col2: recurringCount, col3: '', col4: '', col5: '' },
        { col1: 'Total', col2: totalNewRecurring, col3: '', col4: '', col5: '' },
        { col1: '', col2: '', col3: '', col4: '', col5: '' },
        { col1: '(New) Health Plan', col2: '', col3: '', col4: '', col5: '' },
        { col1: '  YES', col2: newHealthPlanYes, col3: '', col4: '', col5: '' },
        { col1: '  NO', col2: newHealthPlanNo, col3: '', col4: '', col5: '' },
        { col1: '  Unanswered', col2: newHealthPlanUnanswered, col3: '', col4: '', col5: '' },
        { col1: '  Total', col2: totalNewHealthPlan, col3: '', col4: '', col5: '' }
    ];

    if (!hasLocationFilter) {
        logger.warn(`No locations found for client_id ${client_id}; location breakdown will be empty.`);
    }

    const locationTableRows = [];
    locationTableRows.push({ col1: '', col2: '', col3: '', col4: '', col5: '' });

    let locationRowBuilder;
    if (parsedClientId === 1) {
        locationTableRows.push({ col1: '', col2: 'Location', col3: 'New' });
        locationRowBuilder = (loc, newAtLoc) => ({
            col1: '',
            col2: loc.name,
            col3: newAtLoc
        });
    } else {
        locationTableRows.push({ col1: '', col2: 'Location', col3: 'New', col4: 'Recurring', col5: 'Totals' });
        locationRowBuilder = (loc, newAtLoc, recurringAtLoc, totalAtLoc) => ({
            col1: '',
            col2: loc.name,
            col3: newAtLoc,
            col4: recurringAtLoc,
            col5: totalAtLoc
        });
    }

    let totalNewByLocation = 0;
    let totalRecurringByLocation = 0;
    let grandTotalByLocation = 0;

    if (allClientLocations.length > 0) {
        allClientLocations.forEach(loc => {
            const newAtLoc = Number(newPerLocationMap[loc.id] || 0);
            const recurringAtLoc = Number(recurringPerLocationMap[loc.id] || 0);
            const totalAtLoc = newAtLoc + recurringAtLoc;

            if (parsedClientId === 1) {
                locationTableRows.push(locationRowBuilder(loc, newAtLoc));
            } else {
                locationTableRows.push(locationRowBuilder(loc, newAtLoc, recurringAtLoc, totalAtLoc));
            }

            totalNewByLocation += newAtLoc;
            totalRecurringByLocation += recurringAtLoc;
            grandTotalByLocation += totalAtLoc;
        });

        if (parsedClientId === 1) {
            locationTableRows.push({
                col1: '',
                col2: 'TOTAL',
                col3: totalNewByLocation
            });
        } else {
            locationTableRows.push({
                col1: '',
                col2: 'TOTAL',
                col3: totalNewByLocation,
                col4: totalRecurringByLocation,
                col5: grandTotalByLocation
            });
        }
    }

    const allCsvRows = summaryPartRows.concat(locationTableRows);

    const emailReportData = {
        clientName: clientName,
        dateRangeDisplay: dateRangeDisplay,
        newCount: newCount,
        recurringCount: recurringCount,
        totalNewRecurring: totalNewRecurring,
        newHealthPlanYes: newHealthPlanYes,
        newHealthPlanNo: newHealthPlanNo,
        newHealthPlanUnanswered: newHealthPlanUnanswered,
        totalNewHealthPlan: totalNewHealthPlan,
        locations: allClientLocations,
        newPerLocationMap: newPerLocationMap,
        recurringPerLocationMap: recurringPerLocationMap,
        totalNewByLocation: totalNewByLocation,
        totalRecurringByLocation: totalRecurringByLocation,
        grandTotalByLocation: grandTotalByLocation,
        clientId: client_id
    };

    const summaryWorkbook = XLSX.utils.book_new();
    const summaryData = [];

    if (parsedClientId === 1) {
        allCsvRows.forEach(row => {
            summaryData.push([
                row.col1 !== undefined && row.col1 !== null ? row.col1 : '',
                row.col2 !== undefined && row.col2 !== null ? row.col2 : '',
                row.col3 !== undefined && row.col3 !== null ? row.col3 : 0
            ]);
        });
    } else {
        allCsvRows.forEach(row => {
            summaryData.push([
                row.col1 !== undefined && row.col1 !== null ? row.col1 : '',
                row.col2 !== undefined && row.col2 !== null ? row.col2 : '',
                row.col3 !== undefined && row.col3 !== null ? row.col3 : 0,
                row.col4 !== undefined && row.col4 !== null ? row.col4 : 0,
                row.col5 !== undefined && row.col5 !== null ? row.col5 : 0
            ]);
        });
    }

    const summaryWorksheet = XLSX.utils.aoa_to_sheet(summaryData);

    const setBold = (cellAddress) => {
        if (!summaryWorksheet[cellAddress]) { return; }
        summaryWorksheet[cellAddress].s = {
            font: { bold: true }
        };
    };

    setBold('B2');
    setBold('B4');
    setBold('B6');
    setBold('B9');

    const headerRowIndex = summaryPartRows.length + 2;
    const firstDataRowIndex = headerRowIndex + 1;
    const totalRowIndex = summaryPartRows.length + locationTableRows.length;

    if (parsedClientId === 1) {
        setBold(`B${headerRowIndex}`);
        setBold(`C${headerRowIndex}`);
    } else {
        setBold(`B${headerRowIndex}`);
        setBold(`C${headerRowIndex}`);
        setBold(`D${headerRowIndex}`);
        setBold(`E${headerRowIndex}`);
    }

    const newColumnLetter = 'C';
    for (let rowIdx = firstDataRowIndex; rowIdx < totalRowIndex; rowIdx++) {
        const cellAddress = `${newColumnLetter}${rowIdx}`;
        const cell = summaryWorksheet[cellAddress];
        if (cell && Number(cell.v) > 0) {
            setBold(cellAddress);
        }
    }
    setBold(`${newColumnLetter}${totalRowIndex}`);

    const range = XLSX.utils.decode_range(summaryWorksheet['!ref']);
    const colWidths = [];

    for (let C = range.s.c; C <= range.e.c; ++C) {
        let maxWidth = 10;
        for (let R = range.s.r; R <= range.e.r; ++R) {
            const cellAddress = XLSX.utils.encode_cell({ r: R, c: C });
            const cell = summaryWorksheet[cellAddress];
            if (cell && cell.v) {
                const cellValue = cell.v.toString();
                const cellWidth = cellValue.length + 2;
                if (cellWidth > maxWidth) {
                    maxWidth = cellWidth;
                }
            }
        }
        colWidths.push({ wch: maxWidth });
    }

    summaryWorksheet['!cols'] = colWidths;

    XLSX.utils.book_append_sheet(summaryWorkbook, summaryWorksheet, 'Summary');

    const excelBuffer = XLSX.write(summaryWorkbook, { bookType: 'xlsx', type: 'buffer', cellStyles: true });

    return { excelBuffer: excelBuffer, emailReportData: emailReportData, newUserIds: newUserIds };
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
