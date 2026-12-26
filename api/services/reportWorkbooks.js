// Shared by the scheduler and the explicit manual report command. Importing
// these workbook builders must never open a listener or start scheduled jobs.
const mysqlConnection = require('../connection/connection');
const logger = require('../utils/logger');
const moment = require('moment-timezone');
const XLSX = require('xlsx-js-style');
const { getParticipantRegisterSummary } = require('./participantRegistrationMetrics');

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

module.exports = { getNewRegistrationsExcel, getNewRegistrationsWithoutHealthInsuranceExcel, getSummaryExcel };
