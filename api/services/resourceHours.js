'use strict';

const moment = require('moment-timezone');

function resourceClock(instant = Date.now()) {
  const local = moment.tz(instant, 'America/Los_Angeles');
  return { day: local.day(), previousDay: (local.day() + 6) % 7, time: local.format('HH:mm:ss') };
}

// Use the same Pacific instant for the count, page and status on every card.
// An overnight shift after midnight belongs to the previous day's schedule.
function openResourceFilter({ day, previousDay, time }) {
  return {
    sql: `EXISTS (SELECT 1 FROM resource_schedules rs
       WHERE rs.resource_id = tr.id AND rs.is_open = 1
         AND ((rs.day_of_week = ? AND rs.open_time <= ?
               AND (rs.close_time >= ? OR rs.open_time > rs.close_time))
           OR (rs.day_of_week = ? AND rs.open_time > rs.close_time AND rs.close_time >= ?)))`,
    params: [day, time, time, previousDay, time]
  };
}

function displayTime(time) {
  const [hour, minute] = time.split(':').map(Number);
  return `${hour % 12 || 12}:${String(minute).padStart(2, '0')} ${hour < 12 ? 'AM' : 'PM'}`;
}

function calculateCurrentStatus(schedules, language = 'en', clock = resourceClock()) {
  const active = day => schedules.find(s => s.dayOfWeek === day && s.isOpen && s.openTime && s.closeTime);
  const today = active(clock.day);
  const previous = active(clock.previousDay);
  const overnight = previous && previous.openTime > previous.closeTime && clock.time <= previous.closeTime;
  const schedule = overnight ? previous : today;
  const english = language === 'en';
  if (!schedule) {
    return {
      isOpen: false,
      currentStatus: english ? 'Closed today' : 'Cerrado hoy',
      todayHours: english ? 'Closed' : 'Cerrado'
    };
  }
  const { openTime, closeTime } = schedule;
  const isOpen = !!overnight || (clock.time >= openTime && (openTime > closeTime || clock.time <= closeTime));
  return {
    isOpen,
    currentStatus: isOpen ? (english ? 'Open now' : 'Abierto ahora') : (english ? 'Closed now' : 'Cerrado ahora'),
    todayHours: `${displayTime(openTime)} ${english ? 'to' : 'a'} ${displayTime(closeTime)}`
  };
}

module.exports = { calculateCurrentStatus, resourceClock, openResourceFilter };
