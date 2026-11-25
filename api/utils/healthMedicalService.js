'use strict';

const labels = new Map([
  ['general_health_consultation', { en: 'General Health Consultation', es: 'Consulta de salud general' }],
  ['flu_shot', { en: 'Flu Shot', es: 'Vacuna contra la gripe' }],
  ['child_immunization', { en: 'Child Immunization', es: 'Vacunación infantil' }]
]);

// Shared by the form, booking validation and the admin report. The slot table
// is aliased as s. A service key identifies a group only within its own event.
const medicalServiceRequiredSql = `EXISTS (
  SELECT 1 FROM health_event_form f JOIN health_event_question q ON q.form_id = f.id
  WHERE f.health_event_id = s.health_event_id AND f.audience = 'beneficiary' AND f.enabled = 'Y'
    AND q.question_type = 'appointment' AND q.enabled = 'Y'
    AND JSON_CONTAINS(q.config_json, 'true', '$.requires_medical_service')
    AND JSON_UNQUOTE(JSON_EXTRACT(q.config_json, '$.service_key')) = s.service_key
    AND (COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(q.config_json, '$.event_date')), 'null'), '') = ''
      OR JSON_UNQUOTE(JSON_EXTRACT(q.config_json, '$.event_date')) = DATE_FORMAT(s.slot_date, '%Y-%m-%d'))
)`;

function medicalServiceLabel(code, language) {
  return labels.get(code)?.[language === 'es' ? 'es' : 'en'] || '';
}

function medicalServiceForBooking(slot, code) {
  const required = Boolean(slot.requires_medical_service);
  if (code == null || code === '') {
    if (!required) return null;
    throw Object.assign(new Error('MEDICAL_SERVICE_REQUIRED'), { code: 'MEDICAL_SERVICE_REQUIRED', slot_id: slot.id });
  }
  if (!required || !labels.has(code)) {
    throw Object.assign(new Error('INVALID_MEDICAL_SERVICE'), { code: 'INVALID_MEDICAL_SERVICE', slot_id: slot.id });
  }
  return code;
}

module.exports = {
  medicalServiceRequiredSql, medicalServiceLabel, medicalServiceForBooking, medicalServiceCodes: [...labels.keys()]
};
