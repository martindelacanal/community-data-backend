'use strict';

const { medicalServiceLabel } = require('../utils/healthMedicalService');

// These numeric choices are sent back by already-installed mobile clients.
const serviceByOption = new Map([
  [1, 'general_health_consultation'],
  [2, 'flu_shot'],
  [3, 'child_immunization']
]);
const slotIdRange = 2 ** 32; // A MySQL INT slot ID fits within one range.

function withLegacyMedicalQuestions(forms, slots) {
  const occurrences = new Map();
  const options = Array.from(serviceByOption, ([id, code]) => ({
    id, name_en: medicalServiceLabel(code, 'en'), name_es: medicalServiceLabel(code, 'es'),
    is_other: 'N', sort_order: id
  }));
  return forms.map(form => ({
    ...form,
    questions: form.questions.flatMap(question => {
      if (question.question_type !== 'appointment') return [question];
      const { service_key, event_date } = question.config_json || {};
      const matches = slots.filter(slot => slot.requires_medical_service && slot.enabled !== 'N'
        && (!service_key || service_key === slot.service_key) && (!event_date || event_date === slot.slot_date));
      return [question, ...matches.map(slot => {
        // If two appointment questions offer the same slot, both need an independently
        // addressable control. The remainder still identifies the booked slot on POST.
        const occurrence = occurrences.get(slot.id) || 0;
        occurrences.set(slot.id, occurrence + 1);
        return {
          id: -(slot.id + occurrence * slotIdRange), form_id: form.id, question_type: 'single',
          name_en: 'Which service would you like for this appointment?',
          name_es: '¿Qué servicio deseas para este turno?',
          help_en: null, help_es: null, required: 'Y', allow_other: 'N', maps_to: null, config_json: null,
          depends_on_question_id: question.id, depends_on_option_id: slot.id, sort_order: question.sort_order, options
        };
      })];
    })
  }));
}

function decodeLegacyMedicalAnswers(answers, appointments) {
  const selected = new Map();
  const formAnswers = answers.filter(answer => {
    const id = answer?.question_id;
    if (!Number.isSafeInteger(id) || id >= 0) return true;
    const slotId = -id % slotIdRange;
    const service = serviceByOption.get(answer.answer);
    // Leave invalid or contradictory selections for the normal booking validator.
    if (!service || (selected.has(slotId) && selected.get(slotId) !== service)) selected.set(slotId, false);
    else selected.set(slotId, service);
    return false;
  });
  return {
    answers: formAnswers,
    appointments: appointments.map(appointment => {
      const slotId = Number(appointment?.slot_id);
      if (appointment?.medical_service != null || !selected.has(slotId)) return appointment;
      return { ...appointment, medical_service: selected.get(slotId) };
    })
  };
}

module.exports = { withLegacyMedicalQuestions, decodeLegacyMedicalAnswers };
