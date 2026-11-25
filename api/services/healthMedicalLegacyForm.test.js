'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { withLegacyMedicalQuestions, decodeLegacyMedicalAnswers } = require('./healthMedicalLegacyForm');
const { medicalServiceForBooking } = require('../utils/healthMedicalService');

const slot = { id: 24, service_key: 'hc', slot_date: '2026-12-10', requires_medical_service: true };
const appointment = { id: 8, question_type: 'appointment', config_json: { service_key: 'hc' } };
const form = { id: 3, questions: [appointment] };

test('only selectable medical slots get a required bilingual choice controlled by the selected slot', () => {
  const slots = [slot, { ...slot, id: 25, requires_medical_service: false },
    { ...slot, id: 26, enabled: 'N' }, { ...slot, id: 27, service_key: 'vision' }];
  const [enriched] = withLegacyMedicalQuestions([form], slots);
  assert.equal(enriched.questions.length, 2);
  const [parent, child] = enriched.questions;
  assert.equal(parent, appointment);
  assert.equal(child.id, -24);
  assert.equal(child.depends_on_question_id, parent.id);
  assert.equal(child.depends_on_option_id, slot.id);
  assert.equal(child.question_type, 'single');
  assert.equal(child.required, 'Y');
  assert.deepEqual(child.options.map(o => [o.id, o.name_en, o.name_es]), [
    [1, 'General Health Consultation', 'Consulta de salud general'],
    [2, 'Flu Shot', 'Vacuna contra la gripe'],
    [3, 'Child Immunization', 'Vacunación infantil']
  ]);
  assert.deepEqual(form.questions, [appointment]);
});

test('overlapping appointment filters keep unique controls and decode either path for the same slot', () => {
  const broad = { ...appointment, id: 9, config_json: null };
  const wrongDate = { ...appointment, id: 10, config_json: { service_key: 'hc', event_date: '2026-12-11' } };
  const forms = [form, { id: 4, questions: [broad, wrongDate] }];
  const [first, second] = withLegacyMedicalQuestions(forms, [slot]);
  assert.equal(second.questions.length, 3);
  const virtualIds = [first.questions[1].id, second.questions[1].id];
  assert.notEqual(virtualIds[0], virtualIds[1]);
  assert.equal(second.questions[1].depends_on_question_id, broad.id);
  const original = { question_id: 31, answer: 2 };
  for (const id of virtualIds) {
    const decoded = decodeLegacyMedicalAnswers([original, { question_id: id, answer: 3 }], [{ slot_id: 24 }]);
    assert.deepEqual(decoded, { answers: [original], appointments: [{ slot_id: 24, medical_service: 'child_immunization' }] });
  }
  const conflict = virtualIds.map((question_id, i) => ({ question_id, answer: i + 1 }));
  const [booking] = decodeLegacyMedicalAnswers(conflict, [{ slot_id: 24 }]).appointments;
  assert.throws(() => medicalServiceForBooking(slot, booking.medical_service), { code: 'INVALID_MEDICAL_SERVICE' });
});

test('answers only apply to the booked slot and a direct service is authoritative', () => {
  const existing = { slot_id: 24, medical_service: 'general_health_consultation' };
  const other = { slot_id: 25 };
  const decoded = decodeLegacyMedicalAnswers([{ question_id: -24, answer: 2 }], [existing, other]);
  assert.deepEqual(decoded, { answers: [], appointments: [existing, other] });
  const invalid = decodeLegacyMedicalAnswers([{ question_id: -24, answer: 99 }], [{ slot_id: 24 }]);
  assert.throws(() => medicalServiceForBooking(slot, invalid.appointments[0].medical_service), { code: 'INVALID_MEDICAL_SERVICE' });
});
