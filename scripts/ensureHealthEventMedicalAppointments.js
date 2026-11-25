'use strict';

const { readHealthEventConfiguration } = require('../api/services/healthEventConfigurationCopy');
const { hasEventEnded } = require('../api/services/healthEventPublicHome');

function onlyMatch(rows, description) {
  if (rows.length > 1) throw new Error(`Ambiguous ${description}`);
  return rows[0];
}

/** Called inside the migration's transaction. The public form filters slots by the exact key and date. */
async function ensureMedicalAppointments(connection, slug, serviceKey) {
  const [[event]] = await connection.query('SELECT id, enabled, end_date, timezone FROM health_event WHERE slug = ? FOR UPDATE', [slug]);
  if (!event || event.enabled !== 'Y' || hasEventEnded(event)) return { skipped: 'event unavailable' };

  const { forms, questions, options, slots } = await readHealthEventConfiguration(connection, event.id, { lock: true });
  const dates = [...new Set(slots.filter(slot => slot.enabled === 'Y' && slot.service_key === serviceKey).map(slot => slot.slot_date))].sort();
  if (!dates.length) return { skipped: 'no enabled medical slots' };

  const formIds = new Set(forms.filter(f => f.enabled === 'Y' && f.audience === 'beneficiary').map(f => f.id));
  const formQuestions = questions.filter(q => formIds.has(q.form_id)).map(q => ({
    ...q, config: typeof q.config_json === 'string' ? JSON.parse(q.config_json) : q.config_json
  }));
  const changes = [];
  for (const date of dates) {
    const parent = onlyMatch(formQuestions.filter(q => q.enabled === 'Y' && q.maps_to === 'priority_service' && q.config?.event_date === date), `priority question for ${date}`);
    const dateParent = formQuestions.find(q => parent && q.id === parent.depends_on_question_id && q.maps_to === 'attend_date' && q.enabled === 'Y');
    const dateOption = options.find(o => dateParent && o.question_id === dateParent.id && o.id === parent.depends_on_option_id && o.enabled === 'Y');
    if (parent?.question_type !== 'single' || dateOption?.event_date !== date) throw new Error(`Missing reachable priority question for ${date}`);

    const choices = options.filter(o => o.question_id === parent.id);
    const choice = onlyMatch(choices.filter(o => o.service_key === serviceKey || o.name_en === serviceKey), `medical option for ${date}`);
    const appointment = onlyMatch(formQuestions.filter(q => q.question_type === 'appointment' && q.config?.event_date === date && q.config?.service_key === serviceKey), `medical appointment for ${date}`);
    if (appointment && (!choice || appointment.form_id !== parent.form_id || appointment.depends_on_question_id !== parent.id || appointment.depends_on_option_id !== choice.id)) {
      throw new Error(`Existing medical appointment has a different dependency for ${date}`);
    }
    if (choice?.enabled === 'N' || appointment?.enabled === 'N') continue;
    if (choice?.service_key && choice.service_key !== serviceKey) throw new Error(`Existing medical option has a different service key for ${date}`);
    let choiceId = choice?.id;
    if (!choice) {
      const [insert] = await connection.query(
        `INSERT INTO health_event_question_option (question_id, name_en, name_es, service_key, sort_order)
         VALUES (?, ?, ?, ?, ?)`,
        [parent.id, 'Primary Care', 'Atención primaria', serviceKey, Math.max(0, ...choices.map(o => o.sort_order)) + 1]);
      choiceId = insert.insertId;
      changes.push(`added medical option for ${date}`);
    }

    if (!appointment) {
      // Active choices are exclusive. Using a sibling's order keeps this question alongside other
      // appointment pickers without moving any client-authored questions in the registration form.
      const siblings = formQuestions.filter(q => q.enabled === 'Y' && q.question_type === 'appointment' && q.depends_on_question_id === parent.id);
      const order = Math.max(parent.sort_order, ...siblings.map(q => q.sort_order));
      await connection.query(
        `INSERT INTO health_event_question (form_id, question_type, name_en, name_es, required, config_json,
           depends_on_question_id, depends_on_option_id, sort_order) VALUES (?, 'appointment', ?, ?, 'Y', ?, ?, ?, ?)`,
        [parent.form_id, 'Medical appointment', 'Turno médico', JSON.stringify({ service_key: serviceKey, event_date: date, requires_medical_service: true }), parent.id, choiceId, order]);
      changes.push(`linked medical slots for ${date}`);
    } else if (appointment.config.requires_medical_service == null) {
      await connection.query('UPDATE health_event_question SET config_json = ? WHERE id = ?', [
        JSON.stringify({ ...appointment.config, requires_medical_service: true }), appointment.id]);
      changes.push(`enabled medical service question for ${date}`);
    }
  }
  return { status: changes.length ? 'applied' : 'unchanged', dates, changes };
}

module.exports = { ensureMedicalAppointments };
