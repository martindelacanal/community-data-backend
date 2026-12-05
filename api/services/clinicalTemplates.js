'use strict';
const catalog = require('../data/clinical-templates.v2.json');
const byId = new Map(catalog.templates.map(template => [template.id, template]));
const fields = template => template.sections.flatMap(section => section.fields);
// Older clients render every entry in fields. Only history views need retired definitions.
const publicCatalog = {
  ...catalog,
  templates: catalog.templates.map(template => ({
    ...template,
    sections: template.sections.map(section => ({
      ...section,
      fields: section.fields.filter(field => !field.retired),
      retired_fields: section.fields.filter(field => field.retired)
    }))
  }))
};
const screeningFields = byId.get('federal-consult-v2').sections.find(section => section.id === 'report_screening').fields;
function templateFor(specialty, data) {
  if (data?.template_version !== 2) return null;
  const template = byId.get(data.template_id);
  return template?.specialty === specialty && template.version === 2 ? template : null;
}
function readyToFinalize(specialty, data) {
  if (data?.template_version === undefined) return !!data && typeof data === 'object' && !Array.isArray(data);
  const template = templateFor(specialty, data);
  return !!template && template.required_to_finalize.every(key => typeof data.template_fields?.[key] === 'string' && data.template_fields[key].trim());
}
function sameTemplate(before, after) {
  return (before.template_version||1)===(after.template_version||1) && before.template_id===after.template_id;
}
module.exports = {catalog, publicCatalog, fields, screeningFields, templateFor, readyToFinalize, sameTemplate};
