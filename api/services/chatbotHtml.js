'use strict';

const { parse } = require('parse5');

const excluded = new Set(['head', 'script', 'style', 'noscript', 'iframe', 'svg', 'nav', 'footer', 'form', 'template']);
const blocks = new Set(['p', 'div', 'li', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'section', 'article', 'summary', 'details', 'dt', 'dd', 'blockquote', 'figcaption']);
const attr = (node, name) => node.attrs?.find(a => a.name === name)?.value;
const isMain = node => node.tagName === 'main' || attr(node, 'role') === 'main';
const inline = text => text.replace(/\s+/g, ' ').trim();
const clean = text => text.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, '').replace(/[ \t]+/g, ' ').replace(/ *\n\s*/g, '\n').trim();

// Keep traversal iterative even for deeply nested imported HTML. Skipping a
// parent excludes its entire subtree, including nested controls and landmarks.
function walk(root, panels, enter, leave) {
  const stack = [{ node: root, index: -1, inContent: false }];
  while (stack.length) {
    const frame = stack.at(-1);
    const { node } = frame;
    if (frame.index === -1) {
      const tag = node.tagName;
      const hidden = attr(node, 'hidden') !== undefined || attr(node, 'aria-hidden')?.toLowerCase() === 'true';
      if (excluded.has(tag) || (hidden && !panels?.has(attr(node, 'id'))) || (tag === 'header' && !frame.inContent)) {
        stack.pop();
        continue;
      }
      if (isMain(node) || tag === 'section' || tag === 'article') frame.inContent = true;
      enter(node);
      frame.index = 0;
    }
    const next = node.childNodes?.[frame.index++];
    if (next) stack.push({ node: next, index: -1, inContent: frame.inContent });
    else {
      leave(node);
      stack.pop();
    }
  }
}

function render(root, panels) {
  const parts = [];
  const tables = [];
  const block = node => blocks.has(node.tagName) || (node.tagName === 'button' && attr(node, 'aria-expanded') !== undefined);
  walk(root, panels, node => {
    const tag = node.tagName;
    if (node.nodeName === '#text') parts.push(node.value);
    if (block(node) || tag === 'br') parts.push('\n');
    if (tag === 'table') tables.push({ rows: [], simple: true });
    const table = tables.at(-1);
    if (!table) return;
    if (tag === 'tr') table.row = { cells: [], headings: true };
    if (table.row && (tag === 'th' || tag === 'td')) {
      table.cellStart = parts.length;
      if (tag === 'td') table.row.headings = false;
      if (attr(node, 'colspan') !== undefined || attr(node, 'rowspan') !== undefined) table.simple = false;
    }
  }, node => {
    const tag = node.tagName;
    if (block(node)) parts.push('\n');
    const table = tables.at(-1);
    if (!table) return;
    if (table.row && (tag === 'td' || tag === 'th')) {
      table.row.cells.push(inline(parts.splice(table.cellStart).join('')));
    }
    if (tag === 'tr' && table.row) {
      table.rows.push(table.row);
      table.row = null;
    }
    if (tag === 'table') {
      // Repeat simple column headings so a row can be retrieved on its own.
      const headings = table.simple && table.rows[0]?.headings ? table.rows[0].cells : [];
      for (const { cells } of table.rows) {
        const values = cells.map((value, i) => {
          const label = cells !== headings && cells.length === headings.length && headings[i];
          return label && label.length <= 100 ? label + ': ' + value : value;
        });
        parts.push('\n', values.join(' | '), '\n');
      }
      tables.pop();
    }
  });
  return clean(parts.join(''));
}

function extractHtml(html, preferMain = true) {
  const doc = parse(html);
  const roots = [];
  const controls = new Set();
  const mainControls = new Set();
  let depth = 0;
  let heading;
  walk(doc, null, node => {
    if (isMain(node) && depth++ === 0) roots.push(node);
    if (node.tagName === 'h1' && !heading) heading = node;
    if ((node.tagName === 'button' || attr(node, 'role') === 'button') && attr(node, 'aria-expanded') !== undefined) {
      for (const id of (attr(node, 'aria-controls') || '').split(/\s+/)) {
        if (id) (depth ? mainControls : controls).add(id);
      }
    }
  }, node => { if (isMain(node)) depth--; });
  const head = doc.childNodes.find(n => n.tagName === 'html')?.childNodes.find(n => n.tagName === 'head');
  const title = head?.childNodes.find(n => n.tagName === 'title')?.childNodes[0]?.value;
  const text = preferMain && roots.length
    ? roots.map(node => render(node, mainControls)).join('\n')
    : render(doc, new Set([...controls, ...mainControls]));
  return { text, title: (heading && render(heading, null)) || title };
}

function plain(value) {
  const raw = String(value || '');
  return /[<&]/.test(raw) ? extractHtml(raw, false).text : clean(raw);
}

module.exports = { extractHtml, plain };
