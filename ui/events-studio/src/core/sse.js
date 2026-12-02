// Reading server-sent events, with nothing of the browser: the console reads them (lib/sse.js), the tests too.

/** one server-sent event out of its lines, none for a comment */
export function parseBlock(block) {
  const out = { id: null, event: 'message', data: [] };
  let any = false;
  block.split(/\r?\n/).forEach((line) => {
    if (!line || line.startsWith(':')) return;
    const idx = line.indexOf(':');
    const field = idx === -1 ? line : line.substring(0, idx);
    const value = idx === -1 ? '' : line.substring(idx + 1).replace(/^ /, '');
    if (field === 'data') {
      out.data.push(value);
      any = true;
    } else if (field === 'id') out.id = value;
    else if (field === 'event') out.event = value;
  });
  return any ? { id: out.id, event: out.event, data: out.data.join('\n') } : null;
}

