import { studioHeaders } from './api';
import { parseBlock } from '../core/sse.js';

export { parseBlock };

/**
 * Reads the server-sent events of `url` with fetch (an EventSource cannot send the headers of the studio):
 * `onEvent({ id, event, data })` for each one, until `signal` aborts or the server ends the stream. The comments
 * (heartbeats) are skipped. Returns a promise of how the stream ended.
 */
export async function readEvents(url, { signal, onEvent, onOpen, headers = {} }) {
  const res = await fetch(url, {
    credentials: 'include',
    signal,
    headers: { ...studioHeaders(), Accept: 'text/event-stream', ...headers },
  });
  if (!res.ok) {
    const text = await res.text();
    let message = text;
    try {
      const json = JSON.parse(text);
      message = json.error_description || json.error || text;
    } catch (e) {}
    const error = new Error(`${res.status} - ${message}`);
    error.status = res.status;
    throw error;
  }
  if (onOpen) onOpen();
  const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = '';
  for (;;) {
    const { value, done } = await reader.read();
    if (done) return 'closed';
    buffer += value;
    const blocks = buffer.split(/\r?\n\r?\n/);
    buffer = blocks.pop();
    blocks.forEach((block) => {
      const event = parseBlock(block);
      if (event) onEvent(event);
    });
  }
}

/** the json of the data of an event, or its text */
export function dataOf(event) {
  try {
    return JSON.parse(event.data);
  } catch (e) {
    return event.data;
  }
}
