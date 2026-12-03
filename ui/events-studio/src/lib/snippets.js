// The code a caller of a channel writes: one snippet per language, for each thing a channel serves (see the
// events gateway, plugins/gateway.scala, and its documentation page).

export const LANGUAGES = { curl: 'curl', js: 'JavaScript', python: 'Python' };

// the bearer of an api key of the workspace (API Keys page)
const KEY = 'YOUR_API_KEY';

function auth(workspace) {
  return workspace.settings && workspace.settings.keys_required !== false;
}

export const ENDPOINTS = [
  {
    id: 'publish',
    operation: 'publish',
    method: 'POST',
    path: (name) => `/channels/${name}/events`,
    title: 'Publish an event',
    summary: 'The body is the data of an event (its attributes in ce- headers), a structured CloudEvent, a batch, or one event per line. One result per event, once the broker took it.',
  },
  {
    id: 'consume',
    operation: 'subscribe',
    method: 'GET',
    path: (name) => `/channels/${name}/events`,
    title: 'Consume as newline-delimited JSON',
    summary: 'One CloudEvent per line, for as long as the connection stays open (or x-ca-event-broker-opts-take / -duration).',
  },
  {
    id: 'sse',
    operation: 'subscribe',
    method: 'GET',
    path: (name) => `/channels/${name}/events`,
    title: 'Consume as server-sent events',
    summary: 'With Accept: text/event-stream. A client coming back with Last-Event-ID resumes where it stopped, where the broker replays.',
  },
  {
    id: 'ws',
    operation: 'publish',
    alsoFor: 'subscribe',
    method: 'WS',
    path: (name) => `/channels/${name}/ws`,
    title: 'Publish and consume over a websocket',
    summary: 'What the client sends is published, what the channel delivers is sent. ?mode=publish or ?mode=subscribe for one side only.',
  },
  {
    id: 'request',
    operation: 'request',
    method: 'POST',
    path: (name) => `/channels/${name}/request`,
    title: 'Request reply',
    summary: 'The body goes out as an event; the response is the data of the event replying to it.',
  },
];

/** the endpoints a channel serves */
export const endpointsOf = (channel) =>
  ENDPOINTS.filter((e) => (channel.operations || []).includes(e.operation) || (e.alsoFor && (channel.operations || []).includes(e.alsoFor)));

export function snippetsOf(endpoint, workspace, channel) {
  const url = `${workspace.base_url}${endpoint.path(channel.name)}`;
  const withKey = auth(workspace);
  const curlAuth = withKey ? ` \\\n  -H 'Authorization: Bearer ${KEY}'` : '';
  const jsAuth = withKey ? `\n    Authorization: 'Bearer ${KEY}',` : '';
  // the headers of a python call: the bearer, then what the call adds
  const py = (extra = {}) => {
    const all = { ...(withKey ? { Authorization: `Bearer ${KEY}` } : {}), ...extra };
    const entries = Object.entries(all);
    return entries.length ? `, headers={${entries.map(([k, v]) => `'${k}': '${v}'`).join(', ')}}` : '';
  };
  const wsUrl = url.replace(/^http/, 'ws');
  switch (endpoint.id) {
    case 'publish':
      return {
        curl: `curl -X POST '${url}'${curlAuth} \\\n  -H 'Content-Type: application/json' \\\n  -H 'ce-type: com.example.order.created' \\\n  -d '{"id": 42, "total": 99.9}'`,
        js: `const res = await fetch('${url}', {\n  method: 'POST',\n  headers: {${jsAuth}\n    'Content-Type': 'application/json',\n    'ce-type': 'com.example.order.created',\n  },\n  body: JSON.stringify({ id: 42, total: 99.9 }),\n});\nconsole.log(await res.text());`,
        python: `import requests\n\nres = requests.post(\n    '${url}',\n    json={'id': 42, 'total': 99.9}${py({ 'ce-type': 'com.example.order.created' })},\n)\nprint(res.text)`,
      };
    case 'consume':
      return {
        curl: `curl -N '${url}'${curlAuth}`,
        js: `const res = await fetch('${url}', {\n  headers: {${jsAuth}\n  },\n});\nconst reader = res.body.pipeThrough(new TextDecoderStream()).getReader();\nlet buffer = '';\nfor (;;) {\n  const { value, done } = await reader.read();\n  if (done) break;\n  buffer += value;\n  const lines = buffer.split('\\n');\n  buffer = lines.pop();\n  lines.filter(Boolean).forEach((line) => console.log(JSON.parse(line)));\n}`,
        python: `import json, requests\n\nwith requests.get('${url}', stream=True${py()}) as res:\n    for line in res.iter_lines():\n        if line:\n            print(json.loads(line))`,
      };
    case 'sse':
      return {
        curl: `curl -N '${url}'${curlAuth} \\\n  -H 'Accept: text/event-stream'`,
        js: withKey
          ? `// EventSource cannot send an Authorization header: in a browser, read the stream with fetch\nconst res = await fetch('${url}', {\n  headers: {${jsAuth}\n    Accept: 'text/event-stream',\n  },\n});\nconst reader = res.body.pipeThrough(new TextDecoderStream()).getReader();\nfor (;;) {\n  const { value, done } = await reader.read();\n  if (done) break;\n  console.log(value);\n}`
          : `const source = new EventSource('${url}');\nsource.onmessage = (e) => console.log(JSON.parse(e.data));\n// one listener per event type works too\nsource.addEventListener('com.example.order.created', (e) => console.log(e.data));`,
        python: `import requests\n\nwith requests.get('${url}', stream=True${py({ Accept: 'text/event-stream' })}) as res:\n    for line in res.iter_lines():\n        if line.startswith(b'data: '):\n            print(line[6:].decode())`,
      };
    case 'ws':
      return {
        curl: `# websocat (https://github.com/vi/websocat)\nwebsocat${withKey ? ` -H 'Authorization: Bearer ${KEY}'` : ''} '${wsUrl}'`,
        js: `// a browser cannot set headers on a websocket: from node, or behind a route without keys\nconst ws = new WebSocket('${wsUrl}'${withKey ? `, { headers: { Authorization: 'Bearer ${KEY}' } }` : ''});\nws.onmessage = (e) => console.log(JSON.parse(e.data));\nws.onopen = () => ws.send(JSON.stringify({ id: 42, total: 99.9 }));`,
        python: `import asyncio, websockets\n\nasync def main():\n    headers = {${withKey ? `'Authorization': 'Bearer ${KEY}'` : ''}}\n    async with websockets.connect('${wsUrl}', additional_headers=headers) as ws:\n        await ws.send('{"id": 42, "total": 99.9}')\n        async for message in ws:\n            print(message)\n\nasyncio.run(main())`,
      };
    case 'request':
      return {
        curl: `curl -X POST '${url}'${curlAuth} \\\n  -H 'Content-Type: application/json' \\\n  -d '{"sku": "ABC-123", "quantity": 2}'`,
        js: `const res = await fetch('${url}', {\n  method: 'POST',\n  headers: {${jsAuth}\n    'Content-Type': 'application/json',\n  },\n  body: JSON.stringify({ sku: 'ABC-123', quantity: 2 }),\n});\nconsole.log(res.status, await res.text());`,
        python: `import requests\n\nres = requests.post('${url}', json={'sku': 'ABC-123', 'quantity': 2}${py()})\nprint(res.status_code, res.text)`,
      };
    default:
      return { curl: '' };
  }
}
