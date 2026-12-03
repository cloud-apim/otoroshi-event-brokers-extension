import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { ops, PERMISSIONS, routeOf } from '../src/core/ops.js';
import { parseBlock } from '../src/core/sse.js';

// the routes the studio admin api serves (studio/api.scala), as `METHOD /path` with `:params` named alike
const api = fs.readFileSync(path.resolve(import.meta.dirname, '../../../src/main/scala/com/cloud/apim/otoroshi/extensions/eventbrokers/studio/api.scala'), 'utf8');
const served = new Set([...api.matchAll(/route\("([A-Z]+)", "([^"]+)"/g)].map(([, method, p]) => `${method} ${p.replace(/:[a-z]+/g, ':p')}`));

test('every operation is a route the studio admin api serves', () => {
  Object.entries(ops).forEach(([name, op]) => {
    const key = `${op.method} /workspaces/:p${op.path}`.replace(/:[a-z]+/g, ':p');
    assert.ok(served.has(key), `${name}: ${key} is not served by studio/api.scala`);
  });
});

test('every route of a workspace is an operation', () => {
  const declared = new Set(Object.values(ops).map((op) => `${op.method} /workspaces/:p${op.path}`.replace(/:[a-z]+/g, ':p')));
  [...served].filter((r) => r.includes('/workspaces/:p')).forEach((r) => assert.ok(declared.has(r), `${r} has no operation in core/ops.js`));
});

test('every operation needs a known permission', () => {
  Object.entries(ops).forEach(([name, op]) => assert.ok(PERMISSIONS.includes(op.access), name));
});

test('the call of an operation: params in the path, query, body', () => {
  assert.deepEqual(routeOf('channels.update', 'ws1', { name: 'orders.v1', body: { a: 1 } }), { method: 'PUT', path: '/workspaces/ws1/channels/orders.v1', body: { a: 1 } });
  assert.equal(routeOf('connections.lag', 'ws1', { cid: 'c 1', query: { group: 'g', topic: null, x: false } }).path, '/workspaces/ws1/connections/c%201/_lag?group=g');
  assert.throws(() => routeOf('channels.get', 'ws1', {}), /needs 'name'/);
  assert.throws(() => routeOf('channels.get', 'ws1', { name: '..' }), /invalid/);
  assert.throws(() => routeOf('nope', 'ws1'), /unknown operation/);
});

test('server-sent events: data lines joined, comments skipped', () => {
  assert.deepEqual(parseBlock('id: 1\nevent: order\ndata: {"a":\ndata: 1}'), { id: '1', event: 'order', data: '{"a":\n1}' });
  assert.equal(parseBlock(': keep-alive'), null);
  assert.deepEqual(parseBlock('data: hello'), { id: null, event: 'message', data: 'hello' });
});
