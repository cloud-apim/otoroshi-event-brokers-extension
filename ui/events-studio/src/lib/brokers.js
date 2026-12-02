// What the studio knows of each kind of broker: the settings worth a field of their own (the rest is edited as
// json, and the backoffice has the complete form), and what a channel names there. Keys are the json keys of the
// settings of a connection (entities/settings.scala); a dotted key reaches into a nested object.

export const BROKERS = [
  {
    id: 'kafka',
    label: 'Kafka',
    fields: [
      { key: 'bootstrap_servers', label: 'Bootstrap servers', type: 'lines', placeholder: 'localhost:9092' },
      { key: 'security_protocol', label: 'Security protocol', type: 'select', options: ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'] },
      { key: 'sasl.mechanism', label: 'SASL mechanism', type: 'select', options: ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'] },
      { key: 'sasl.username', label: 'SASL username', type: 'text' },
      { key: 'sasl.password', label: 'SASL password', type: 'secret' },
      { key: 'default_topic', label: 'Default topic', type: 'text', placeholder: 'events' },
    ],
    target: { key: 'topic', label: 'Topic', placeholder: 'orders.v1' },
    group: true,
  },
  {
    id: 'rabbitmq',
    label: 'RabbitMQ',
    fields: [
      { key: 'addresses', label: 'Addresses', type: 'lines', placeholder: 'localhost:5672' },
      { key: 'virtual_host', label: 'Virtual host', type: 'text', placeholder: '/' },
      { key: 'username', label: 'Username', type: 'text' },
      { key: 'password', label: 'Password', type: 'secret' },
      { key: 'default_queue', label: 'Default queue', type: 'text', placeholder: 'events' },
    ],
    target: { key: 'queue', label: 'Queue', placeholder: 'orders' },
    extra: [
      { key: 'exchange', label: 'Exchange (publishing)', placeholder: 'amq.topic' },
      { key: 'routing_key', label: 'Routing key (publishing)', placeholder: 'orders.created' },
    ],
    group: false,
  },
  {
    id: 'pulsar',
    label: 'Pulsar',
    fields: [
      { key: 'service_url', label: 'Service url', type: 'text', placeholder: 'pulsar://localhost:6650' },
      { key: 'default_topic', label: 'Default topic', type: 'text', placeholder: 'events' },
    ],
    target: { key: 'topic', label: 'Topic', placeholder: 'persistent://public/default/orders' },
    group: true,
  },
  {
    id: 'redis',
    label: 'Redis',
    fields: [
      { key: 'uri', label: 'Uri', type: 'text', placeholder: 'redis://localhost:6379' },
      { key: 'mode', label: 'Mode', type: 'select', options: ['pubsub', 'streams'] },
      { key: 'username', label: 'Username', type: 'text' },
      { key: 'password', label: 'Password', type: 'secret' },
      { key: 'default_channel', label: 'Default channel (pub/sub)', type: 'text', placeholder: 'events' },
    ],
    // a stream in streams mode, a channel in pub/sub mode
    target: { key: 'channel', label: 'Channel or stream', placeholder: 'orders', streamsKey: 'stream' },
    group: true,
  },
  {
    id: 'mqtt',
    label: 'MQTT',
    fields: [
      { key: 'host', label: 'Host', type: 'text', placeholder: 'localhost' },
      { key: 'port', label: 'Port', type: 'number', placeholder: '1883' },
      { key: 'version', label: 'Version', type: 'select', options: ['5', '3'], number: true },
      { key: 'transport', label: 'Transport', type: 'select', options: ['tcp', 'websocket'] },
      { key: 'username', label: 'Username', type: 'text' },
      { key: 'password', label: 'Password', type: 'secret' },
      { key: 'default_topic', label: 'Default topic', type: 'text', placeholder: 'events' },
    ],
    target: { key: 'topic', label: 'Topic', placeholder: 'shop/orders/#' },
    group: true,
  },
  {
    id: 'artemis',
    label: 'ActiveMQ Artemis',
    fields: [
      { key: 'url', label: 'Url', type: 'text', placeholder: 'tcp://localhost:61616' },
      { key: 'username', label: 'Username', type: 'text' },
      { key: 'password', label: 'Password', type: 'secret' },
      { key: 'default_address', label: 'Default address', type: 'text', placeholder: 'events' },
      { key: 'default_routing_type', label: 'Default routing type', type: 'select', options: ['multicast', 'anycast'] },
    ],
    target: { key: 'address', label: 'Address', placeholder: 'orders' },
    group: true,
  },
];

export const brokerOf = (id) => BROKERS.find((b) => b.id === id) || BROKERS[0];

export const brokerLabel = (id) => (BROKERS.find((b) => b.id === id) || { label: id }).label;

/** the value at a dotted key of the settings */
export function getAt(obj, key) {
  return key.split('.').reduce((acc, k) => (acc === undefined || acc === null ? undefined : acc[k]), obj);
}

/** the settings with a dotted key set (a copy), `undefined` or '' removing it */
export function setAt(obj, key, value) {
  const parts = key.split('.');
  const copy = { ...(obj || {}) };
  let cursor = copy;
  parts.slice(0, -1).forEach((p) => {
    cursor[p] = { ...(cursor[p] || {}) };
    cursor = cursor[p];
  });
  const last = parts[parts.length - 1];
  if (value === undefined || value === '' || (Array.isArray(value) && value.length === 0)) delete cursor[last];
  else cursor[last] = value;
  return copy;
}

// the operations of a channel, as the gateway names them
export const OPERATIONS = [
  { value: 'publish', label: 'Publish', help: 'POST /channels/<name>/events, or the frames of a websocket' },
  { value: 'subscribe', label: 'Subscribe', help: 'GET /channels/<name>/events (ndjson, server-sent events), or a websocket' },
  { value: 'request', label: 'Request reply', help: 'POST /channels/<name>/request' },
];

// what a caller may set on a channel without the route saying so (the default policy of the plugins)
export const DEFAULT_OVERRIDES = ['take', 'drop', 'duration', 'format', 'heartbeat'];

export const STATE_KINDS = {
  connected: 'positive',
  connecting: 'warning',
  unavailable: 'negative',
  closed: '',
  unknown: '',
};
