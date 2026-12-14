'use strict';

const assert = require('node:assert/strict');
const { once } = require('node:events');

let Redis;
try {
  Redis = require('ioredis');
} catch (error) {
  if (error.code !== 'MODULE_NOT_FOUND' || !error.message.startsWith("Cannot find module 'ioredis'")) {
    throw error;
  }
  console.log('P1 unavailable');
  process.exit(0);
}

async function run() {
  const env = process.env;
  console.log('P1 version', require('ioredis/package.json').version);
  if (env.P1_MODE === 'probe') return;

  const key = env.P1_KEY;
  const timeout = Number(env.P1_TIMEOUT) * 1000;
  const port = Number(env.P1_PORT);
  assert.equal(env.P1_MODE, 'test');
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65535);
  assert.ok(env.P1_USER && env.P1_PASSWORD && env.P1_DB && key && timeout > 0);
  const client = new Redis({
    host: '127.0.0.1', port, db: Number(env.P1_DB),
    username: env.P1_USER, password: env.P1_PASSWORD, lazyConnect: true,
    connectTimeout: timeout, commandTimeout: timeout, maxRetriesPerRequest: 1,
  });
  try {
    await client.connect();
    const first = await client.client('ID');
    assert.ok(first > 0);
    assert.equal(await client.ping(), 'PONG');
    assert.equal(await client.get(key), '40');
    console.log('P1 handshake');

    const results = await client.pipeline().incr(key).get(key).get(`${key}:missing`).exec();
    assert.deepEqual(results, [[null, 41], [null, '41'], [null, null]]);
    console.log('P1 pipeline');

    const committed = await client.multi().incr(key).get(key).exec();
    assert.deepEqual(committed, [[null, 42], [null, '42']]);
    assert.equal(await client.get(key), '42');
    console.log('P1 transaction');

    const ended = once(client, 'end');
    client.disconnect();
    await ended;
    await client.connect();
    const second = await client.client('ID');
    assert.ok(second > 0 && second !== first);
    assert.equal(await client.get(key), '42');
    console.log('P1 reconnect');
  } finally {
    client.disconnect();
  }
}

run().catch(() => { process.exitCode = 1; });
