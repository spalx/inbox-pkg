import 'reflect-metadata';
import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { CorrelatedMessage, TransportAdapterName, transportService } from '@spalx/transport-pkg';

import { Inbox } from '../dist/index.js';

interface Row {
  message_id: string;
  action: string;
  correlation_id: string;
  handled_at: number;
}

interface LogLine {
  level: 'info' | 'error';
  message: string;
  meta?: Record<string, unknown>;
}

const DAY = 24 * 60 * 60 * 1000;

// The table, the clock and the logger the inbox works against.
class World {
  rows: Row[] = [];
  now = 100 * DAY;
  logs: LogLine[] = [];
  failQueries = false;

  dataSource() {
    return { query: async (sql: string, params: unknown[]) => this.query(sql, params) };
  }

  logger() {
    return {
      info: (message: string, meta?: Record<string, unknown>) => this.logs.push({ level: 'info', message, meta }),
      error: (message: string, meta?: Record<string, unknown>) => this.logs.push({ level: 'error', message, meta }),
    };
  }

  private async query(sql: string, params: unknown[]): Promise<unknown> {
    if (this.failQueries) throw new Error('database unavailable');
    const statement = sql.trimStart();
    if (statement.startsWith('SELECT')) {
      const [id] = params as [string];
      return this.rows.filter((row) => row.message_id === id).map(() => ({ handled: 1 }));
    }
    if (statement.startsWith('INSERT')) {
      assert.match(sql, /ON CONFLICT \("message_id"\) DO NOTHING/);
      const [message_id, action, correlation_id] = params as [string, string, string];
      if (!this.rows.some((row) => row.message_id === message_id)) {
        this.rows.push({ message_id, action, correlation_id, handled_at: this.now });
      }
      return [];
    }
    if (statement.startsWith('DELETE')) {
      const [days] = params as [number];
      this.rows = this.rows.filter((row) => row.handled_at >= this.now - days * DAY);
      return [];
    }
    throw new Error(`unexpected query: ${sql}`);
  }
}

let world: World;

function inbox(options: Record<string, unknown> = {}): Inbox {
  return new Inbox({
    dataSource: () => world.dataSource() as never,
    logger: world.logger(),
    ...options,
  });
}

function message(id: string, correlationId = 'c-1'): CorrelatedMessage {
  const created = CorrelatedMessage.create(correlationId, 'example.did_happen', TransportAdapterName.Kafka, {
    secret: 'do-not-log',
  });
  created.id = id;
  return created;
}

describe('Inbox.handleOnce', () => {
  beforeEach(() => {
    world = new World();
  });

  it('runs the handler of a new message and records it as handled', async () => {
    let runs = 0;

    await inbox().handleOnce(message('m-1'), async () => {
      runs++;
    });

    assert.equal(runs, 1);
    assert.deepEqual(
      world.rows.map(({ message_id, action, correlation_id }) => ({ message_id, action, correlation_id })),
      [{ message_id: 'm-1', action: 'example.did_happen', correlation_id: 'c-1' }]
    );
  });

  it('skips a message whose id was already handled, and logs it without the body', async () => {
    const box = inbox();
    let runs = 0;
    const handler = async () => {
      runs++;
    };

    await box.handleOnce(message('m-1'), handler);
    await box.handleOnce(message('m-1'), handler);

    assert.equal(runs, 1);
    assert.deepEqual(world.logs, [
      {
        level: 'info',
        message: 'inbox: duplicate skipped',
        meta: { action: 'example.did_happen', correlation_id: 'c-1', message_id: 'm-1' },
      },
    ]);
    assert.doesNotMatch(JSON.stringify(world.logs), /do-not-log/);
  });

  it('handles messages that share a correlation id but not an id', async () => {
    const box = inbox();
    let runs = 0;
    const handler = async () => {
      runs++;
    };

    await box.handleOnce(message('m-1', 'c-1'), handler);
    await box.handleOnce(message('m-2', 'c-1'), handler);

    assert.equal(runs, 2);
  });

  it('records nothing when the handler fails, so a redelivery runs it again', async () => {
    const box = inbox();

    await assert.rejects(
      box.handleOnce(message('m-1'), async () => {
        throw new Error('handler failed');
      }),
      /handler failed/
    );
    assert.equal(world.rows.length, 0);

    let runs = 0;
    await box.handleOnce(message('m-1'), async () => {
      runs++;
    });
    assert.equal(runs, 1);
  });

  it('handles a message without an id every time and records nothing', async () => {
    const box = inbox();
    let runs = 0;
    const handler = async () => {
      runs++;
    };

    await box.handleOnce(message(''), handler);
    await box.handleOnce(message(''), handler);

    assert.equal(runs, 2);
    assert.equal(world.rows.length, 0);
  });

  it('fails without running the handler when it cannot tell whether a message was handled', async () => {
    world.failQueries = true;
    let runs = 0;

    await assert.rejects(
      inbox().handleOnce(message('m-1'), async () => {
        runs++;
      }),
      /database unavailable/
    );
    assert.equal(runs, 0);
  });

  it('keeps a handled message handled when its record cannot be written, and logs it', async () => {
    const box = inbox();
    let runs = 0;

    await box.handleOnce(message('m-1'), async () => {
      runs++;
      world.failQueries = true;
    });

    assert.equal(runs, 1);
    assert.deepEqual(world.logs, [
      {
        level: 'error',
        message: 'inbox: could not record a handled message',
        meta: {
          action: 'example.did_happen',
          correlation_id: 'c-1',
          message_id: 'm-1',
          error: 'database unavailable',
        },
      },
    ]);
  });
});

describe('Inbox retention', () => {
  beforeEach(() => {
    world = new World();
  });

  it('deletes the records older than the retention and keeps the rest', async () => {
    const box = inbox({ retentionDays: 7 });
    await box.handleOnce(message('old'), async () => undefined);
    world.now += 8 * DAY;
    await box.handleOnce(message('recent'), async () => undefined);

    await box.forgetExpired();

    assert.deepEqual(
      world.rows.map((row) => row.message_id),
      ['recent']
    );
  });

  it('logs a failed cleanup without throwing', async () => {
    world.failQueries = true;

    await inbox().forgetExpired();

    assert.deepEqual(world.logs, [
      { level: 'error', message: 'inbox: cleanup failed', meta: { error: 'database unavailable' } },
    ]);
  });

  it('cleans up on its timer after init and stops on shutdown', async () => {
    const box = inbox({ retentionDays: 7, cleanupIntervalMs: 5 });
    await box.handleOnce(message('old'), async () => undefined);
    world.now += 8 * DAY;

    await box.init();
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.equal(world.rows.length, 0);

    await box.shutdown();
    await box.handleOnce(message('later'), async () => undefined);
    world.now += 8 * DAY;
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.equal(world.rows.length, 1);
  });

  it('supplies its entity and migration from files that exist, and depends on the transport', () => {
    const box = inbox();

    for (const file of [...box.getExtraEntities(), ...box.getExtraMigrations()]) {
      assert.ok(existsSync(file), file);
    }
    assert.equal(box.getName(), 'inbox');
    assert.deepEqual(box.getDependencies(), [transportService]);
  });
});

describe('the inbox migration', () => {
  it('creates the table only when it is missing, keyed by message id with a handled-at index', async () => {
    const { CreateInbox1797263000130 } = await import('../dist/index.js');
    const statements: string[] = [];

    await new CreateInbox1797263000130().up({ query: async (sql: string) => statements.push(sql) } as never);

    assert.match(statements[0], /CREATE TABLE IF NOT EXISTS "inbox"/);
    assert.match(statements[0], /"message_id" character varying NOT NULL/);
    assert.match(statements[0], /PRIMARY KEY \("message_id"\)/);
    assert.doesNotMatch(statements[0], /"data"|"body"|"message" /);
    assert.match(statements[1], /IF NOT EXISTS "IDX_inbox_handled_at" ON "inbox" \("handled_at"\)/);
    assert.equal(new CreateInbox1797263000130().name, 'CreateInbox1797263000130');
  });
});
