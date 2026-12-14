import 'reflect-metadata';
import { describe, it, before, after, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { DataSource } from 'typeorm';
import { CorrelatedMessage, TransportAdapterName } from '@spalx/transport-pkg';

import { Inbox } from '../dist/index.js';

// Runs the inbox against a real PostgreSQL when INBOX_TEST_DATABASE_URL names an empty database, e.g.
// postgres://postgres:test@127.0.0.1:55433/inbox
const url = process.env.INBOX_TEST_DATABASE_URL;

function message(id: string): CorrelatedMessage {
  const created = CorrelatedMessage.create('c-1', 'example.did_happen', TransportAdapterName.Kafka, {});
  created.id = id;
  return created;
}

describe('the inbox on PostgreSQL', { skip: !url && 'INBOX_TEST_DATABASE_URL is not set' }, () => {
  let dataSource: DataSource;
  let box: Inbox;

  before(async () => {
    const probe = new Inbox({ dataSource: () => dataSource });
    dataSource = new DataSource({
      type: 'postgres',
      url,
      entities: probe.getExtraEntities(),
      migrations: probe.getExtraMigrations(),
    });
    await dataSource.initialize();
    await dataSource.query('DROP TABLE IF EXISTS "inbox"');
    await dataSource.query('DROP TABLE IF EXISTS "migrations"');
    await dataSource.runMigrations();
  });

  after(async () => {
    await dataSource?.destroy();
  });

  beforeEach(async () => {
    await dataSource.query('DELETE FROM "inbox"');
    box = new Inbox({ dataSource: () => dataSource, logger: { info: () => undefined, error: () => undefined } });
  });

  it('applies its migration once and leaves an existing table alone', async () => {
    const [{ count }] = await dataSource.query(`SELECT count(*)::int AS count FROM "migrations" WHERE "name" = $1`, [
      'CreateInbox1797263000130',
    ]);
    assert.equal(count, 1);

    await dataSource.query('DELETE FROM "migrations"');
    await dataSource.runMigrations();
  });

  it('handles a message once and skips its duplicate', async () => {
    let runs = 0;
    const handler = async () => {
      runs++;
    };

    await box.handleOnce(message('m-1'), handler);
    await box.handleOnce(message('m-1'), handler);

    assert.equal(runs, 1);
    const rows = await dataSource.query(`SELECT "message_id", "action", "correlation_id" FROM "inbox"`);
    assert.deepEqual(rows, [{ message_id: 'm-1', action: 'example.did_happen', correlation_id: 'c-1' }]);
  });

  it('leaves no row when the handler fails', async () => {
    await assert.rejects(
      box.handleOnce(message('m-1'), async () => {
        throw new Error('handler failed');
      })
    );

    const [{ count }] = await dataSource.query(`SELECT count(*)::int AS count FROM "inbox"`);
    assert.equal(count, 0);
  });

  it('forgets only the records past the retention', async () => {
    await box.handleOnce(message('old'), async () => undefined);
    await box.handleOnce(message('recent'), async () => undefined);
    await dataSource.query(`UPDATE "inbox" SET "handled_at" = now() - interval '8 days' WHERE "message_id" = 'old'`);

    await box.forgetExpired();

    const rows = await dataSource.query(`SELECT "message_id" FROM "inbox"`);
    assert.deepEqual(rows, [{ message_id: 'recent' }]);
  });
});
