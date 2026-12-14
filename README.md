# inbox-pkg

An inbox for services that consume messages through `@spalx/transport-pkg`: each message is handled once, by its
id, however many times it is delivered.

A publisher that guarantees delivery, such as a transactional outbox, delivers at least once, and a broker
redelivers a message whose consumer stopped before acknowledging it. Both repeat the message with the same `id`. The
inbox remembers the ids it has handled and skips a repeat.

- **Recorded after success:** a message counts as handled only once its handler returns. A handler that throws
  leaves no record, so a redelivery or a replay from a dead-letter topic runs it again.
- **Skipped quietly:** a repeat runs no handler, and is logged at info level with its action, correlation id and
  message id, never with its body.
- **At most a small window:** a repeat gets through only if the process stops between a handler's success and its
  record.
- **No id, no deduplication:** a message without an id is handled every time.
- **Bounded:** records are deleted after a retention period, 7 days by default, by a timer that runs hourly.
- **No bodies stored:** a record holds the message id, action, correlation id and the time it was handled.

---

## Usage

### 1. Create the inbox

```ts
import { Inbox } from '@spalx/inbox-pkg';

export const inbox = new Inbox({ dataSource: () => appDataSource.instance });
```

| option | default | |
|---|---|---|
| `dataSource` | required | a function returning the initialized TypeORM `DataSource` |
| `logger` | `@spalx/common-loggers-pkg` | anything with `info(message, meta)` and `error(message, meta)` |
| `retentionDays` | `7` | how long a handled message is remembered |
| `cleanupIntervalMs` | `3600000` | how often expired records are deleted |

### 2. Register it and give its table to TypeORM

`Inbox` is an `IAppPkg`. List it among the app's dependencies, and pass its entity and migration to the data source:

```ts
import { appService } from '@spalx/app-life-cycle-pkg';

class App implements IAppPkg {
  getDependencies(): IAppPkg[] {
    return [transportService, this.kafkaTransportAdapter, inbox];
  }

  async init(): Promise<void> {
    await appDataSource.initialize({
      extraEntities: appService.getExtraEntities(),
      extraMigrations: appService.getExtraMigrations(),
    });
    await appDataSource.runMigrations();
  }
}
```

A separate migration command that builds its own `DataSource` adds `inbox.getExtraMigrations()` to its
`migrations`. The migration creates an `inbox` table, only when the table does not exist yet.

### 3. Wrap the handlers

```ts
transportService.subscribeToBroadcastableAction(action, (message) =>
  inbox.handleOnce(message, () => handle(message))
);
```

`handleOnce` throws when it cannot read the table, without running the handler, and when the handler throws. A
record that cannot be written after a successful handler is logged, not thrown.

---

## Tests

```sh
pnpm test
```

To run the PostgreSQL suite too, point it at an empty database:

```sh
INBOX_TEST_DATABASE_URL=postgres://postgres:test@127.0.0.1:5432/inbox pnpm test
```
