import path from 'node:path';
import { AppRunPriority, IAppPkg } from '@spalx/app-life-cycle-pkg';
import { CorrelatedMessage, transportService } from '@spalx/transport-pkg';
import { logger as defaultLogger } from '@spalx/common-loggers-pkg';

import { DEFAULT_CLEANUP_INTERVAL_MS, DEFAULT_RETENTION_DAYS, INBOX_TABLE } from './constants/inbox.constants';
import { InboxLogger, InboxOptions } from './interfaces/inbox-options.interface';
import { errorMessage } from './utils/error-message';

export class Inbox implements IAppPkg {
  private readonly log: InboxLogger;
  private readonly retentionDays: number;
  private readonly cleanupIntervalMs: number;
  private timer: NodeJS.Timeout | null = null;

  constructor(private readonly options: InboxOptions) {
    this.log = options.logger ?? defaultLogger;
    this.retentionDays = options.retentionDays ?? DEFAULT_RETENTION_DAYS;
    this.cleanupIntervalMs = options.cleanupIntervalMs ?? DEFAULT_CLEANUP_INTERVAL_MS;
  }

  getName(): string {
    return 'inbox';
  }

  getPriority(): number {
    return AppRunPriority.Lowest + 1;
  }

  getDependencies(): IAppPkg[] {
    return [transportService];
  }

  getExtraEntities(): string[] {
    return [path.join(__dirname, 'entities', 'inbox-message.entity.js')];
  }

  getExtraMigrations(): string[] {
    return [path.join(__dirname, 'migrations', '1797263000130-CreateInbox.js')];
  }

  async init(): Promise<void> {
    if (!this.timer) {
      this.timer = setInterval(() => void this.forgetExpired(), this.cleanupIntervalMs);
      this.timer.unref();
    }
  }

  async shutdown(): Promise<void> {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  // Recorded only after the handler succeeds, so a message whose handler failed is handled again when redelivered.
  async handleOnce(message: CorrelatedMessage, handler: () => Promise<void>): Promise<void> {
    if (!message.id) {
      await handler();
      return;
    }

    const meta = { action: message.action, correlation_id: message.correlation_id, message_id: message.id };
    const handled: unknown[] = await this.options
      .dataSource()
      .query(`SELECT 1 AS handled FROM "${INBOX_TABLE}" WHERE "message_id" = $1`, [message.id]);
    if (handled.length) {
      this.log.info('inbox: duplicate skipped', meta);
      return;
    }

    await handler();

    try {
      await this.options
        .dataSource()
        .query(
          `INSERT INTO "${INBOX_TABLE}" ("message_id", "action", "correlation_id") VALUES ($1, $2, $3)
           ON CONFLICT ("message_id") DO NOTHING`,
          [message.id, message.action, message.correlation_id]
        );
    } catch (error) {
      this.log.error('inbox: could not record a handled message', { ...meta, error: errorMessage(error) });
    }
  }

  async forgetExpired(): Promise<void> {
    try {
      await this.options
        .dataSource()
        .query(`DELETE FROM "${INBOX_TABLE}" WHERE "handled_at" < now() - make_interval(days => $1)`, [
          this.retentionDays,
        ]);
    } catch (error) {
      this.log.error('inbox: cleanup failed', { error: errorMessage(error) });
    }
  }
}
