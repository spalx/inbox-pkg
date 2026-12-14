import { DataSource } from 'typeorm';

export interface InboxLogger {
  info(message: string, meta?: Record<string, unknown>): unknown;
  error(message: string, meta?: Record<string, unknown>): unknown;
}

export interface InboxOptions {
  // Resolved on every use, so the inbox can be built before the database is initialized.
  dataSource: () => DataSource;
  logger?: InboxLogger;
  // How long a handled message is remembered, so a later delivery of it is recognised.
  retentionDays?: number;
  cleanupIntervalMs?: number;
}
