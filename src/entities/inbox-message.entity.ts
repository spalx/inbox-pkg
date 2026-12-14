import { Column, Entity, Index, PrimaryColumn } from 'typeorm';

import { INBOX_TABLE } from '../constants/inbox.constants';

@Entity(INBOX_TABLE)
@Index('IDX_inbox_handled_at', ['handled_at'])
export class InboxMessage {
  @PrimaryColumn({ type: 'varchar' })
  message_id!: string;

  @Column({ type: 'varchar' })
  action!: string;

  @Column({ type: 'varchar' })
  correlation_id!: string;

  @Column({ type: 'timestamptz', default: () => 'now()' })
  handled_at!: Date;
}
