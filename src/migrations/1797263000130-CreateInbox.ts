import { MigrationInterface, QueryRunner } from 'typeorm';

export class CreateInbox1797263000130 implements MigrationInterface {
  name = 'CreateInbox1797263000130';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS "inbox" (
        "message_id" character varying NOT NULL,
        "action" character varying NOT NULL,
        "correlation_id" character varying NOT NULL,
        "handled_at" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
        CONSTRAINT "PK_inbox" PRIMARY KEY ("message_id")
      )
    `);
    await queryRunner.query(`CREATE INDEX IF NOT EXISTS "IDX_inbox_handled_at" ON "inbox" ("handled_at")`);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE IF EXISTS "inbox"`);
  }
}
