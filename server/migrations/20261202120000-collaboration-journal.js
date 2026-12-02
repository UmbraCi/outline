"use strict";

module.exports = {
  async up(queryInterface) {
    await queryInterface.sequelize.transaction(async (transaction) => {
      await queryInterface.sequelize.query(
        `
        ALTER TABLE documents
          ADD COLUMN IF NOT EXISTS "collaborationManaged" boolean NOT NULL DEFAULT false,
          ADD COLUMN IF NOT EXISTS "collaborationHead" bigint NOT NULL DEFAULT 0,
          ADD COLUMN IF NOT EXISTS "collaborationCheckpoint" bigint NOT NULL DEFAULT 0,
          ADD COLUMN IF NOT EXISTS "collaborationRevisionCheckpoint" bigint NOT NULL DEFAULT 0,
          ADD COLUMN IF NOT EXISTS "collaborationRetryAt" timestamptz;

        CREATE TABLE IF NOT EXISTS "documentCollaborationUpdates" (
          "documentId" uuid NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
          sequence bigint NOT NULL,
          generation integer NOT NULL,
          digest bytea NOT NULL,
          update bytea,
          "actorId" uuid NOT NULL,
          "editorVersion" text,
          "createdAt" timestamptz NOT NULL DEFAULT now(),
          PRIMARY KEY ("documentId", sequence),
          UNIQUE ("documentId", generation, digest)
        );

        CREATE TABLE IF NOT EXISTS "documentCollaborationProjectionEvents" (
          "documentId" uuid PRIMARY KEY REFERENCES documents(id) ON DELETE CASCADE,
          sequence bigint NOT NULL,
          payload jsonb NOT NULL
        );

        CREATE INDEX IF NOT EXISTS outline_collaboration_payloads
          ON "documentCollaborationUpdates" ("documentId", sequence) WHERE update IS NOT NULL;

        ALTER TABLE "documentCollaborationUpdates"
          ADD COLUMN IF NOT EXISTS "createdAt" timestamptz NOT NULL DEFAULT now();

        CREATE OR REPLACE FUNCTION outline_fence_collaboration_snapshot()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF (OLD."collaborationManaged" OR OLD."collaborationHead" > 0) AND (
            NEW."stateGeneration" IS DISTINCT FROM OLD."stateGeneration"
            OR (
              NEW.state IS DISTINCT FROM OLD.state
              AND current_setting('outline.collaboration_checkpoint', true) IS DISTINCT FROM 'on'
            )
          ) THEN
            RAISE EXCEPTION 'Document % is owned by the collaboration journal', OLD.id
              USING ERRCODE = '55000';
          END IF;
          RETURN NEW;
        END;
        $$;

        DROP TRIGGER IF EXISTS outline_fence_collaboration_snapshot ON documents;
        CREATE TRIGGER outline_fence_collaboration_snapshot
          BEFORE UPDATE OF state, "stateGeneration" ON documents
          FOR EACH ROW EXECUTE FUNCTION outline_fence_collaboration_snapshot();
        `,
        { transaction }
      );
    });

    // A concurrent build keeps writes available on existing databases.
    const [invalid] = await queryInterface.sequelize.query(`
      SELECT 1 FROM pg_index
      WHERE indexrelid = to_regclass('outline_collaboration_projection_pending')
        AND NOT indisvalid
    `);
    if (invalid.length) {
      await queryInterface.sequelize.query(
        "DROP INDEX CONCURRENTLY IF EXISTS outline_collaboration_projection_pending"
      );
    }
    await queryInterface.sequelize.query(`
      CREATE INDEX CONCURRENTLY IF NOT EXISTS outline_collaboration_projection_pending
        ON documents ("collaborationRetryAt" NULLS FIRST, id)
        WHERE "collaborationCheckpoint" < "collaborationHead"
    `);
  },

  async down(queryInterface) {
    await queryInterface.sequelize.transaction(async (transaction) => {
      await queryInterface.sequelize.query(
        `
        LOCK TABLE documents IN ACCESS EXCLUSIVE MODE;
        DO $$
        BEGIN
          IF to_regclass('"documentCollaborationProjectionEvents"') IS NOT NULL THEN
            IF EXISTS (SELECT 1 FROM documents WHERE "collaborationCheckpoint" < "collaborationHead")
               OR EXISTS (SELECT 1 FROM "documentCollaborationProjectionEvents") THEN
              RAISE EXCEPTION 'Stop collaboration writers and drain pending checkpoints before rolling back';
            END IF;
          END IF;
        END;
        $$;
        DROP TRIGGER IF EXISTS outline_fence_collaboration_snapshot ON documents;
        DROP FUNCTION IF EXISTS outline_fence_collaboration_snapshot();
        DROP TABLE IF EXISTS "documentCollaborationProjectionEvents";
        DROP TABLE IF EXISTS "documentCollaborationUpdates";
        ALTER TABLE documents
          DROP COLUMN IF EXISTS "collaborationManaged",
          DROP COLUMN IF EXISTS "collaborationHead",
          DROP COLUMN IF EXISTS "collaborationCheckpoint",
          DROP COLUMN IF EXISTS "collaborationRevisionCheckpoint",
          DROP COLUMN IF EXISTS "collaborationRetryAt";
        `,
        { transaction }
      );
    });
  },
};
