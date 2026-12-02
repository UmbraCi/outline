import { createHash } from "node:crypto";
import { QueryTypes, Transaction } from "sequelize";
import * as Y from "yjs";
import { DocumentReset } from "@shared/collaboration/CloseEvents";
import { DocumentConflictError } from "@server/errors";
import { sequelize } from "@server/storage/database";
import { afterCommit } from "@server/storage/transaction";
import RedisAdapter from "@server/storage/redis";
import { toError } from "@shared/utils/error";
import Logger from "@server/logging/Logger";

export const journalNotificationChannel = "collaboration:journal";

export interface JournalPosition {
  managed: boolean;
  generation: number;
  head: string;
  checkpoint: string;
}

interface JournalBaseline extends JournalPosition {
  state: Buffer | null;
}

interface JournalEntry {
  sequence: string;
  generation: number;
  update: Buffer;
  actorId: string;
  editorVersion: string | null;
}

/**
 * Locks the document shared by socket writers, API writers and checkpoints.
 *
 * @param id the canonical document id.
 * @param transaction the write transaction.
 * @param includeDeleted whether a background reader may drain a soft-deleted document.
 * @returns the locked journal position.
 */
export async function lockJournal(
  id: string,
  transaction: Transaction,
  includeDeleted = false
) {
  const [position] = await sequelize.query<JournalPosition>(
    `SELECT "collaborationManaged" AS managed, "stateGeneration" AS generation, "collaborationHead" AS head,
            "collaborationCheckpoint" AS checkpoint
       FROM documents WHERE id = $id AND ($includeDeleted OR "deletedAt" IS NULL) FOR NO KEY UPDATE`,
    { bind: { id, includeDeleted }, type: QueryTypes.SELECT, transaction }
  );
  if (!position) {
    throw DocumentConflictError("Document is unavailable for editing");
  }
  return position;
}

/**
 * Appends an exact Yjs update idempotently while the document is locked.
 *
 * @param props the update, actor and current generation.
 * @param transaction the transaction holding the document lock.
 * @returns the digest and assigned sequence, including on exact retry.
 */
export async function appendLockedUpdate(
  props: {
    id: string;
    generation: number;
    bytes: Uint8Array;
    actorId: string;
    editorVersion: string | null;
  },
  transaction: Transaction
) {
  await sequelize.query("SET LOCAL synchronous_commit = on", { transaction });
  const digest = createHash("sha256").update(props.bytes).digest();
  const bind = { ...props, bytes: Buffer.from(props.bytes), digest };
  const [entry] = await sequelize.query<{ sequence: string }>(
    `SELECT sequence FROM "documentCollaborationUpdates"
      WHERE "documentId" = $id AND generation = $generation AND digest = $digest`,
    { bind, transaction, type: QueryTypes.SELECT }
  );
  if (entry) {
    return { digest: digest.toString("hex"), sequence: entry.sequence };
  }

  const [inserted] = await sequelize.query<{ sequence: string }>(
    `WITH advanced AS (
       UPDATE documents
          SET "collaborationHead" = "collaborationHead" + 1,
              "collaborationRetryAt" = CASE WHEN "collaborationHead" = "collaborationCheckpoint"
                THEN clock_timestamp() ELSE "collaborationRetryAt" END
        WHERE id = $id AND "stateGeneration" = $generation
        RETURNING "collaborationHead"
     )
     INSERT INTO "documentCollaborationUpdates"
       ("documentId", sequence, generation, digest, update, "actorId", "editorVersion")
     SELECT $id, "collaborationHead", $generation, $digest, $bytes, $actorId, $editorVersion
       FROM advanced RETURNING sequence`,
    { bind, transaction, type: QueryTypes.SELECT }
  );
  if (!inserted) {
    throw DocumentReset;
  }

  await afterCommit(transaction, () => {
    void RedisAdapter.collaborationClient
      .publish(journalNotificationChannel, props.id)
      .catch((error) =>
        Logger.warn("Unable to notify collaborative rooms", {
          documentId: props.id,
          message: toError(error).message,
        })
      );
  });
  return { digest: digest.toString("hex"), sequence: inserted.sequence };
}

interface JournalReadOptions {
  transaction?: Transaction;
  limit?: number;
  includeDeleted?: boolean;
}

/**
 * Reads a consistent baseline and the committed suffix after a room's position.
 *
 * @param id the canonical document id.
 * @param since the sequence already applied by the reader.
 * @param options the read transaction and limits.
 * @returns the journal cut and the updates needed to reach it.
 */
export async function readJournal(
  id: string,
  since: string,
  options: JournalReadOptions = {}
) {
  if (!options.transaction) {
    return sequelize.transaction(
      {
        isolationLevel: Transaction.ISOLATION_LEVELS.REPEATABLE_READ,
        readOnly: true,
      },
      (snapshot) => readJournalCut(id, since, snapshot, options)
    );
  }
  return readJournalCut(id, since, options.transaction, options);
}

async function readJournalCut(
  id: string,
  since: string,
  transaction: Transaction,
  { limit, includeDeleted = false }: JournalReadOptions
) {
  const [baseline] = await sequelize.query<JournalBaseline>(
    `SELECT "collaborationManaged" AS managed, "stateGeneration" AS generation, "collaborationHead" AS head,
            "collaborationCheckpoint" AS checkpoint,
            CASE WHEN $since::bigint < 0 OR (
              "collaborationCheckpoint" > $since
              AND EXISTS (SELECT 1 FROM "documentCollaborationUpdates" u
                           WHERE u."documentId" = d.id AND u.sequence > $since
                             AND u.sequence <= d."collaborationCheckpoint"
                             AND u.update IS NULL)
            ) THEN state END AS state
       FROM documents d WHERE id = $id AND ($includeDeleted OR "deletedAt" IS NULL)`,
    {
      bind: { id, since, includeDeleted },
      type: QueryTypes.SELECT,
      transaction,
    }
  );
  if (!baseline) {
    throw DocumentReset;
  }

  const entries = await sequelize.query<JournalEntry>(
    `SELECT sequence, generation, update, "actorId", "editorVersion"
       FROM "documentCollaborationUpdates"
      WHERE "documentId" = $id AND sequence > GREATEST($since::bigint, $checkpoint::bigint)
        AND sequence <= $head AND update IS NOT NULL ORDER BY sequence LIMIT $limit`,
    {
      bind: {
        id,
        since,
        checkpoint: baseline.state ? baseline.checkpoint : since,
        head: baseline.head,
        limit: limit ?? null,
      },
      type: QueryTypes.SELECT,
      transaction,
    }
  );
  return {
    ...baseline,
    entries,
    through:
      entries.at(-1)?.sequence ??
      (baseline.state ? baseline.checkpoint : since),
  };
}

/**
 * Applies a consistent database cut, retaining the original Yjs identifiers.
 *
 * @param doc the target Yjs document.
 * @param position the database cut.
 * @param origin the Yjs transaction origin.
 */
export function applyJournal(
  doc: Y.Doc,
  position: Awaited<ReturnType<typeof readJournal>>,
  origin?: string | null
) {
  doc.transact(() => {
    if (position.state) {
      Y.applyUpdate(doc, position.state, origin);
    }
    for (const entry of position.entries) {
      if (entry.generation !== position.generation) {
        throw new Error("Collaboration journal generation mismatch");
      }
      Y.applyUpdate(doc, entry.update, origin);
    }
  }, origin);
}

/**
 * Claims an existing document for the journal before admitting a writer.
 *
 * @param id the document id.
 * @param transaction the transaction holding the document lock.
 */
export async function claimJournal(id: string, transaction: Transaction) {
  await sequelize.query(
    'UPDATE documents SET "collaborationManaged" = true WHERE id = $id AND NOT "collaborationManaged"',
    { bind: { id }, transaction }
  );
}

/**
 * Enables the database fence for a verified same-generation checkpoint write.
 *
 * @param transaction the transaction holding the document lock.
 */
export async function allowCheckpointWrite(transaction: Transaction) {
  await sequelize.query("SET LOCAL outline.collaboration_checkpoint = 'on'", {
    transaction,
  });
}

/**
 * Publishes an already written checkpoint and compacts the covered payloads.
 * Receipt digests remain available to resolve retries after compaction.
 *
 * @param id the canonical document id.
 * @param sequence the inclusive checkpoint sequence.
 * @param transaction the transaction storing the checkpoint state.
 */
export async function sealCheckpoint(
  id: string,
  sequence: string,
  transaction: Transaction
) {
  await sequelize.query(
    `UPDATE documents SET "collaborationCheckpoint" = GREATEST("collaborationCheckpoint", $sequence),
            "collaborationRetryAt" = CASE WHEN "collaborationHead" > $sequence
              THEN clock_timestamp() ELSE NULL END WHERE id = $id`,
    { bind: { id, sequence }, transaction }
  );
  // Payload reclamation runs separately to avoid blocking appenders while
  // updating a large number of receipt rows under the document lock.
}
