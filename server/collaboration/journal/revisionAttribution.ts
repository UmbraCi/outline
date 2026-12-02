import { QueryTypes } from "sequelize";
import { createContext } from "@server/context";
import { Document, Revision, User } from "@server/models";
import { DocumentHelper } from "@server/models/helpers/DocumentHelper";
import DocumentUpdateTextTask from "@server/queues/tasks/DocumentUpdateTextTask";
import { sequelize } from "@server/storage/database";
import Redis from "@server/storage/redis";
import type { DocumentEvent } from "@server/types";

/**
 * Creates history from the locked projection and consumes only its covered edits.
 *
 * @param event the publish or update event that triggered revision creation.
 * @returns when the snapshot and its attribution have been processed.
 */
export async function persistDocumentRevision(event: DocumentEvent) {
  const data = "data" in event ? event.data : undefined;
  const sequence =
    data && "collaborators" in data ? data.collaborators : undefined;
  const documentId = event.documentId;
  const key = Document.getCollaboratorKey(documentId);

  const legacyAuthors =
    sequence === undefined
      ? []
      : await Redis.defaultClient.zrangebyscore(key, "-inf", sequence);

  const revisionId = await sequelize.transaction(async (transaction) => {
    const bind = { documentId };
    const [position] = await sequelize.query<{
      checkpoint: string;
      consumed: string;
    }>(
      `SELECT "collaborationCheckpoint" AS checkpoint, "collaborationRevisionCheckpoint" AS consumed
         FROM documents WHERE id = $documentId FOR NO KEY UPDATE`,
      { bind, transaction, type: QueryTypes.SELECT }
    );
    const document = await Document.findByPk(documentId, {
      includeViews: false,
      paranoid: false,
      rejectOnEmpty: true,
      transaction,
    });
    let revision = await Revision.unscoped().findOne({
      where: { documentId },
      order: [
        ["createdAt", "DESC"],
        ["id", "DESC"],
      ],
      transaction,
    });
    const advanced = position.consumed !== position.checkpoint;
    if (
      !revision ||
      document.title !== revision.title ||
      !DocumentHelper.isContentEqual(document, revision, {
        ignoreMarks: ["comment"],
      })
    ) {
      const collaborators = new Set(legacyAuthors);
      if (advanced) {
        const authors = await sequelize.query<{ actorId: string }>(
          `SELECT "actorId" FROM "documentCollaborationUpdates"
            WHERE "documentId" = $documentId AND sequence > $consumed AND sequence <= $checkpoint
            GROUP BY "actorId" ORDER BY min(sequence)`,
          {
            bind: { documentId, ...position },
            transaction,
            type: QueryTypes.SELECT,
          }
        );
        for (const { actorId } of authors) {
          collaborators.add(actorId);
        }
      }
      const user = await User.findByPk(event.actorId, {
        paranoid: false,
        rejectOnEmpty: true,
        transaction,
      });
      // Keep history ordered when successive edits share a timestamp or clocks differ.
      const createdAt =
        revision && document.updatedAt <= revision.createdAt
          ? new Date(revision.createdAt.getTime() + 1)
          : document.updatedAt;
      revision = await Revision.createFromDocument(
        createContext({
          user,
          authType: event.authType,
          ip: event.ip,
          transaction,
        }),
        document,
        Array.from(collaborators),
        createdAt
      );
    }

    // An identical body (including a comment-only edit) closes this range too.
    if (advanced) {
      await sequelize.query(
        'UPDATE documents SET "collaborationRevisionCheckpoint" = "collaborationCheckpoint" WHERE id = $documentId',
        { bind, transaction }
      );
    }
    return revision.id;
  });

  // A later Redis edit has a higher score. A failed transaction consumes nothing.
  if (sequence !== undefined) {
    await Redis.defaultClient.zremrangebyscore(key, "-inf", sequence);
  }

  // Retry the enqueue even if a prior attempt committed this exact revision.
  // Bull deduplicates the same revision while its text job is still retained.
  await new DocumentUpdateTextTask().schedule(event, {
    jobId: `revision-text-${revisionId}`,
  });
}
