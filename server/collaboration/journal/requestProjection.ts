import { QueryTypes, type Transaction } from "sequelize";
import * as Y from "yjs";
import { readYDocContent } from "@shared/collaboration/readYDocContent";
import type { ProsemirrorData } from "@shared/types";
import { DocumentValidation } from "@shared/validations";
import { schema } from "@server/editor";
import { NotFoundError, ServiceUnavailableError } from "@server/errors";
import { ProsemirrorHelper } from "@server/models/helpers/ProsemirrorHelper";
import { sequelize } from "@server/storage/database";

const pendingEntries = `FROM "documentCollaborationUpdates" u
  WHERE u."documentId" = d.id AND u.sequence > d."collaborationCheckpoint"
    AND u.sequence <= d."collaborationHead"`;

// CASE avoids scanning a long journal or fetching TOAST payloads to measure them.
const withinBudget = `CASE
  WHEN d."collaborationHead" = d."collaborationCheckpoint" THEN true
  WHEN d."collaborationHead" - d."collaborationCheckpoint" >= 32 THEN false
  ELSE coalesce(octet_length(d.state), 0) +
    (SELECT coalesce(sum(octet_length(u.update)), 0) ${pendingEntries}) < $maxBytes
  END`;

function projectionPending() {
  return ServiceUnavailableError(
    "Document changes are being processed. Try again shortly."
  );
}

/**
 * Rejects oversized replay before lock acquisition and again under the write lock.
 *
 * @param id the canonical document id.
 * @param transaction the current request transaction.
 */
export async function assertRequestProjectionBudget(
  id: string,
  transaction: Transaction
) {
  const [row] = await sequelize.query<{ ready: boolean }>(
    `SELECT ${withinBudget} AS ready FROM documents d WHERE id = $id`,
    {
      bind: { id, maxBytes: DocumentValidation.maxStateLength },
      type: QueryTypes.SELECT,
      transaction,
    }
  );
  if (row && !row.ready) {
    throw projectionPending();
  }
}

/**
 * Reads one source body at a single PostgreSQL snapshot, including pending edits.
 *
 * @param id the authorized source document.
 * @param transaction the copy transaction.
 * @returns the source body before copy-specific link and mark rewriting.
 */
export async function readDocumentForCopy(
  id: string,
  transaction: Transaction
) {
  const [source] = await sequelize.query<{
    ready: boolean;
    content: ProsemirrorData | null;
    text: string | null;
    state: Buffer | null;
    updates: Buffer[];
  }>(
    `WITH budget AS MATERIALIZED (
       SELECT d.id, d."collaborationHead" = d."collaborationCheckpoint" AS current,
              ${withinBudget} AS ready
         FROM documents d WHERE id = $id AND d."deletedAt" IS NULL
     )
     SELECT b.ready,
            CASE WHEN b.current THEN d.content END AS content,
            CASE WHEN b.current AND d.content IS NULL THEN d.text END AS text,
            CASE WHEN b.ready AND (NOT b.current OR d.content IS NULL) THEN d.state END AS state,
            CASE WHEN b.ready AND NOT b.current
                 THEN ARRAY(SELECT u.update ${pendingEntries} ORDER BY u.sequence)
                 ELSE ARRAY[]::bytea[] END AS updates
       FROM budget b JOIN documents d ON d.id = b.id`,
    {
      bind: { id, maxBytes: DocumentValidation.maxStateLength },
      type: QueryTypes.SELECT,
      transaction,
    }
  );
  if (!source) {
    throw NotFoundError();
  }
  if (!source.ready) {
    throw projectionPending();
  }
  if (source.content || (!source.state && !source.updates.length)) {
    return ProsemirrorHelper.toProsemirror(source.content ?? source.text ?? "");
  }

  const doc = new Y.Doc();
  try {
    if (source.state) {
      Y.applyUpdate(doc, source.state);
    }
    for (const update of source.updates) {
      Y.applyUpdate(doc, update);
    }
    return readYDocContent(doc, schema);
  } finally {
    doc.destroy();
  }
}
