import type { Transaction } from "sequelize";
import semver from "semver";
import * as Y from "yjs";
import { DocumentConflictError } from "@server/errors";
import type Document from "@server/models/Document";
import {
  allowCheckpointWrite,
  appendLockedUpdate,
  claimJournal,
  sealCheckpoint,
} from "./journal";
import { prepareProjectionForWrite } from "./projectJournal";

/**
 * Refreshes a document's body before a revision or API mutation derives its update.
 *
 * @param document the document being mutated.
 * @param transaction the caller's write transaction.
 * @param options the caller's optimistic concurrency expectations.
 * @returns the latest persisted baseline used to derive the update.
 */
export async function prepareDocumentContentWrite(
  document: Document,
  transaction: Transaction,
  options: { lastRevision?: number; allowGenerationChange?: boolean } = {}
) {
  const current = await prepareProjectionForWrite(document.id, transaction);
  if (
    (options.lastRevision !== undefined &&
      options.lastRevision !== current.revisionCount) ||
    (!options.allowGenerationChange &&
      document.stateGeneration !== current.stateGeneration)
  ) {
    throw DocumentConflictError("Document was modified during the update");
  }

  if (document.changed("state")) {
    // A caller supplying an already computed update must prove which state it used.
    const previous = document.previous("state");
    if (
      current.state
        ? !previous || Buffer.compare(previous, current.state) !== 0
        : previous
    ) {
      throw DocumentConflictError("Document was modified during the update");
    }
  } else {
    document.state = current.state;
    document.content = current.content;

    // Refresh the legacy Markdown column along with the primary body fields.
    document.setDataValue("text", current.getDataValue("text"));
    document.changed("state", false);
    document.changed("content", false);
    document.changed("text", false);
  }

  document.stateGeneration = current.stateGeneration;
  document.revisionCount = current.revisionCount;
  document.collaboratorIds = current.collaboratorIds;
  document.lastModifiedById = current.lastModifiedById;
  document.editorVersion = current.editorVersion;
  for (const key of [
    "revisionCount",
    "stateGeneration",
    "collaboratorIds",
    "lastModifiedById",
    "editorVersion",
  ] as const) {
    document.changed(key, false);
  }
  return current.state;
}

/**
 * Records an API body update in the socket journal before saving its checkpoint.
 * The caller must save the new state in the same transaction.
 *
 * @param document the changed document.
 * @param baseline the state the mutation used while holding the document lock.
 * @param actorId the authorized editing user.
 * @param transaction the caller's write transaction.
 */
export async function stageDocumentContentWrite(
  document: Document,
  baseline: Uint8Array | null | undefined,
  actorId: string,
  transaction: Transaction
) {
  if (!document.changed("state") || !baseline || !document.state) {
    return;
  }

  await claimJournal(document.id, transaction);
  await allowCheckpointWrite(transaction);
  const bytes = Y.diffUpdate(
    document.state,
    Y.encodeStateVectorFromUpdate(baseline)
  );
  if (bytes.byteLength === 2 && bytes[0] === 0 && bytes[1] === 0) {
    return;
  }
  const entry = await appendLockedUpdate(
    {
      id: document.id,
      generation: document.stateGeneration,
      bytes,
      actorId,
      editorVersion: semver.valid(document.editorVersion),
    },
    transaction
  );
  await sealCheckpoint(document.id, entry.sequence, transaction);
}
