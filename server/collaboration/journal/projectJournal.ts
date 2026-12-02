import childProcess from "node:child_process";
import { totalmem } from "node:os";
import path from "node:path";
import isEqual from "fast-deep-equal";
import { QueryTypes, type Transaction } from "sequelize";
import semver from "semver";
import { toError } from "@shared/utils/error";
import { ServiceUnavailableError } from "@server/errors";
import Logger from "@server/logging/Logger";
import { Document } from "@server/models";
import { globalEventQueue } from "@server/queues";
import { sequelize } from "@server/storage/database";
import { AuthenticationType } from "@server/types";
import { ShutdownHelper, ShutdownOrder } from "@server/utils/ShutdownHelper";
import {
  allowCheckpointWrite,
  lockJournal,
  readJournal,
  sealCheckpoint,
} from "./journal";
import { assertRequestProjectionBudget } from "./requestProjection";
import { renderJournalCut } from "./renderJournalCut";

type Cut = Awaited<ReturnType<typeof readJournal>>;

type RenderedCut = ReturnType<typeof renderJournalCut>;

const isolatedProjectionThreshold = 256 * 1024;
let projectionChildRunning = false;

/** Converts large cuts outside the service process and limits the child heap. */
async function renderCut(cut: Cut): Promise<RenderedCut | undefined> {
  const bytes =
    (cut.state?.byteLength ?? 0) +
    cut.entries.reduce((total, entry) => total + entry.update.byteLength, 0);
  if (bytes < isolatedProjectionThreshold) {
    return renderJournalCut(cut);
  }
  const constrained = process.constrainedMemory();
  const limited = !!constrained && constrained < totalmem();
  const heapMiB = limited
    ? Math.min(
        384,
        Math.floor((process.availableMemory() / 1024 / 1024 - 128) * 0.7)
      )
    : 384;
  if (projectionChildRunning || heapMiB < 128) {
    return;
  }

  projectionChildRunning = true;
  try {
    return await new Promise<RenderedCut | undefined>((resolve) => {
      const test = !!process.env.VITEST;
      const child = childProcess.fork(
        path.join(__dirname, `renderJournalCut.${test ? "ts" : "js"}`),
        [],
        {
          execArgv: [
            `--max-old-space-size=${heapMiB}`,
            ...(test
              ? [
                  "--require",
                  path.join(__dirname, "../../test/registerSwc.cjs"),
                ]
              : []),
          ],
          env: {
            ...process.env,
            NODE_OPTIONS: "",
            OUTLINE_JOURNAL_PROJECTOR_CHILD: "1",
          },
          serialization: "advanced",
          stdio: ["ignore", "ignore", "ignore", "ipc"],
        }
      );
      let result: RenderedCut | undefined;
      const timeout = setTimeout(() => child.kill("SIGKILL"), 10_000);
      const memoryWatch = limited
        ? setInterval(() => {
            if (process.availableMemory() < 128 * 1024 * 1024) {
              child.kill("SIGKILL");
            }
          }, 250)
        : undefined;
      child.on("message", (message: { result?: RenderedCut }) => {
        result = message.result;
      });
      child.on("error", () => child.kill("SIGKILL"));
      child.once("close", (code) => {
        clearTimeout(timeout);
        clearInterval(memoryWatch);
        resolve(
          code === 0 && result && Buffer.isBuffer(result.state)
            ? result
            : undefined
        );
      });
      child.send(cut, (error) => {
        if (error) {
          child.kill("SIGKILL");
        }
      });
    });
  } catch (error) {
    Logger.warn("Unable to start collaboration projection", {
      message: toError(error).message,
    });
    return undefined;
  } finally {
    projectionChildRunning = false;
  }
}

const projectionFields = [
  "id",
  "teamId",
  "collectionId",
  "title",
  "deletedAt",
  "content",
  "collaboratorIds",
  "lastModifiedById",
  "revisionCount",
  "editorVersion",
];

/**
 * Publishes a same-generation checkpoint without overwriting a concurrent API write.
 *
 * @param id the document to project.
 * @returns whether a checkpoint was published.
 */
export async function projectJournal(id: string) {
  const cut = await readJournal(id, "-1", { limit: 32, includeDeleted: true });
  if (!cut.entries.length) {
    return false;
  }

  const rendered = await renderCut(cut);
  if (!rendered) {
    Logger.warn("Unable to project collaborative document; will retry", {
      documentId: id,
    });
    return false;
  }
  return sequelize.transaction(async (transaction) => {
    const current = await lockJournal(id, transaction, true);
    if (
      current.checkpoint !== cut.checkpoint ||
      current.generation !== cut.generation
    ) {
      return false;
    }

    await storeProjection(id, cut, rendered, transaction);
    return true;
  });
}

/**
 * Catches the body up to the authoritative log while an API writer holds the lock.
 *
 * @param id the canonical document id.
 * @param transaction the API write transaction.
 * @returns the authoritative checkpoint row and its journal position.
 */
export async function prepareProjectionForWrite(
  id: string,
  transaction: Transaction
) {
  const position = await lockJournal(id, transaction);
  if (position.head !== position.checkpoint) {
    await assertRequestProjectionBudget(id, transaction);
    const cut = await readJournal(id, "-1", { transaction });
    const rendered = await renderCut(cut);
    if (!rendered) {
      throw ServiceUnavailableError(
        "Document changes are being processed. Try again shortly."
      );
    }
    await storeProjection(id, cut, rendered, transaction);
  }

  return Document.unscoped().findOne({
    attributes: [
      "id",
      "state",
      "stateGeneration",
      "content",
      "text",
      "revisionCount",
      "collaboratorIds",
      "lastModifiedById",
      "editorVersion",
    ],
    where: { id },
    rejectOnEmpty: true,
    transaction,
  });
}

async function storeProjection(
  id: string,
  cut: Cut,
  rendered: RenderedCut,
  transaction: Transaction
) {
  const last = cut.entries[cut.entries.length - 1];
  if (!last) {
    throw new Error("Cannot publish an empty collaboration cut");
  }
  const row = await Document.unscoped().findOne({
    where: { id },
    attributes: projectionFields,
    transaction,
    paranoid: false,
    rejectOnEmpty: true,
  });

  const changed = !isEqual(row.content, rendered.content);
  const collaborators = Array.from(
    new Set(cut.entries.map((entry) => entry.actorId))
  );
  const editorVersion = cut.entries.reduce(
    (newest, entry) =>
      entry.editorVersion &&
      (!semver.valid(newest) ||
        semver.gt(entry.editorVersion, newest ?? "0.0.0"))
        ? entry.editorVersion
        : newest,
    row.editorVersion
  );
  await allowCheckpointWrite(transaction);
  await row.update(
    {
      state: rendered.state,
      ...(changed && {
        content: rendered.content,
        // Keep the legacy Markdown column in sync for upstream consumers.
        ...rendered.legacyMarkdown,
        revisionCount: row.revisionCount + 1,
        collaboratorIds: Array.from(
          new Set([...(row.collaboratorIds ?? []), ...collaborators])
        ),
        lastModifiedById: row.deletedAt ? row.lastModifiedById : last.actorId,
        editorVersion,
      }),
    },
    { transaction, hooks: false, validate: false, silent: !changed }
  );
  await sealCheckpoint(id, last.sequence, transaction);

  if (changed) {
    const payload = {
      name: "documents.update",
      documentId: id,
      collectionId: row.collectionId,
      teamId: row.teamId,
      actorId: last.actorId,
      createdAt: new Date().toISOString(),
      authType: AuthenticationType.APP,
      data: {
        multiplayer: true,
        title: row.title,
        done: false,
      },
    };
    await sequelize.query(
      `INSERT INTO "documentCollaborationProjectionEvents" ("documentId", sequence, payload)
         VALUES ($id, $sequence, $payload::jsonb)
       ON CONFLICT ("documentId") DO UPDATE SET
         sequence = EXCLUDED.sequence,
         payload = EXCLUDED.payload`,
      {
        bind: { id, sequence: last.sequence, payload: JSON.stringify(payload) },
        transaction,
      }
    );
  }
}

/** Starts the worker's incremental projector and its bounded payload reclamation. */
export function startJournalProjection() {
  let stop = false;
  let active: Promise<void> | undefined;
  const tick = () => {
    active ??= projectNext()
      .catch((error) => {
        Logger.error("Collaboration journal worker failed", toError(error));
      })
      .finally(() => {
        active = undefined;
      });
  };

  async function projectNext() {
    for (let batch = 0; batch < 16 && !stop; batch++) {
      const [pending] = await sequelize.query<{ id: string }>(
        `WITH next AS (
           SELECT id FROM documents
           WHERE "collaborationCheckpoint" < "collaborationHead"
             AND ("collaborationRetryAt" IS NULL OR "collaborationRetryAt" <= now())
           ORDER BY "collaborationRetryAt" NULLS FIRST, id
           LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED
         )
         UPDATE documents d SET "collaborationRetryAt" = now() + interval '30 seconds'
         FROM next WHERE d.id = next.id RETURNING d.id`,
        { type: QueryTypes.SELECT }
      );
      if (!pending) {
        break;
      }
      try {
        if (!(await projectJournal(pending.id))) {
          break;
        }
      } catch (error) {
        Logger.error(
          "Unable to project collaborative document",
          toError(error),
          { documentId: pending.id }
        );
      }
    }

    await pruneJournalPayloads();
    await dispatchProjectionEvents();
  }

  const timer = setInterval(tick, 2000).unref();
  tick();
  ShutdownHelper.add(
    "collaboration projection",
    ShutdownOrder.normal,
    async () => {
      stop = true;
      clearInterval(timer);
      await active;
    }
  );
}

/**
 * Drops covered bytes in small batches while keeping exact retry receipts.
 *
 * @param retentionSeconds the time to retain covered payloads for live rooms.
 * @returns completion when one reclamation batch is committed.
 */
export async function pruneJournalPayloads(retentionSeconds = 60) {
  await sequelize.query(
    `WITH covered AS (
       SELECT u."documentId", u.sequence FROM "documentCollaborationUpdates" u
       JOIN documents d ON d.id = u."documentId"
       WHERE u.update IS NOT NULL AND u.sequence <= d."collaborationCheckpoint"
         AND u."createdAt" < now() - ($retentionSeconds * interval '1 second')
       ORDER BY u."documentId", u.sequence LIMIT 256 FOR UPDATE OF u SKIP LOCKED
     )
     UPDATE "documentCollaborationUpdates" u SET update = NULL
     FROM covered WHERE u."documentId" = covered."documentId" AND u.sequence = covered.sequence`,
    { bind: { retentionSeconds } }
  );
}

/** Enqueues projected changes durably enough to retry after a worker restart. */
export async function dispatchProjectionEvents() {
  const pending = await sequelize.query<{
    documentId: string;
    sequence: string;
    payload: object;
  }>(
    'SELECT "documentId", sequence, payload FROM "documentCollaborationProjectionEvents" ORDER BY "documentId" LIMIT 64',
    { type: QueryTypes.SELECT }
  );
  for (const { documentId, sequence, payload } of pending) {
    await globalEventQueue().add(payload, {
      jobId: `collaboration-projection-${documentId}-${sequence}`,
    });
    await sequelize.query(
      'DELETE FROM "documentCollaborationProjectionEvents" WHERE "documentId" = $documentId AND sequence = $sequence',
      { bind: { documentId, sequence } }
    );
  }
}
