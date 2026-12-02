import { createHash } from "node:crypto";
import type {
  Connection,
  Extension,
  beforeHandleMessagePayload,
  onConfigurePayload,
  onLoadDocumentPayload,
} from "@hocuspocus/server";
import { QueryTypes } from "sequelize";
import semver from "semver";
import * as Y from "yjs";
import {
  AuthorizationFailed,
  DocumentReset,
} from "@shared/collaboration/CloseEvents";
import { parseDocumentName } from "@shared/collaboration/documentName";
import {
  durableSyncParameter,
  durableSyncReceiptPrefix,
  isServerBroadcastFrame,
  readCollaborationUpdate,
} from "@shared/collaboration/durableSync";
import { toError } from "@shared/utils/error";
import Logger from "@server/logging/Logger";
import Document from "@server/models/Document";
import { ProsemirrorHelper } from "@server/models/helpers/ProsemirrorHelper";
import { sequelize } from "@server/storage/database";
import RedisAdapter from "@server/storage/redis";
import type { withContext } from "@server/collaboration/types";
import {
  allowCheckpointWrite,
  appendLockedUpdate,
  applyJournal,
  claimJournal,
  journalNotificationChannel,
  lockJournal,
  readJournal,
} from "./journal";

const replayBatchSize = 32;

/** Persists authenticated socket updates before Hocuspocus applies or broadcasts them. */
export class JournalCollaborationExtension implements Extension {
  private readonly positions = new WeakMap<Y.Doc, string>();
  private readonly loading = new WeakMap<Y.Doc, Promise<void>>();
  private readonly messages = new WeakMap<Connection, Promise<void>>();
  private readonly notified = new Set<string>();
  private instance?: onConfigurePayload["instance"];
  private notificationTimer?: ReturnType<typeof setTimeout>;
  private subscriber?: RedisAdapter;
  private timer?: ReturnType<typeof setInterval>;
  private polling = false;

  /** Starts catch-up from PostgreSQL even when a Redis notification is lost.
   *
   * @param data the collaboration server instance.
   */
  async onConfigure({ instance }: onConfigurePayload) {
    this.instance = instance;
    this.timer = setInterval(() => this.poll(), 2000).unref();
    this.subscriber = RedisAdapter.collaborationSubscriber;
    this.subscriber.on("message", this.handleNotification);
    void this.subscriber
      .subscribe(journalNotificationChannel)
      .catch((error) => {
        Logger.warn(
          "Unable to subscribe to collaboration journal notifications",
          {
            message: toError(error).message,
          }
        );
      });
  }

  /** Stops polling and removes the journal subscription on server shutdown. */
  async onDestroy() {
    this.instance = undefined;
    clearInterval(this.timer);
    clearTimeout(this.notificationTimer);
    this.subscriber?.off("message", this.handleNotification);
    void this.subscriber
      ?.unsubscribe(journalNotificationChannel)
      .catch((error) => {
        Logger.warn(
          "Unable to unsubscribe from collaboration journal notifications",
          {
            message: toError(error).message,
          }
        );
      });
  }

  private handleNotification = (channel: string, documentId: string) => {
    if (channel !== journalNotificationChannel) {
      return;
    }
    this.notified.add(documentId);
    this.notificationTimer ??= setTimeout(() => {
      this.notificationTimer = undefined;
      this.poll(new Set(this.notified));
    }, 25).unref();
  };

  private poll(ids?: Set<string>) {
    const instance = this.instance;
    if (this.polling || !instance?.documents.size) {
      if (!instance?.documents.size) {
        this.notified.clear();
      }
      return;
    }
    this.notified.clear();
    this.polling = true;
    void this.catchUp(instance, ids)
      .catch((error) => {
        Logger.error("Unable to catch up collaborative rooms", toError(error));
      })
      .finally(() => {
        this.polling = false;
      });
  }

  /** Loads existing state and its committed suffix, initializing legacy rows when required.
   *
   * @param data the room to load.
   */
  async onLoadDocument(data: onLoadDocumentPayload) {
    const loading = this.loadRoom(data);
    this.loading.set(data.document, loading);
    try {
      await loading;
    } finally {
      this.loading.delete(data.document);
    }
  }

  private async loadRoom({ documentName, document }: onLoadDocumentPayload) {
    const name = parseDocumentName(documentName);
    if (!name) {
      throw DocumentReset;
    }
    const { documentId, stateGeneration } = name;
    let cut = await readJournal(documentId, "-1", { limit: replayBatchSize });
    if (cut.generation !== stateGeneration) {
      throw DocumentReset;
    }

    if (!cut.managed || !cut.state) {
      await sequelize.transaction(async (transaction) => {
        const position = await lockJournal(documentId, transaction);
        if (position.generation !== stateGeneration) {
          throw DocumentReset;
        }
        const row = await Document.unscoped().findOne({
          attributes: ["id", "state", "content", "text"],
          where: { id: documentId },
          rejectOnEmpty: true,
          transaction,
        });
        if (!row.state) {
          // Older rows may have Markdown as their only persisted body.
          const source = ProsemirrorHelper.toYDoc(
            row.content ?? row.getDataValue("text")
          );
          try {
            await allowCheckpointWrite(transaction);
            await row.update(
              { state: ProsemirrorHelper.toState(source) },
              {
                hooks: false,
                silent: true,
                transaction,
              }
            );
          } finally {
            source.destroy();
          }
        }
        await claimJournal(documentId, transaction);
      });
      cut = await readJournal(documentId, "-1", { limit: replayBatchSize });
      if (cut.generation !== stateGeneration) {
        throw DocumentReset;
      }
    }

    applyJournal(document, cut, "collaboration-journal");
    const target = BigInt(cut.head);
    while (BigInt(cut.through) < target) {
      const next = await readJournal(documentId, cut.through, {
        limit: replayBatchSize,
      });
      if (next.generation !== stateGeneration || next.through === cut.through) {
        throw DocumentReset;
      }
      applyJournal(document, next, "collaboration-journal");
      cut = next;
    }
    this.positions.set(document, cut.through);
  }

  /**
   * Serializes each socket's updates before applying them.
   *
   * @param data the socket and native protocol frame.
   * @returns completion once the message can be passed to the native handler.
   */
  async beforeHandleMessage(data: withContext<beforeHandleMessagePayload>) {
    const connection = data.document
      .getConnections()
      .find((item) => item.socketId === data.socketId);
    if (!connection) {
      throw DocumentReset;
    }
    if (isServerBroadcastFrame(data.update)) {
      throw AuthorizationFailed;
    }

    const previous = this.messages.get(connection) ?? Promise.resolve();
    const current = previous.then(async () => {
      await this.loading.get(data.document);
      if (!this.positions.has(data.document)) {
        throw {
          code: 1013,
          reason: "Collaborative document is loading; reconnecting",
        };
      }
      const update = readCollaborationUpdate(data.update);
      if (update) {
        await this.commitMessage(data, connection, update);
      }
    });
    this.messages.set(connection, current);
    try {
      await current;
    } finally {
      if (this.messages.get(connection) === current) {
        this.messages.delete(connection);
      }
    }
  }

  private async commitMessage(
    data: withContext<beforeHandleMessagePayload>,
    connection: Connection,
    update: NonNullable<ReturnType<typeof readCollaborationUpdate>>
  ) {
    const { documentName, requestParameters, context } = data;
    const name = parseDocumentName(documentName);
    if (!name || !context.user) {
      throw DocumentReset;
    }

    const { bytes, handshake } = update;
    const empty = bytes.byteLength === 2 && bytes[0] === 0 && bytes[1] === 0;
    if (connection.readOnly && !empty) {
      return;
    }
    const { id: actorId } = context.user;
    const version = requestParameters.get("editorVersion");
    let digest: string;
    try {
      if (empty) {
        digest = createHash("sha256").update(bytes).digest("hex");
      } else {
        // Validate the binary before creating a durable replay record.
        Y.decodeUpdate(bytes);
        const result = await sequelize.transaction(async (transaction) => {
          const position = await lockJournal(name.documentId, transaction);
          if (position.generation !== name.stateGeneration) {
            throw DocumentReset;
          }
          return appendLockedUpdate(
            {
              id: name.documentId,
              generation: name.stateGeneration,
              bytes,
              actorId,
              editorVersion: semver.valid(version) ? version : null,
            },
            transaction
          );
        });
        digest = result.digest;
      }
    } catch (error) {
      if (error === DocumentReset) {
        throw error;
      }
      Logger.error("Unable to commit collaborative update", toError(error), {
        documentId: name.documentId,
      });
      throw {
        code: 1013,
        reason: "Collaborative update could not be saved; reconnecting",
      };
    }

    if (requestParameters.has(durableSyncParameter)) {
      connection.sendStateless(
        `${durableSyncReceiptPrefix}${handshake ? "sync" : "edit"}:${digest}`
      );
    }
  }

  private async catchUp(
    instance: onConfigurePayload["instance"],
    ids?: Set<string>
  ) {
    const rooms = Array.from(instance.documents.entries()).flatMap(
      ([name, document]) => {
        const parsed = parseDocumentName(name);
        const head = this.positions.get(document);
        return parsed &&
          head !== undefined &&
          (!ids || ids.has(parsed.documentId))
          ? [{ ...parsed, document, head }]
          : [];
      }
    );
    if (!rooms.length) {
      return;
    }

    const heads = await sequelize.query<{
      id: string;
      generation: number;
      head: string;
    }>(
      `SELECT id, "stateGeneration" AS generation, "collaborationHead" AS head
         FROM documents WHERE id = ANY($ids::uuid[]) AND "deletedAt" IS NULL`,
      {
        bind: { ids: rooms.map(({ documentId }) => documentId) },
        type: QueryTypes.SELECT,
      }
    );
    const positions = new Map(heads.map((row) => [row.id, row]));
    for (const room of rooms) {
      try {
        const position = positions.get(room.documentId);
        if (position?.generation !== room.stateGeneration) {
          throw DocumentReset;
        }
        if (position.head === room.head) {
          continue;
        }

        const cut = await readJournal(room.documentId, room.head, {
          limit: replayBatchSize,
        });
        if (cut.generation !== room.stateGeneration) {
          throw DocumentReset;
        }
        if (!room.document.isDestroyed) {
          applyJournal(room.document, cut, null);
          this.positions.set(room.document, cut.through);
        }
      } catch (error) {
        if (error === DocumentReset) {
          room.document
            .getConnections()
            .forEach((connection) => connection.close(DocumentReset));
        } else {
          Logger.error(
            "Unable to replay collaborative updates",
            toError(error),
            {
              documentId: room.documentId,
            }
          );
        }
      }
    }
  }
}
