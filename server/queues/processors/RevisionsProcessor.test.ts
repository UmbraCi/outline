import { randomUUID } from "node:crypto";
import { QueryTypes } from "sequelize";
import * as Y from "yjs";
import type { ProsemirrorData } from "@shared/types";
import { createContext } from "@server/context";
import { Document, Event, Revision } from "@server/models";
import type { User } from "@server/models";
import { DocumentHelper } from "@server/models/helpers/DocumentHelper";
import Redis from "@server/storage/redis";
import { sequelize } from "@server/storage/database";
import { buildDocument, buildUser } from "@server/test/factories";
import { AuthenticationType } from "@server/types";
import type { DocumentEvent } from "@server/types";
import {
  appendLockedUpdate,
  applyJournal,
  lockJournal,
  readJournal,
} from "@server/collaboration/journal/journal";
import { projectJournal } from "@server/collaboration/journal/projectJournal";
import DocumentUpdateTextTask from "../tasks/DocumentUpdateTextTask";
import RevisionsProcessor from "./RevisionsProcessor";

const ip = "127.0.0.1";

const paragraph = (
  text: string,
  marks?: ProsemirrorData["marks"]
): ProsemirrorData => ({
  type: "doc",
  content: [{ type: "paragraph", content: [{ type: "text", text, marks }] }],
});

async function appendJournalEdit(
  document: Document,
  actor: User,
  value: string
) {
  const cut = await readJournal(document.id, "-1");
  const ydoc = new Y.Doc();
  try {
    if (!cut.state) {
      const state = Buffer.from(DocumentHelper.toState(document));
      await document.update({ state }, { hooks: false, silent: true });
      Y.applyUpdate(ydoc, state);
    }
    applyJournal(ydoc, cut);
    const vector = Y.encodeStateVector(ydoc);
    const block = new Y.XmlElement("paragraph");
    block.insert(0, [new Y.XmlText(value)]);
    ydoc.getXmlFragment("default").push([block]);

    await sequelize.transaction(async (transaction) => {
      const position = await lockJournal(document.id, transaction);
      await appendLockedUpdate(
        {
          id: document.id,
          generation: position.generation,
          bytes: Y.encodeStateAsUpdate(ydoc, vector),
          actorId: actor.id,
          editorVersion: null,
        },
        transaction
      );
    });
  } finally {
    ydoc.destroy();
  }
}

async function projectNextEvent(document: Document, expectedSequence?: string) {
  expect(await projectJournal(document.id)).toBe(true);
  const rows = await sequelize.query<{
    sequence: string;
    payload: DocumentEvent & { name: "documents.update" };
  }>(
    `DELETE FROM "documentCollaborationProjectionEvents"
      WHERE "documentId" = $documentId RETURNING sequence, payload`,
    { bind: { documentId: document.id }, type: QueryTypes.SELECT }
  );
  if (expectedSequence !== undefined) {
    expect(rows.map((row) => row.sequence)).toEqual([expectedSequence]);
  }
  return { ...rows[0].payload, name: "documents.update.debounced" } as const;
}

async function revisionCheckpoint(documentId: string) {
  const [row] = await sequelize.query<{ checkpoint: string }>(
    'SELECT "collaborationRevisionCheckpoint" AS checkpoint FROM documents WHERE id = $documentId',
    { bind: { documentId }, type: QueryTypes.SELECT }
  );
  return row.checkpoint;
}

describe("documents.update.debounced", () => {
  it("should create a revision", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
    });

    const processor = new RevisionsProcessor();
    await processor.perform({
      name: "documents.update.debounced",
      documentId: document.id,
      collectionId: document.collectionId!,
      teamId: document.teamId,
      actorId: document.createdById,
      createdAt: new Date().toISOString(),
      data: { done: true },
      authType: AuthenticationType.APP,
      ip,
    });
    const revision = await Revision.findOne({
      where: {
        documentId: document.id,
      },
      rejectOnEmpty: true,
    });
    const event = await Event.findLatest({ teamId: document.teamId });

    expect(revision.documentId).toBe(document.id);
    expect(revision.userId).toBe(document.createdById);
    expect(revision.createdAt).toEqual(document.updatedAt);
    expect(revision.sourceMetadata?.authType).toBe(AuthenticationType.APP);
    expect(event?.name).toBe("revisions.create");
    expect(event?.modelId).toBe(revision.id);
    expect(event?.authType).toBe(AuthenticationType.APP);
  });

  it("should not create a revision if identical to previous", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
    });
    await Revision.createFromDocument(createContext({ user }), document);
    const collaborator = await buildUser({ teamId: user.teamId });
    const key = Document.getCollaboratorKey(document.id);
    await Redis.defaultClient.zadd(key, 1, collaborator.id);

    const processor = new RevisionsProcessor();
    await processor.perform({
      name: "documents.update.debounced",
      documentId: document.id,
      collectionId: document.collectionId!,
      teamId: document.teamId,
      actorId: document.createdById,
      createdAt: new Date().toISOString(),
      data: { done: true },
      ip,
    });
    const amount = await Revision.count({
      where: {
        documentId: document.id,
      },
    });
    expect(amount).toBe(1);
    expect(await Redis.defaultClient.zrange(key, 0, -1)).toEqual([
      collaborator.id,
    ]);
  });

  it("should not create a revision if only comment marks changed", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      content: paragraph("Hello world"),
    });
    await Revision.createFromDocument(createContext({ user }), document);

    document.content = paragraph("Hello world", [
      { type: "comment", attrs: { id: randomUUID(), userId: user.id } },
    ]);
    await document.save();

    const processor = new RevisionsProcessor();
    await processor.perform({
      name: "documents.update.debounced",
      documentId: document.id,
      collectionId: document.collectionId!,
      teamId: document.teamId,
      actorId: document.createdById,
      createdAt: new Date().toISOString(),
      data: { done: true },
      ip,
    });
    expect(await Revision.count({ where: { documentId: document.id } })).toBe(
      1
    );
  });

  it("should create a revision if text changed alongside comment marks", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      content: paragraph("Hello world"),
    });
    await Revision.createFromDocument(createContext({ user }), document);

    document.content = paragraph("Hello there world", [
      { type: "comment", attrs: { id: randomUUID(), userId: user.id } },
    ]);
    await document.save();

    const processor = new RevisionsProcessor();
    await processor.perform({
      name: "documents.update.debounced",
      documentId: document.id,
      collectionId: document.collectionId!,
      teamId: document.teamId,
      actorId: document.createdById,
      createdAt: new Date().toISOString(),
      data: { done: true },
      ip,
    });
    expect(await Revision.count({ where: { documentId: document.id } })).toBe(
      2
    );
  });

  it("should consume attribution up to the cutoff when identical to previous", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
    });
    await Revision.createFromDocument(createContext({ user }), document);
    const included = await buildUser({ teamId: user.teamId });
    const later = await buildUser({ teamId: user.teamId });
    const key = Document.getCollaboratorKey(document.id);
    await Redis.defaultClient.zadd(key, 1, included.id);
    await Redis.defaultClient.zadd(key, 2, later.id);

    const processor = new RevisionsProcessor();
    await processor.perform({
      name: "documents.update",
      documentId: document.id,
      collectionId: document.collectionId!,
      teamId: document.teamId,
      actorId: document.createdById,
      createdAt: new Date().toISOString(),
      data: { done: true, collaborators: 1 },
      ip,
    });
    const amount = await Revision.count({
      where: {
        documentId: document.id,
      },
    });
    expect(amount).toBe(1);
    expect(await Redis.defaultClient.zrange(key, 0, -1)).toEqual([later.id]);
  });

  it("keeps one latest outbox event and attributes both projected batches to the revision", async () => {
    const user = await buildUser();
    const first = await buildUser({ teamId: user.teamId });
    const second = await buildUser({ teamId: user.teamId });
    const third = await buildUser({ teamId: user.teamId });
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      content: paragraph("baseline"),
    });
    await Revision.createFromDocument(createContext({ user }), document);

    await appendJournalEdit(document, first, " from first");
    expect(await projectJournal(document.id)).toBe(true);
    await appendJournalEdit(document, second, " from second");
    const delayed = await projectNextEvent(document, "2");
    expect(delayed.actorId).toBe(second.id);
    expect(delayed.data).toEqual({
      multiplayer: true,
      title: document.title,
      done: false,
    });
    const processor = new RevisionsProcessor();
    await processor.perform(delayed);

    let latest = await Revision.findLatest(document.id);
    expect(latest && DocumentHelper.toPlainText(latest)).toMatch(
      /from first[\s\S]*from second/
    );
    expect(latest?.collaboratorIds).toEqual([first.id, second.id]);
    expect(await revisionCheckpoint(document.id)).toBe("2");

    const revisionCount = await Revision.count({
      where: { documentId: document.id },
    });
    await processor.perform(delayed);
    expect(await Revision.count({ where: { documentId: document.id } })).toBe(
      revisionCount
    );
    expect(await revisionCheckpoint(document.id)).toBe("2");

    await appendJournalEdit(document, third, " from third");
    const next = await projectNextEvent(document);
    await processor.perform(next);

    latest = await Revision.findLatest(document.id);
    expect(latest?.collaboratorIds).toEqual([third.id]);
    expect(await revisionCheckpoint(document.id)).toBe("3");
  });

  it("reads the projected body and its authors after an in-flight writer commits, even for a legacy job", async () => {
    const user = await buildUser();
    const author = await buildUser({ teamId: user.teamId });
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      content: paragraph("before"),
    });
    const previous = await Revision.createFromDocument(
      createContext({ user }),
      document
    );
    await appendJournalEdit(document, author, "after");
    const transaction = await sequelize.transaction();
    let task: Promise<void> | undefined;
    try {
      await lockJournal(document.id, transaction);
      await sequelize.query(
        `UPDATE documents SET content = $content::jsonb, "updatedAt" = $updatedAt,
           "lastModifiedById" = $author, "collaborationCheckpoint" = 1 WHERE id = $id`,
        {
          bind: {
            id: document.id,
            author: author.id,
            updatedAt: previous.createdAt,
            content: JSON.stringify(paragraph("after")),
          },
          transaction,
        }
      );
      const [writer] = await sequelize.query<{ pid: number }>(
        "SELECT pg_backend_pid() AS pid",
        {
          type: QueryTypes.SELECT,
          transaction,
        }
      );
      let finished = false;
      task = new RevisionsProcessor()
        .perform({
          name: "documents.update.debounced",
          documentId: document.id,
          collectionId: document.collectionId!,
          teamId: user.teamId,
          actorId: user.id,
          createdAt: new Date().toISOString(),
          data: { done: true },
          ip,
        })
        .then(() => {
          finished = true;
        });
      await vi.waitFor(async () => {
        const [wait] = await sequelize.query<{ blocked: boolean }>(
          "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $pid::int = ANY(pg_blocking_pids(pid))) AS blocked",
          { bind: { pid: writer.pid }, type: QueryTypes.SELECT }
        );
        expect(finished || wait.blocked).toBe(true);
      });
      expect(finished).toBe(false);
    } finally {
      await transaction.commit();
      await task;
    }
    const latest = await Revision.findLatest(document.id);
    expect(latest?.createdAt.getTime()).toBeGreaterThan(
      previous.createdAt.getTime()
    );
    expect(latest?.content).toEqual(paragraph("after"));
    expect(latest?.collaboratorIds).toEqual([author.id]);
    expect(await revisionCheckpoint(document.id)).toBe("1");
  });

  it("releases the document lock for Redis and retries a failed enqueue after commit", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      content: paragraph("before"),
    });
    await appendJournalEdit(document, user, "after");
    const projected = await projectNextEvent(document);
    const event = { ...projected, data: { done: true, collaborators: 1 } };
    const key = Document.getCollaboratorKey(document.id);
    await Redis.defaultClient.zadd(key, 1, user.id);
    const checkUnlocked = () =>
      sequelize.query(
        "SELECT id FROM documents WHERE id = $id FOR NO KEY UPDATE NOWAIT",
        { bind: { id: document.id } }
      );
    const read = Redis.defaultClient.zrangebyscore.bind(Redis.defaultClient);
    const lookup = vi
      .spyOn(Redis.defaultClient, "zrangebyscore")
      .mockImplementationOnce(async () => {
        await checkUnlocked();
        return read(key, "-inf", 1);
      });
    const schedule = vi.spyOn(DocumentUpdateTextTask.prototype, "schedule");
    schedule.mockClear();
    schedule.mockImplementationOnce(async () => {
      await checkUnlocked();
      throw new Error("queue unavailable");
    });
    try {
      const processor = new RevisionsProcessor();
      await expect(processor.perform(event)).rejects.toThrow(
        "queue unavailable"
      );
      const revision = await Revision.findLatest(document.id);
      expect(revision?.collaboratorIds).toEqual([user.id]);
      expect(await revisionCheckpoint(document.id)).toBe("1");
      expect(await Redis.defaultClient.zrange(key, 0, -1)).toEqual([]);
      await processor.perform(event);
      expect(await Revision.count({ where: { documentId: document.id } })).toBe(
        1
      );
      expect(schedule).toHaveBeenCalledTimes(2);
      expect(schedule.mock.calls[1][1]?.jobId).toBeTruthy();
      expect(schedule.mock.calls[1][1]?.jobId).toBe(
        schedule.mock.calls[0][1]?.jobId
      );
    } finally {
      lookup.mockRestore();
    }
  });

  it("serializes concurrent delayed events into one revision", async () => {
    const user = await buildUser();
    const first = await buildUser({ teamId: user.teamId });
    const second = await buildUser({ teamId: user.teamId });
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      content: paragraph("baseline"),
    });
    await Revision.createFromDocument(createContext({ user }), document);

    await appendJournalEdit(document, first, " first");
    const firstEvent = await projectNextEvent(document);
    await appendJournalEdit(document, second, " second");
    const secondEvent = await projectNextEvent(document);

    const originalCreate = Revision.createFromDocument.bind(Revision);
    let firstCreateStarted: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      firstCreateStarted = resolve;
    });
    let delayed = true;
    const create = vi
      .spyOn(Revision, "createFromDocument")
      .mockImplementation(async (...args) => {
        if (delayed) {
          delayed = false;
          firstCreateStarted?.();
          await new Promise((resolve) => setTimeout(resolve, 200));
        }
        return originalCreate(...args);
      });

    const processor = new RevisionsProcessor();
    const firstRun = processor.perform(firstEvent);
    await started;
    const secondRun = processor.perform(secondEvent);
    await Promise.all([firstRun, secondRun]);
    create.mockRestore();

    expect(await Revision.count({ where: { documentId: document.id } })).toBe(
      2
    );
    const latest = await Revision.findLatest(document.id);
    expect(latest?.collaboratorIds).toEqual([first.id, second.id]);
    expect(await revisionCheckpoint(document.id)).toBe("2");
  });

  it("does not advance the journal cutoff when revision creation rolls back", async () => {
    const user = await buildUser();
    const first = await buildUser({ teamId: user.teamId });
    const second = await buildUser({ teamId: user.teamId });
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      content: paragraph("baseline"),
    });
    await Revision.createFromDocument(createContext({ user }), document);

    await appendJournalEdit(document, first, " first");
    await projectNextEvent(document);
    await appendJournalEdit(document, second, " second");
    const delayed = await projectNextEvent(document);

    const originalCreate = Revision.createFromDocument.bind(Revision);
    const create = vi
      .spyOn(Revision, "createFromDocument")
      .mockImplementationOnce(async (...args) => {
        await originalCreate(...args);
        throw new Error("forced failure");
      });
    await expect(new RevisionsProcessor().perform(delayed)).rejects.toThrow(
      "forced failure"
    );
    create.mockRestore();

    expect(await Revision.count({ where: { documentId: document.id } })).toBe(
      1
    );
    expect(await revisionCheckpoint(document.id)).toBe("0");

    await new RevisionsProcessor().perform(delayed);
    const latest = await Revision.findLatest(document.id);
    expect(latest?.collaboratorIds).toEqual([first.id, second.id]);
    expect(await revisionCheckpoint(document.id)).toBe("2");
  });
});

describe("documents.update", () => {
  it("should update the text of a new document", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
    });
    const schedule = vi.spyOn(DocumentUpdateTextTask.prototype, "schedule");
    schedule.mockClear();

    const processor = new RevisionsProcessor();
    await processor.perform({
      name: "documents.update",
      documentId: document.id,
      collectionId: document.collectionId!,
      teamId: document.teamId,
      actorId: document.createdById,
      createdAt: new Date().toISOString(),
      data: { done: false },
      ip,
    });

    expect(schedule).toHaveBeenCalledTimes(1);
    expect(await Revision.count({ where: { documentId: document.id } })).toBe(
      0
    );
  });

  it("should not update the text of an older document", async () => {
    const user = await buildUser();
    const document = await buildDocument({
      teamId: user.teamId,
      userId: user.id,
      createdAt: new Date("2020-01-01"),
      updatedAt: new Date("2020-01-01"),
      publishedAt: new Date("2020-01-01"),
    });
    const schedule = vi.spyOn(DocumentUpdateTextTask.prototype, "schedule");
    schedule.mockClear();

    const processor = new RevisionsProcessor();
    await processor.perform({
      name: "documents.update",
      documentId: document.id,
      collectionId: document.collectionId!,
      teamId: document.teamId,
      actorId: document.createdById,
      createdAt: new Date().toISOString(),
      data: { done: false },
      ip,
    });

    expect(schedule).not.toHaveBeenCalled();
  });
});
