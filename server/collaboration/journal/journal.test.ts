import { createHash } from "node:crypto";
import childProcess from "node:child_process";
import { Hocuspocus, OutgoingMessage } from "@hocuspocus/server";
import { HocuspocusProvider } from "@hocuspocus/provider";
import Redis from "ioredis";
import JWT from "jsonwebtoken";
import { QueryTypes } from "sequelize";
import WebSocket from "ws";
import * as Y from "yjs";
import { buildDocumentName } from "@shared/collaboration/documentName";
import {
  durableSyncParameter,
  durableSyncReceiptPrefix,
  readCollaborationUpdate,
} from "@shared/collaboration/durableSync";
import { DocumentValidation } from "@shared/validations";
import AuthenticationExtension from "@server/collaboration/AuthenticationExtension";
import documentUpdater from "@server/commands/documentUpdater";
import { createContext } from "@server/context";
import { parser, schema } from "@server/editor";
import type { Document } from "@server/models";
import { yXmlFragmentToProseMirrorRootNode } from "y-prosemirror";
import { DocumentHelper } from "@server/models/helpers/DocumentHelper";
import { sequelize } from "@server/storage/database";
import RedisAdapter from "@server/storage/redis";
import { buildDocument, buildUser, buildViewer } from "@server/test/factories";
import { TextEditMode } from "@shared/types";
import { JournalAwarenessRedis } from "./JournalAwarenessRedis";
import { JournalCollaborationExtension } from "./JournalCollaborationExtension";
import {
  appendLockedUpdate,
  applyJournal,
  lockJournal,
  readJournal,
} from "./journal";
import { projectJournal, pruneJournalPayloads } from "./projectJournal";

async function loadText(id: string) {
  const cut = await readJournal(id, "-1");
  const doc = new Y.Doc();
  try {
    applyJournal(doc, cut);
    return yXmlFragmentToProseMirrorRootNode(
      doc.getXmlFragment("default"),
      schema
    ).textContent;
  } finally {
    doc.destroy();
  }
}

function append(doc: Y.Doc, value: string) {
  const paragraph = doc.getXmlFragment("default").get(0);
  if (!(paragraph instanceof Y.XmlElement)) {
    throw new Error("Expected existing paragraph");
  }
  const text = paragraph.get(0);
  if (!(text instanceof Y.XmlText)) {
    throw new Error("Expected existing text");
  }
  text.insert(text.length, value);
}

function captureUpdate(doc: Y.Doc, value: string) {
  let bytes: Uint8Array | undefined;
  doc.once("update", (update: Uint8Array) => {
    bytes = update;
  });
  append(doc, value);
  if (!bytes) {
    throw new Error("No update emitted");
  }
  return bytes;
}

function receipt(bytes: Uint8Array) {
  return `${durableSyncReceiptPrefix}edit:${createHash("sha256").update(bytes).digest("hex")}`;
}

describe("durable collaboration journal over WebSocket", () => {
  const servers: Hocuspocus[] = [];
  const clients: HocuspocusProvider[] = [];

  afterEach(async () => {
    clients.splice(0).forEach((client) => {
      client.destroy();
      client.document.destroy();
    });
    for (const server of servers.splice(0)) {
      await server.destroy();
    }
  });

  async function listen(awareness?: JournalAwarenessRedis) {
    const journal = new JournalCollaborationExtension();
    const server = new Hocuspocus({
      address: "127.0.0.1",
      quiet: true,
      extensions: [
        ...(awareness ? [awareness] : []),
        new AuthenticationExtension(),
        journal,
      ],
    });
    await server.listen(0);
    servers.push(server);
    return server;
  }

  it("opens a Markdown-only cold room and commits an edit while Redis presence subscription is stalled", async () => {
    const awareness = new JournalAwarenessRedis({
      createClient: () => new Redis({ lazyConnect: true }),
    });
    const subscription = vi
      .spyOn(awareness.sub, "psubscribe")
      .mockImplementation(() => new Promise(() => {}));
    vi.spyOn(awareness.sub, "punsubscribe").mockResolvedValue(0);
    vi.spyOn(awareness.pub, "publishBuffer").mockRejectedValue(
      new Error("Redis unavailable")
    );
    const actor = await buildUser();
    const document = await buildDocument({
      teamId: actor.teamId,
      userId: actor.id,
      content: null,
    });
    const { provider, received } = await connect(
      await listen(awareness),
      document,
      actor
    );
    expect(subscription).toHaveBeenCalledOnce();
    const update = captureUpdate(provider.document, " saved without presence");

    await vi.waitFor(() => expect(received).toContain(receipt(update)));
    expect(await loadText(document.id)).toContain(
      `${document.getDataValue("text")} saved without presence`
    );
  }, 12_000);

  it("discovers awareness already present on another instance", async () => {
    const redis = RedisAdapter.collaborationClient;
    const actor = await buildUser();
    const document = await buildDocument({
      teamId: actor.teamId,
      userId: actor.id,
    });
    const first = await listen(new JournalAwarenessRedis({ redis }));
    const { provider: editor } = await connect(first, document, actor);
    editor.setAwarenessField("presenceTest", "first editor");
    await vi.waitFor(() => {
      expect(
        first.documents
          .get(editor.configuration.name)
          ?.awareness.getStates()
          .get(editor.document.clientID)
      ).toMatchObject({
        presenceTest: "first editor",
      });
    });

    const second = await listen(new JournalAwarenessRedis({ redis }));
    const { provider: observer } = await connect(second, document, actor);
    await vi.waitFor(() => {
      expect(
        observer.awareness?.getStates().get(editor.document.clientID)
      ).toMatchObject({
        presenceTest: "first editor",
      });
    });
  });

  it("does not persist or acknowledge edits from a read-only connection", async () => {
    const editor = await buildUser();
    const viewer = await buildViewer({ teamId: editor.teamId });
    const document = await buildDocument({
      teamId: editor.teamId,
      userId: editor.id,
      content: parser.parse("baseline").toJSON(),
    });
    const serving = await listen();
    const journal = serving.configuration.extensions.find(
      (extension) => extension instanceof JournalCollaborationExtension
    );
    if (!(journal instanceof JournalCollaborationExtension)) {
      throw new Error("Expected the journal extension");
    }
    const handled = vi.spyOn(journal, "beforeHandleMessage");
    const { provider, received } = await connect(serving, document, viewer);
    const update = captureUpdate(provider.document, " unauthorized");
    let index = -1;
    await vi.waitFor(() => {
      index = handled.mock.calls.findIndex(([message]) => {
        const frame = readCollaborationUpdate(message.update);
        return frame && Buffer.from(frame.bytes).equals(Buffer.from(update));
      });
      expect(index).toBeGreaterThanOrEqual(0);
    });
    await handled.mock.results[index].value;
    expect((await readJournal(document.id, "-1")).head).toBe("0");
    expect(received).not.toContain(receipt(update));
    handled.mockRestore();
  });

  async function connect(
    server: Hocuspocus,
    document: Document,
    actor: Awaited<ReturnType<typeof buildUser>>,
    durable = true
  ) {
    const received: string[] = [];
    const provider = new HocuspocusProvider({
      url: `ws://127.0.0.1:${server.address.port}`,
      name: buildDocumentName(document.id, document.stateGeneration),
      token: JWT.sign({ id: actor.id, type: "collaboration" }, actor.jwtSecret),
      parameters: durable ? { [durableSyncParameter]: "1" } : {},
      WebSocketPolyfill: WebSocket,
      broadcast: false,
      quiet: true,
      onStateless: ({ payload }) => received.push(payload),
    });
    clients.push(provider);
    await vi.waitFor(() => expect(provider.synced).toBe(true), {
      timeout: 5000,
    });
    return { provider, received };
  }

  it("recovers edits from two documents over the old size cap without a projector, deduplicates retries, and reopens from the checkpoint", async () => {
    const actor = await buildUser();
    const first = await buildDocument({
      teamId: actor.teamId,
      userId: actor.id,
    });
    const second = await buildDocument({
      teamId: actor.teamId,
      userId: actor.id,
    });
    for (const doc of [first, second]) {
      const ydoc = new Y.Doc();
      Y.applyUpdate(ydoc, DocumentHelper.toState(doc));
      for (let i = 0; i < 400; i++) {
        const removed = ydoc.getText("x".repeat(4300) + i);
        removed.insert(0, "x");
        removed.delete(0, 1);
      }
      const state = Buffer.from(Y.encodeStateAsUpdate(ydoc));
      expect(state.byteLength).toBeGreaterThan(
        DocumentValidation.maxStateLength
      );
      await doc.update({ state }, { hooks: false, silent: true });
      ydoc.destroy();
    }
    const serving = await listen();
    const a = await connect(serving, first, actor);
    const b = await connect(serving, second, actor);
    const later = captureUpdate(a.provider.document, " accepted-late");
    const independent = captureUpdate(b.provider.document, " independent");
    await vi.waitFor(() => {
      expect(a.received).toContain(receipt(later));
      expect(b.received).toContain(receipt(independent));
    });
    const rawRetry = new OutgoingMessage()
      .createSyncMessage()
      .writeUpdate(later);
    a.provider.webSocket?.send(new Uint8Array(rawRetry.toUint8Array()));
    await vi.waitFor(() =>
      expect(a.received.filter((item) => item === receipt(later))).toHaveLength(
        2
      )
    );
    expect((await readJournal(first.id, "-1")).entries).toHaveLength(1);
    expect(await loadText(first.id)).toContain("accepted-late");
    expect(await loadText(second.id)).toContain("independent");

    // Releasing an active room has no work left to save.
    clients.splice(0).forEach((client) => {
      client.destroy();
      client.document.destroy();
    });
    await serving.destroy();
    servers.splice(servers.indexOf(serving), 1);

    const constrained = vi
      .spyOn(process, "constrainedMemory")
      .mockReturnValue(512 * 1024 * 1024);
    const available = vi
      .spyOn(process, "availableMemory")
      .mockReturnValue(128 * 1024 * 1024);
    expect(await projectJournal(first.id)).toBe(false);
    expect((await readJournal(first.id, "-1")).entries).toHaveLength(1);
    constrained.mockRestore();
    available.mockRestore();

    const realFork = childProcess.fork.bind(childProcess);
    const failedFork = vi
      .spyOn(childProcess, "fork")
      .mockImplementationOnce((modulePath, args, options) => {
        const child = realFork(modulePath, args, options);
        child.kill("SIGKILL");
        return child;
      });
    expect(await projectJournal(first.id)).toBe(false);
    expect((await readJournal(first.id, "-1")).entries).toHaveLength(1);
    failedFork.mockRestore();
    const fork = vi.spyOn(childProcess, "fork");
    expect(await projectJournal(first.id)).toBe(true);
    expect(fork).toHaveBeenCalled();
    fork.mockRestore();
    await pruneJournalPayloads(0);
    const cut = await readJournal(first.id, "-1");
    expect(cut.entries).toHaveLength(0);
    expect(cut.generation).toBe(first.stateGeneration);
    expect(cut.checkpoint).toBe(cut.head);

    const restarted = await listen();
    const reopened = await connect(restarted, first, actor);
    expect(
      yXmlFragmentToProseMirrorRootNode(
        reopened.provider.document.getXmlFragment("default"),
        schema
      ).textContent
    ).toContain("accepted-late");
    reopened.provider.webSocket?.send(new Uint8Array(rawRetry.toUint8Array()));
    await vi.waitFor(() => expect(reopened.received).toContain(receipt(later)));
    expect((await readJournal(first.id, "-1")).head).toBe(cut.head);
  }, 30_000);

  it("projects a legacy client's update before applying an API append and catches up a second socket instance", async () => {
    const actor = await buildUser();
    const document = await buildDocument({
      teamId: actor.teamId,
      userId: actor.id,
      content: parser.parse("baseline").toJSON(),
    });
    const legacy = await connect(await listen(), document, actor, false);
    const observer = await connect(await listen(), document, actor);
    append(legacy.provider.document, " from socket");
    await vi.waitFor(async () =>
      expect(await loadText(document.id)).toContain("from socket")
    );

    await sequelize.transaction(async (transaction) => {
      await documentUpdater(createContext({ user: actor, transaction }), {
        document,
        text: "from API",
        editMode: TextEditMode.Append,
      });
    });
    expect(await loadText(document.id)).toContain("baseline from socket");
    expect(await loadText(document.id)).toContain("from API");
    await vi.waitFor(
      () => {
        expect(
          yXmlFragmentToProseMirrorRootNode(
            observer.provider.document.getXmlFragment("default"),
            schema
          ).textContent
        ).toContain("from API");
      },
      { timeout: 5000 }
    );
    const [row] = await sequelize.query<{ revisionCount: number }>(
      'SELECT "revisionCount" FROM documents WHERE id = $id',
      { bind: { id: document.id }, type: QueryTypes.SELECT }
    );
    expect(row.revisionCount).toBeGreaterThan(1);
  }, 20_000);

  it("publishes a checkpoint cut while a later same-generation edit is committing", async () => {
    const actor = await buildUser();
    const document = await buildDocument({
      teamId: actor.teamId,
      userId: actor.id,
      content: parser.parse("baseline").toJSON(),
    });
    const { provider, received } = await connect(
      await listen(),
      document,
      actor
    );
    const first = captureUpdate(provider.document, " before checkpoint");
    await vi.waitFor(() => expect(received).toContain(receipt(first)));

    const snapshot = await readJournal(document.id, "-1");
    const source = new Y.Doc();
    applyJournal(source, snapshot);
    const later = captureUpdate(source, " after checkpoint");
    source.destroy();

    let checkpoint: Promise<boolean> | undefined;
    await sequelize.transaction(async (transaction) => {
      await lockJournal(document.id, transaction);
      checkpoint = projectJournal(document.id);
      await vi.waitFor(
        async () => {
          const waiting = await sequelize.query<{ count: number }>(
            `SELECT count(*)::integer AS count FROM pg_stat_activity
              WHERE wait_event_type = 'Lock' AND query LIKE '%FOR NO KEY UPDATE%'`,
            { type: QueryTypes.SELECT }
          );
          expect(waiting[0].count).toBeGreaterThan(0);
        },
        { timeout: 4000 }
      );
      await appendLockedUpdate(
        {
          id: document.id,
          generation: document.stateGeneration,
          bytes: later,
          actorId: actor.id,
          editorVersion: null,
        },
        transaction
      );
    });
    expect(await checkpoint).toBe(true);
    const cut = await readJournal(document.id, "-1");
    expect(cut.checkpoint).toBe(snapshot.head);
    expect(cut.entries).toHaveLength(1);
    expect(await loadText(document.id)).toContain(
      "before checkpoint after checkpoint"
    );
    await expect(
      sequelize.query(
        'UPDATE documents SET "stateGeneration" = "stateGeneration" + 1 WHERE id = $id',
        { bind: { id: document.id } }
      )
    ).rejects.toThrow("owned by the collaboration journal");
  });
});
