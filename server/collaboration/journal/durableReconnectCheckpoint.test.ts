// @vitest-isolate true

import { createHash } from "node:crypto";
import { Hocuspocus } from "@hocuspocus/server";
import JWT from "jsonwebtoken";
import { QueryTypes } from "sequelize";
import WebSocket from "ws";
import * as Y from "yjs";
import { yXmlFragmentToProseMirrorRootNode } from "y-prosemirror";
import { buildDocumentName } from "@shared/collaboration/documentName";
import {
  durableSyncReceiptPrefix,
  readCollaborationUpdate,
} from "@shared/collaboration/durableSync";
import { DocumentValidation } from "@shared/validations";
import AuthenticationExtension from "@server/collaboration/AuthenticationExtension";
import { parser, schema } from "@server/editor";
import type { Document } from "@server/models";
import { sequelize } from "@server/storage/database";
import { buildDocument, buildUser } from "@server/test/factories";
import { CollaborationProvider } from "~/utils/multiplayer/CollaborationProvider";
import { JournalCollaborationExtension } from "./JournalCollaborationExtension";
import { applyJournal, readJournal } from "./journal";
import { projectJournal, pruneJournalPayloads } from "./projectJournal";

vi.mock("~/utils/Logger", () => ({
  default: {
    debug: vi.fn(),
  },
}));

type Actor = Awaited<ReturnType<typeof buildUser>>;

function bodyText(doc: Y.Doc) {
  const paragraph = doc.getXmlFragment("default").get(0);
  if (!(paragraph instanceof Y.XmlElement)) {
    throw new Error("Expected existing paragraph");
  }
  const text = paragraph.get(0);
  if (!(text instanceof Y.XmlText)) {
    throw new Error("Expected existing text");
  }
  return text;
}

function websocketFrame(data: unknown) {
  if (data instanceof Uint8Array) {
    return data;
  }
  if (data instanceof ArrayBuffer) {
    return new Uint8Array(data);
  }
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  return undefined;
}

function documentDigest(doc: Y.Doc) {
  return createHash("sha256")
    .update(
      JSON.stringify(
        yXmlFragmentToProseMirrorRootNode(
          doc.getXmlFragment("default"),
          schema
        ).toJSON()
      )
    )
    .digest("hex");
}

describe("durable reconnect checkpoint", () => {
  const servers: Hocuspocus[] = [];
  const providers: CollaborationProvider[] = [];
  const documents: Y.Doc[] = [];

  afterEach(async () => {
    providers.splice(0).forEach((provider) => provider.destroy());
    documents.splice(0).forEach((doc) => doc.destroy());
    for (const server of servers.splice(0)) {
      await server.destroy();
    }
  });

  async function listen() {
    const journal = new JournalCollaborationExtension();
    const server = new Hocuspocus({
      address: "127.0.0.1",
      quiet: true,
      extensions: [new AuthenticationExtension(), journal],
    });
    await server.listen(0);
    servers.push(server);
    return server;
  }

  function createProvider(
    server: Hocuspocus,
    document: Document,
    actor: Actor,
    doc: Y.Doc
  ) {
    const provider = new CollaborationProvider({
      url: `ws://127.0.0.1:${server.address.port}`,
      name: buildDocumentName(document.id, document.stateGeneration),
      token: JWT.sign({ id: actor.id, type: "collaboration" }, actor.jwtSecret),
      WebSocketPolyfill: WebSocket,
      document: doc,
      durableSync: true,
      broadcast: false,
      connect: false,
      quiet: true,
    });
    providers.push(provider);
    documents.push(doc);
    return provider;
  }

  async function connect(
    server: Hocuspocus,
    document: Document,
    actor: Actor,
    doc: Y.Doc
  ) {
    const provider = createProvider(server, document, actor, doc);
    await provider.connect();
    await vi.waitFor(() => expect(provider.synced).toBe(true), {
      timeout: 5000,
    });
    await vi.waitFor(() => expect(provider.hasPendingChanges).toBe(false), {
      timeout: 5000,
    });
    return provider;
  }

  async function disconnect(provider: CollaborationProvider) {
    const closed = new Promise<void>((resolve) => {
      const handleClose = () => {
        provider.off("close", handleClose);
        resolve();
      };
      provider.on("close", handleClose);
    });
    provider.disconnect();
    await closed;
  }

  it("keeps an interrupted first delete fragment across checkpointing and resolves it after a same-generation draft reconnect", async () => {
    const actor = await buildUser();
    const document = await buildDocument({
      teamId: actor.teamId,
      userId: actor.id,
      content: parser.parse("baseline").toJSON(),
    });
    const draft = new Y.Doc();
    let serving = await listen();
    const original = await connect(serving, document, actor, draft);

    await disconnect(original);
    const body = bodyText(draft);
    body.insert(body.length, "offline-reconnect-".repeat(200_000));
    body.delete(body.length - 128, 128);
    expect(Y.encodeStateAsUpdate(draft).byteLength).toBeGreaterThan(
      DocumentValidation.maxStateLength
    );

    let captureFirstSplit = false;
    let disconnectedAfterFirst = false;
    let firstSplit: Uint8Array | undefined;
    const gatedSockets = new WeakSet<object>();
    original.on("connect", () => {
      if (!captureFirstSplit) {
        return;
      }
      const socket = original.webSocket;
      if (!socket) {
        throw new Error("Expected connected WebSocket");
      }
      if (gatedSockets.has(socket)) {
        return;
      }
      gatedSockets.add(socket);
      const send = socket.send.bind(socket);
      vi.spyOn(socket, "send").mockImplementation((data) => {
        const frame = websocketFrame(data);
        if (frame) {
          const update = readCollaborationUpdate(frame);
          if (update) {
            if (!firstSplit) {
              firstSplit = new Uint8Array(update.bytes);
            } else {
              disconnectedAfterFirst = true;
              original.disconnect();
              return;
            }
          }
        }
        send(data);
      });
    });
    captureFirstSplit = true;
    await original.connect();
    await vi.waitFor(() => expect(disconnectedAfterFirst).toBe(true), {
      timeout: 10_000,
    });
    await vi.waitFor(() => expect(original.webSocket).toBeNull());

    if (!firstSplit) {
      throw new Error("Expected the first split update");
    }
    expect(firstSplit.byteLength).toBeLessThanOrEqual(
      DocumentValidation.maxStateLength
    );
    const decoded = Y.decodeUpdate(firstSplit);
    expect(decoded.structs).toHaveLength(0);
    expect(decoded.ds.clients.size).toBeGreaterThan(0);
    expect(original.hasPendingChanges).toBe(true);

    const firstCut = await readJournal(document.id, "-1");
    expect(firstCut.entries).toHaveLength(1);
    expect(firstCut.entries[0].generation).toBe(document.stateGeneration);

    await serving.destroy();
    servers.splice(servers.indexOf(serving), 1);
    expect(await projectJournal(document.id)).toBe(true);
    await pruneJournalPayloads(0);

    const [promoted] = await sequelize.query<{ count: number }>(
      `SELECT count(*)::integer AS count
           FROM "documentCollaborationUpdates"
          WHERE "documentId" = $id AND update IS NOT NULL`,
      {
        bind: { id: document.id },
        type: QueryTypes.SELECT,
      }
    );
    expect(promoted.count).toBe(0);

    const compacted = await readJournal(document.id, "-1");
    expect(compacted.entries).toHaveLength(0);
    expect(compacted.checkpoint).toBe(compacted.head);
    const recovered = new Y.Doc();
    documents.push(recovered);
    applyJournal(recovered, compacted);
    expect(recovered.store.pendingDs).not.toBeNull();

    const refreshed = new Y.Doc();
    Y.applyUpdate(refreshed, Y.encodeStateAsUpdate(draft));
    const expectedDigest = documentDigest(refreshed);
    const expectedHead = compacted.head;

    serving = await listen();
    const reconnecting = createProvider(serving, document, actor, refreshed);
    let receiptCount = 0;
    let firstReceiptPending: boolean | undefined;
    let clearedAtReceipt = 0;
    reconnecting.on("stateless", ({ payload }: { payload: string }) => {
      if (!payload.startsWith(durableSyncReceiptPrefix)) {
        return;
      }
      receiptCount++;
      firstReceiptPending ??= reconnecting.hasPendingChanges;
      if (!reconnecting.hasPendingChanges) {
        clearedAtReceipt = receiptCount;
      }
    });
    await reconnecting.connect();
    await vi.waitFor(() => expect(reconnecting.hasPendingChanges).toBe(false), {
      timeout: 30_000,
    });

    expect(receiptCount).toBeGreaterThan(1);
    expect(firstReceiptPending).toBe(true);
    expect(clearedAtReceipt).toBe(receiptCount);
    expect(documentDigest(refreshed)).toBe(expectedDigest);

    const finalCut = await readJournal(document.id, "-1");
    expect(finalCut.entries.length).toBeGreaterThan(1);
    expect(BigInt(finalCut.head)).toBeGreaterThan(BigInt(expectedHead));
    const persisted = new Y.Doc();
    documents.push(persisted);
    applyJournal(persisted, finalCut);
    expect(persisted.store.pendingDs).toBeNull();
    expect(documentDigest(persisted)).toBe(expectedDigest);
  }, 45_000);
});
