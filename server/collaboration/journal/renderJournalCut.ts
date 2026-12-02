import * as Y from "yjs";
import { readYDocContent } from "@shared/collaboration/readYDocContent";
import type { ProsemirrorData } from "@shared/types";
import { schema, serializer } from "@server/editor";
import type { readJournal } from "./journal";

type Cut = Awaited<ReturnType<typeof readJournal>>;

/**
 * Converts a journal cut without changing its Yjs identifiers.
 *
 * @param cut the checkpoint and committed updates.
 * @returns the encoded state and its content projections.
 */
export function renderJournalCut(cut: Cut) {
  const doc = new Y.Doc();
  try {
    doc.transact(() => {
      if (cut.state) {
        Y.applyUpdate(doc, cut.state);
      }
      for (const entry of cut.entries) {
        if (entry.generation !== cut.generation) {
          throw new Error("Collaboration journal generation mismatch");
        }
        Y.applyUpdate(doc, entry.update);
      }
    });
    const node = readYDocContent(doc, schema);
    const content: ProsemirrorData = JSON.parse(JSON.stringify(node.toJSON()));
    return {
      state: Buffer.from(Y.encodeStateAsUpdate(doc)),
      content,
      legacyMarkdown: { text: serializer.serialize(node) },
    };
  } finally {
    doc.destroy();
  }
}

if (process.env.OUTLINE_JOURNAL_PROJECTOR_CHILD === "1") {
  process.once("disconnect", () => process.exit(0));
  process.once("message", (cut: Cut) => {
    try {
      const result = renderJournalCut(cut);
      process.send?.({ result }, () => process.disconnect());
    } catch (error) {
      process.send?.(
        { error: error instanceof Error ? error.message : "Projection failed" },
        () => process.disconnect()
      );
    }
  });
}
