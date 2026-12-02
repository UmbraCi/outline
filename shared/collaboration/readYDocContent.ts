import type { Schema } from "prosemirror-model";
import { yXmlFragmentToProseMirrorRootNode } from "y-prosemirror";
import type { Doc } from "yjs";

/**
 * Converts an isolated Yjs document, rejecting any repairs made by the converter.
 *
 * @param doc the temporary document, which the caller discards on failure.
 * @param schema the schema used to read the collaborative content.
 * @returns the document's ProseMirror root node.
 * @throws if conversion changes the Yjs document.
 */
export function readYDocContent(doc: Doc, schema: Schema) {
  let changed = false;
  const onUpdate = () => {
    changed = true;
  };
  doc.on("update", onUpdate);
  try {
    const node = yXmlFragmentToProseMirrorRootNode(
      doc.getXmlFragment("default"),
      schema
    );
    if (changed) {
      throw new Error("Converting collaborative content changed the Yjs state");
    }
    return node;
  } finally {
    doc.off("update", onUpdate);
  }
}
