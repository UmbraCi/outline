import { Minute } from "@shared/utils/time";
import { persistDocumentRevision } from "@server/collaboration/journal/revisionAttribution";
import { Document } from "@server/models";
import type { DocumentEvent, RevisionEvent, Event } from "@server/types";
import DocumentUpdateTextTask from "../tasks/DocumentUpdateTextTask";
import BaseProcessor from "./BaseProcessor";

export default class RevisionsProcessor extends BaseProcessor {
  static applicableEvents: Event["name"][] = [
    "documents.publish",
    "documents.update",
    "documents.update.debounced",
  ];

  async perform(event: DocumentEvent | RevisionEvent) {
    switch (event.name) {
      case "documents.publish":
      case "documents.update.debounced":
      case "documents.update": {
        if (event.name === "documents.update" && !event.data?.done) {
          // Ensure new docs are searchable immediately
          if (await this.isNew(event.documentId)) {
            await new DocumentUpdateTextTask().schedule(event);
          }
          return;
        }

        await persistDocumentRevision(event);
        break;
      }

      default:
    }
  }

  /**
   * Whether the document was created or published in the last five minutes.
   *
   * @param documentId the document to check.
   * @returns true if the document was recently created or published.
   */
  private async isNew(documentId: string) {
    const document = await Document.unscoped().findOne({
      attributes: ["createdAt", "publishedAt"],
      where: { id: documentId },
    });
    if (!document) {
      return false;
    }

    const since = Date.now() - 5 * Minute.ms;
    return (
      document.createdAt.getTime() > since ||
      (document.publishedAt?.getTime() ?? 0) > since
    );
  }
}
