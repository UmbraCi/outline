import type { DocumentEvent, Event } from "@server/types";
import BaseProcessor from "./BaseProcessor";

export default class DocumentStateProcessor extends BaseProcessor {
  static applicableEvents: Event["name"][] = [];

  /**
   * Drains jobs queued before the journal replaced snapshot flattening.
   *
   * @param event the debounced update event.
   * @returns a promise resolving when the event is processed.
   */
  async perform(event: DocumentEvent) {
    if (event.name !== "documents.update.debounced") {
      return;
    }
  }
}
