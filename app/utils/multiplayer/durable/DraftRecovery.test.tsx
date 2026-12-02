import { act } from "react";
import { createRoot } from "react-dom/client";
import * as Y from "yjs";
import { DraftRecovery } from "./DraftRecovery";

it("downloads the visible local draft and a restorable copy of an indivisible value", async () => {
  const draft = new Y.Doc();
  const restored = new Y.Doc();
  const paragraph = new Y.XmlElement("paragraph");
  const text = new Y.XmlText();
  draft.getXmlFragment("default").push([paragraph]);
  paragraph.push([text]);
  text.insert(0, "local draft only");
  draft.getMap("extra").set("value", "x".repeat(1536000));
  const files: Blob[] = [];
  const revoke = vi.fn();
  vi.stubGlobal(
    "URL",
    class extends URL {
      static createObjectURL(blob: Blob) {
        files.push(blob);
        return "blob:draft";
      }
      static revokeObjectURL = revoke;
    }
  );
  const downloads: string[] = [];
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (
    this: HTMLAnchorElement
  ) {
    downloads.push(this.download);
  });
  const canDownload = vi.fn().mockResolvedValue(false);
  const container = document.createElement("div");
  const root = createRoot(container);
  const previousActEnvironment = Reflect.get(
    globalThis,
    "IS_REACT_ACT_ENVIRONMENT"
  );
  Reflect.set(globalThis, "IS_REACT_ACT_ENVIRONMENT", true);
  try {
    act(() =>
      root.render(
        <DraftRecovery doc={draft} id="example" canDownload={canDownload} />
      )
    );
    const buttons = Array.from(container.querySelectorAll("button"));
    const markdown = buttons.find((button) =>
      button.textContent?.includes("Markdown")
    );
    const yjs = buttons.find((button) => button.textContent?.includes("Yjs"));
    if (!markdown || !yjs) {
      throw new Error("Expected draft download controls");
    }
    await act(async () => markdown.click());
    expect(container.querySelector('[role="alert"]')).not.toBeNull();
    expect(files).toHaveLength(0);
    canDownload.mockResolvedValue(true);
    await act(async () => markdown.click());
    await vi.waitFor(() => expect(files).toHaveLength(1));
    expect(await files[0].text()).toContain("local draft only");
    await act(async () => yjs.click());
    await vi.waitFor(() => expect(files).toHaveLength(2));
    Y.applyUpdate(restored, new Uint8Array(await files[1].arrayBuffer()));
    expect(restored.getMap("extra").get("value")).toBe(
      draft.getMap("extra").get("value")
    );
    expect(downloads).toEqual(["example-draft.md", "example-draft.yjs"]);
    await vi.waitFor(() => expect(revoke).toHaveBeenCalledTimes(2));

    draft.getXmlFragment("default").push([new Y.XmlElement("unknown_node")]);
    const before = Y.encodeStateAsUpdate(draft);
    await act(async () => markdown.click());
    expect(container.querySelector('[role="alert"]')).not.toBeNull();
    expect(files).toHaveLength(2);
    expect(Y.encodeStateAsUpdate(draft)).toEqual(before);
  } finally {
    act(() => root.unmount());
    Reflect.set(globalThis, "IS_REACT_ACT_ENVIRONMENT", previousActEnvironment);
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    draft.destroy();
    restored.destroy();
  }
}, 15_000);
