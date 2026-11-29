import { renderSuccess } from "../src/output/format";

describe("table rendering", () => {
  it("keeps multi-line message values inside one row", () => {
    const text = renderSuccess(
      {
        ok: true,
        command: "messages",
        profile: "dev",
        topicName: "orders",
        readFrom: "latest",
        timeoutMs: 5000,
        messages: [
          {
            partition: 0,
            offset: "1",
            timestamp: "now",
            key: "k",
            value: "line1\nline2",
            headers: {},
            size: 12,
          },
        ],
      },
      "table",
      { maxColWidth: 60 }
    );

    expect(text).not.toContain("line1\nline2");
    expect(text).toContain("line1 line2");
  });
});
