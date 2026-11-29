import { assertOffsetInRange, decodeMemberAssignment, safeLag } from "../src/kafka-client";
import { UsageError } from "../src/errors";

describe("decodeMemberAssignment", () => {
  it("decodes the standard consumer assignment payload", () => {
    const buffer = Buffer.alloc(26);
    let offset = 0;
    buffer.writeInt16BE(0, offset);
    offset += 2;
    buffer.writeInt32BE(1, offset);
    offset += 4;
    buffer.writeInt16BE(6, offset);
    offset += 2;
    buffer.write("orders", offset, 6, "utf8");
    offset += 6;
    buffer.writeInt32BE(2, offset);
    offset += 4;
    buffer.writeInt32BE(0, offset);
    offset += 4;
    buffer.writeInt32BE(3, offset);

    expect(decodeMemberAssignment(buffer)).toEqual(["orders:0", "orders:3"]);
  });

  it("returns an empty list for truncated or unknown payloads", () => {
    expect(decodeMemberAssignment(Buffer.from([0x01]))).toEqual([]);
    expect(decodeMemberAssignment(null)).toEqual([]);
  });
});

describe("offset guards", () => {
  it("rejects offsets outside the retained range", () => {
    expect(() => assertOffsetInRange("5", 0, "10", "20")).toThrow(UsageError);
    expect(() => assertOffsetInRange("25", 0, "10", "20")).toThrow(UsageError);
    expect(() => assertOffsetInRange("15", 0, "10", "20")).not.toThrow();
  });

  it("never returns a negative lag", () => {
    expect(safeLag("10", "12")).toBe(0);
    expect(safeLag("10", "3")).toBe(7);
    expect(safeLag("-1", "3")).toBeNull();
  });
});
