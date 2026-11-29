import {
  assertPermission,
  DEFAULT_PERMISSIONS,
  matchesPermissionPattern,
  OPERATIONS,
  parsePermissions,
} from "../src/permissions";
import { PermissionError } from "../src/errors";

describe("permissions", () => {
  it("blocks every write in readonly mode even when allow lists it", () => {
    const permissions = parsePermissions({ mode: "readonly", allow: ["*"] });
    expect(() => assertPermission(permissions, OPERATIONS.produce, "prod")).toThrow(PermissionError);
  });

  it("lets deny override allow", () => {
    const permissions = parsePermissions({ mode: "readwrite", allow: ["*"], deny: ["messages.read"] });
    expect(() => assertPermission(permissions, OPERATIONS.messages, "dev")).toThrow(/denies/);
    expect(() => assertPermission(permissions, OPERATIONS.topics, "dev")).not.toThrow();
  });

  it("supports wildcard, group wildcard and exact ids", () => {
    expect(matchesPermissionPattern("read", OPERATIONS.topics)).toBe(true);
    expect(matchesPermissionPattern("write", OPERATIONS.topics)).toBe(false);
    expect(matchesPermissionPattern("topic.*", { id: "topic.describe", access: "read" })).toBe(true);
    expect(matchesPermissionPattern("produce.send", OPERATIONS.produce)).toBe(true);
  });

  it("defaults to readonly with no restrictions on reads", () => {
    expect(DEFAULT_PERMISSIONS.mode).toBe("readonly");
    expect(() => assertPermission(DEFAULT_PERMISSIONS, OPERATIONS.groups, "dev")).not.toThrow();
    expect(() => assertPermission(DEFAULT_PERMISSIONS, OPERATIONS.produce, "dev")).toThrow();
  });

  it("validates malformed policy blocks", () => {
    expect(() => parsePermissions({ mode: "admin" })).toThrow();
    expect(() => parsePermissions({ allow: "read" })).toThrow();
  });
});
