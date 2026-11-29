import { errorCodeFor, exitCodeFor } from "../src/errors";

describe("error classification", () => {
  it("maps wrapped KafkaJS connection failures to CONNECTION / exit 4", () => {
    const err = Object.assign(new Error("Connection error: connect ECONNREFUSED 127.0.0.1:9092"), {
      name: "KafkaJSNumberOfRetriesExceeded",
    });
    expect(errorCodeFor(err)).toBe("CONNECTION");
    expect(exitCodeFor(err)).toBe(4);
  });

  it("maps timeouts to TIMEOUT / exit 4", () => {
    const err = Object.assign(new Error("Request timed out"), { name: "KafkaJSTimeout" });
    expect(errorCodeFor(err)).toBe("TIMEOUT");
    expect(exitCodeFor(err)).toBe(4);
  });

  it("keeps protocol errors as KAFKA / exit 1", () => {
    const err = Object.assign(new Error("Topic not found"), { name: "KafkaJSProtocolError" });
    expect(errorCodeFor(err)).toBe("KAFKA");
    expect(exitCodeFor(err)).toBe(1);
  });
});
