import { describe, expect, it } from "vitest";
import {
  FERRICSTORE_MINIMUM_SERVER_VERSION,
  FERRICSTORE_SDK_VERSION
} from "../src/version.js";

describe("compact query storage release contract", () => {
  it("publishes the SDK version and targets the pinned ferricstore2 server", () => {
    expect(FERRICSTORE_SDK_VERSION).toBe("0.25.0");
    expect(FERRICSTORE_MINIMUM_SERVER_VERSION).toBe("0.2.15");
  });
});
