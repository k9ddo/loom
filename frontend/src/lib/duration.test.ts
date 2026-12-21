import { describe, expect, it } from "vitest";
import { fmtDuration } from "./duration";

describe("fmtDuration", () => {
  it("reads none as a dash and short spans in milliseconds and seconds", () => {
    expect(fmtDuration(0)).toBe("—");
    expect(fmtDuration(-5)).toBe("—");
    expect(fmtDuration(420)).toBe("420 ms");
    expect(fmtDuration(45_000)).toBe("45s");
  });

  it("reads minutes, then hours below 48 hours", () => {
    expect(fmtDuration(5 * 60_000 + 3_000)).toBe("5m 3s");
    expect(fmtDuration(2 * 3_600_000 + 15 * 60_000)).toBe("2h 15m");
    expect(fmtDuration(47 * 3_600_000 + 59 * 60_000)).toBe("47h 59m");
  });

  it("reads days and hours from 48 hours", () => {
    expect(fmtDuration(48 * 3_600_000)).toBe("2d 0h");
    expect(fmtDuration((3 * 24 + 5) * 3_600_000 + 40 * 60_000)).toBe("3d 5h");
  });
});
