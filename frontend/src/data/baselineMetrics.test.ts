import { describe, expect, it } from "vitest";

import {
  BASELINE_METRICS,
  BASELINE_SNAPSHOT_LABEL,
  VALIDATED_SOURCE_COUNTS,
} from "./baselineMetrics";

describe("Day 12 baseline dashboard fixture", () => {
  it("shows the tested deterministic supporting metrics", () => {
    expect(BASELINE_METRICS).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ id: "total-commits", value: "2" }),
        expect.objectContaining({ id: "ide-coding-hours", value: "1.75 h" }),
        expect.objectContaining({ id: "validated-events", value: "13" }),
      ]),
    );
    expect(BASELINE_SNAPSHOT_LABEL).toContain("20261214");
  });

  it("covers all validated source counts", () => {
    expect(VALIDATED_SOURCE_COUNTS).toEqual([
      { source: "GitHub", "Validated events": 3 },
      { source: "Slack", "Validated events": 4 },
      { source: "VSCode Activity Watch", "Validated events": 3 },
      { source: "Jira", "Validated events": 3 },
    ]);
  });

  it("keeps advanced analytical claims out of the baseline data labels", () => {
    expect(JSON.stringify(BASELINE_METRICS)).not.toMatch(
      /flow state|cognitive load|context-switching tax/i,
    );
  });
});
