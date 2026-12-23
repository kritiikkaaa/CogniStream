import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import { Dashboard } from "./Dashboard";

describe("Dashboard", () => {
  it("renders the Day 12 validated-synthetic baseline cards", () => {
    const markup = renderToStaticMarkup(<Dashboard />);

    expect(markup).toContain("Validated synthetic snapshot");
    expect(markup).toContain("Baseline supporting metrics");
    expect(markup).toContain("Total commits");
    expect(markup).toContain("IDE coding hours");
    expect(markup).toContain("1.75 h");
    expect(markup).toContain("Validated events");
  });

  it("keeps advanced-analysis and productivity boundaries visible", () => {
    const markup = renderToStaticMarkup(<Dashboard />);

    expect(markup).toContain("Advanced analytics intentionally pending");
    expect(markup).toContain("rather than a productivity ranking");
    expect(markup).toContain("no clinical or productivity claim");
  });
});
