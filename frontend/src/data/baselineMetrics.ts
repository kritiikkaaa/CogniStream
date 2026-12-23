import snapshot from "./baselineMetrics.json";

export type BaselineMetric = {
  readonly id:
    | "total-commits"
    | "ide-coding-hours"
    | "pull-requests-opened"
    | "slack-activity-events"
    | "validated-events";
  readonly label: string;
  readonly value: string;
  readonly detail: string;
};

/**
 * Day 12 render fixture derived from the tested, deterministic synthetic seed.
 * This remains a static local snapshot until the scheduled backend/API work.
 */
export const BASELINE_METRICS: readonly BaselineMetric[] = [
  {
    id: "total-commits",
    label: "Total commits",
    value: String(snapshot.metrics.total_commits),
    detail: "Supporting repository activity; not a productivity score.",
  },
  {
    id: "ide-coding-hours",
    label: "IDE coding hours",
    value: `${snapshot.metrics.ide_coding_hours} h`,
    detail: "Duration tagged as synthetic IDE coding activity.",
  },
  {
    id: "pull-requests-opened",
    label: "Pull requests opened",
    value: String(snapshot.metrics.pull_requests_opened),
    detail: "Repository context for the validated sample.",
  },
  {
    id: "slack-activity-events",
    label: "Slack activity events",
    value: String(snapshot.metrics.slack_activity_events),
    detail: "Not yet attributed as interruptions.",
  },
  {
    id: "validated-events",
    label: "Validated events",
    value: String(snapshot.metrics.normalized_event_count),
    detail: `${snapshot.metrics.quality_rejection_count} quality rejections in this snapshot.`,
  },
] as const;

export const VALIDATED_SOURCE_COUNTS = snapshot.source_event_counts.map(
  ({ label, validated_events }) => ({
    source: label,
    "Validated events": validated_events,
  }),
);

export const BASELINE_SNAPSHOT_LABEL = `Validated synthetic snapshot · seed ${snapshot.fixture_metadata.seed}`;
