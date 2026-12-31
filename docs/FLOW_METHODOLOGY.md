# Flow and context-switching methodology — design v1

## Status and interpretation

This is the Day 15 **design**, not implemented analytics or a finding. Day 16
will implement and test sessionization; interruption attribution and the
Context-Switching Tax remain Days 18 and 19. The choices below are reproducible
project assumptions, not experimentally established thresholds. They apply to
synthetic events and should be reviewed before any real telemetry is considered.

A **flow-block proxy** is a qualifying span of observed IDE coding coverage
under the rules below. It does not prove psychological flow, attention,
productivity, or cognitive load. Notification delivery and application switches
are potential friction indicators, not evidence of disruption or causation. The
brief's 40% scenario is illustrative; never hard-code it as a result.

## Inputs and scope

Use only validated, deduplicated normalized events, partitioned by the exact
`(team_id, developer_id)` pair. All timestamps are UTC at millisecond precision;
use half-open intervals `[start, end)`. Sort deterministically by timestamp,
event type, then `event_id`. `project_id` is optional and is not a partition
key: absent or changed project IDs must not merge different developers or invent
an application switch. Duplicate IDs must already have passed the existing
normalization/quality policy. Preserve source raw JSON separately.

For a requested window `[window_start, window_end)`, fetch events whose intervals
overlap the window, including events that start before it; point events are
included when `window_start <= timestamp < window_end`. Clip intervals to the
window before calculating. A clipped block is a window-relative result; a span
shorter than 90 minutes after clipping does not qualify for that window. The
current pipeline does not implement an overlap-aware analytics query yet.
Switches and unknown-duration idle before the window must also be considered if
they fall within connected coding coverage extending into the window, so an IDE
departure remains in effect until a known return or coverage ends. If the needed
history cannot be obtained, mark affected coverage unknown rather than assuming
an uninterrupted beginning.

| Normalized source / type | Available evidence | Proposed analytical role |
| --- | --- | --- |
| `vscode_activitywatch` / `coding_session` | Start timestamp and duration, with IDE metadata. | Candidate coding coverage `[timestamp, timestamp + duration)`. |
| `vscode_activitywatch` / `idle_started` | Idle start and duration when provided. | Exclude idle time; a long idle is also a boundary. |
| `vscode_activitywatch` / `application_switched` | Point timestamp and safe `from_application_category` / `to_application_category` metadata. | A category transition is a switch; an IDE departure is a flow-block boundary. |
| `slack` / `notification_received`, `mention_received`, `ci_cd_alert_received` | Delivery timestamps and category labels; no attention or response signal. | Potential interruption point and flow-block boundary for this explicitly conservative proxy. |
| `slack` / `message_received` | Delivery metadata only. | Context only; not an additional boundary by default. It may duplicate a notification for the same message. |
| GitHub and Jira events | Repository and ticket event timestamps. | Supporting context; no automatic flow boundary or assumed tool switch. |
| Meetings | No normalized meeting source/type in the current adapters. | Unobservable; never infer a meeting or a meeting-free span from missing events. |

Use `source` and `event_type` together, not `interruption_category` alone. The
normalizer labels `message_received` as `message`, but that label does not prove
an alert was seen. Unknown sources/types remain unclassified context and cannot
be silently asserted to interrupt or preserve attention.

## Coding coverage and session boundaries

1. Eligible coding records have `source=vscode_activitywatch`,
   `event_type=coding_session`, a non-null positive finite duration, and a
   valid timestamp. Treat the timestamp as the **start** of the synthetic
   interval, consistent with the mock Activity Watch generator. Zero-length
   coding records have no coverage; missing duration is **unknown**, not zero.
2. Union overlapping or exactly adjacent eligible coding intervals for the same
   team/developer. An unobserved positive gap ends coverage; do not bridge it or
   estimate coding inside it. Do not sum overlapping coverage twice.
3. For eligible idle records with positive duration, union their idle intervals
   and subtract their overlap with coding coverage from **active coding time**.
   An individual idle event with its original `duration_seconds >= 300` (five minutes)
   additionally separates a candidate span at both idle start and idle end.
   An idle shorter than 300 seconds is a tolerated short pause: its duration is
   excluded from active coding time, but it does not by itself split the span.
   This is a policy threshold, not a validated attention measurement.
4. A missing-duration idle beginning within coding coverage makes the remainder
   of that connected coverage interval ineligible from the idle timestamp;
   do not infer when idle ended. An idle record with zero duration is an empty
   interval and does not cut or subtract time. Report unknown-duration counts
   separately, and never interpret them as known uninterrupted coding.
5. Split coverage at each potential Slack interruption point. A known
   `application_switched` departure from `ide` ends the current eligible span;
   exclude the subsequent part of that connected coverage until a known switch
   into `ide`, or the coverage ends, whichever occurs first. A switch into
   `ide` may permit later covered time to be considered but does not establish
   coding coverage on its own. Other category switches are counted as context
   switches but are not IDE-departure cuts. A switch with
   missing/unknown categories within coverage makes the remainder of that
   connected coverage interval ineligible from that timestamp; report it as
   unknown rather than guessing whether it left the IDE.
6. Count only the union of coding coverage minus idle time in each remaining
   candidate span. A span qualifies as a flow-block proxy when its active coding
   time is **at least 5,400 seconds**, inclusive. The span may contain one or
   more tolerated sub-five-minute idle intervals; its wall-clock duration can
   therefore exceed its active time. Never count an unknown or unobserved gap.

Point boundaries split spans but have no assumed duration; they do not subtract
an invented recovery period. A boundary at the start is applied before coverage
begins; a boundary at the exclusive end is outside that interval. Combine
simultaneous cuts at one timestamp for segmentation while retaining distinct
event IDs as separate potential-event records. A cut inside an idle interval
cannot create negative or overlapping active time. Classify candidate boundaries
before splitting, including a Slack event during a tolerated short idle. No
attribution or recovery-time estimate follows from this boundary rule.

## Context switches and categories

Count a switch observation only when a validated `application_switched` record
has non-empty known `from_application_category` and `to_application_category`
values that differ. For v1, known categories are exactly `ide`, `browser`, and
`communication`; all other or missing values are unknown. Compare normalized
category values exactly; do not infer a
switch from a Slack delivery, ticket or commit. `ide → browser` and
`ide → communication` are IDE departures and flow boundaries. Other known
category changes are switches but are not automatically IDE departures.
Same-category events are non-switch observations. Missing/unknown categories
are reported as unknown, not counted as switches. Restrict point observations to
the reporting window; events from different developers or teams never interact.
Count distinct event IDs once, even when timestamps coincide; flag simultaneous
contradictory category changes as ambiguous and exclude them from known switch
counts until resolved. For segmentation, such ambiguity inside coverage makes
the remainder of that connected coverage interval ineligible from its timestamp.
The contract has categories, not individual application identities; a category
change is a coarse proxy, not a full account of tool use.

Potential boundary categories are `notification`, `mention`,
`automated_ci_cd_alert`, and `application_switch` for an IDE departure. The
normalized `message` category remains delivery context; `idle` is a separate
pause category. `meeting` is unavailable. Counts by category must label Slack
events as *potential* interruptions; they do not imply notification receipt
caused a switch or a loss of focus. Correlation/attribution and a tax formula
are deferred, with denominators and uncertainty to be specified on their days.

## Deterministic acceptance scenarios for Day 16

The following are test specifications, not executed calculations. Assume one
developer/team, a window covering the listed times, UTC times, valid durations,
and no other events. Active seconds exclude idle time.

| Input | Expected proxy outcome |
| --- | --- |
| Coding `[09:00, 10:30)` | One block: exactly 5,400 active seconds qualifies. |
| Coding `[09:00, 10:29:59.999)` | No block: 5,399.999 seconds is below threshold. |
| Coding `[09:00, 11:00)`; notification at 10:00 | Two 3,600-second candidates; neither qualifies. Notification is a potential boundary, not a confirmed interruption. |
| Coding `[09:00, 10:32)`; idle `[09:30, 09:32)` | One candidate with 5,400 active seconds; short idle is tolerated and excluded from active time. |
| Coding `[09:00, 11:00)`; idle `[09:30, 09:35)` | Long idle splits candidates into 1,800 and 5,100 active seconds; neither qualifies. |
| Coding `[09:00, 10:30)` and `[10:30, 11:00)` | Adjacent coding intervals union into one 7,200-second candidate. |
| Coding `[09:00, 10:30)`; switch `ide → browser` at 10:30 | One 5,400-second block; the endpoint switch is outside the half-open coding interval. |
| Coding `[09:00, 13:00)`; switch `ide → browser` at 10:00; no return | Only `[09:00, 10:00)` remains eligible; no block is claimed after the departure. |
| Coding `[09:00, 13:00)`; switch `ide → browser` at 10:00 and `browser → ide` at 11:00 | `[09:00, 10:00)` does not qualify; `[11:00, 13:00)` qualifies with 7,200 active seconds. |
| Coding `[09:00, 11:00)`; missing-duration idle at 09:30 | Only `[09:00, 09:30)` remains eligible; unknown remainder is not a block. |
| Coding `[09:00, 10:32)`; short idle `[09:30, 09:32)`; notification at 09:31 | Cuts yield 1,800 and 3,600 active seconds; neither qualifies. The idle overlap is excluded on both sides without double counting. |
| Coding intervals overlap from two different developers | Analyze each developer independently; never union across identities. |

Add implementation tests for overlapping/adjacent coverage, duplicate IDs,
same-time cuts, window clipping and preceding-start intervals, long and short
idle boundaries, unknown fields, malformed data, timezone conversion, and
switch category ties. No fixture-based claim of a real or synthetic flow result
is made until those tests and the implementation actually run. Current mock Slack
events occur on 16 December and mock IDE coverage on 17 December, so the default
scenario alone cannot demonstrate notification/IDE overlap or its effects.
