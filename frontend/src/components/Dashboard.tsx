import { BarChart, Card, Metric } from "@tremor/react";

import {
  BASELINE_METRICS,
  BASELINE_SNAPSHOT_LABEL,
  VALIDATED_SOURCE_COUNTS,
} from "../data/baselineMetrics";

/** Renders the Day 12 validated-synthetic baseline snapshot without an API call. */
export function Dashboard() {
  return (
    <main className="mx-auto min-h-screen max-w-7xl px-4 py-10 sm:px-6 lg:px-8">
      <header className="mb-8 flex flex-col gap-4 border-b border-slate-200 pb-8 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <p className="text-sm font-semibold uppercase tracking-[0.18em] text-cyan-700">
            Developer-experience analytics
          </p>
          <h1 className="mt-2 text-3xl font-semibold tracking-tight text-slate-950">
            CogniStream baseline analytics
          </h1>
          <p className="mt-3 max-w-3xl text-sm leading-6 text-slate-600">
            This view renders deterministic, validated synthetic supporting metrics. It does not
            infer cognitive state, diagnose cognitive load, or measure developer productivity.
          </p>
        </div>
        <span
          className="w-fit rounded-full bg-cyan-50 px-3 py-1 text-sm font-medium text-cyan-800 ring-1 ring-inset ring-cyan-700/20"
          data-testid="baseline-snapshot-label"
        >
          {BASELINE_SNAPSHOT_LABEL}
        </span>
      </header>

      <section aria-labelledby="baseline-metrics-heading">
        <div className="mb-4">
          <h2 id="baseline-metrics-heading" className="text-xl font-semibold text-slate-900">
            Baseline supporting metrics
          </h2>
          <p className="mt-1 text-sm text-slate-600">
            Calculated from 13 validated mock events for a deterministic local snapshot. These
            values provide workflow context rather than a productivity ranking.
          </p>
        </div>

        <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-5">
          {BASELINE_METRICS.map((metric) => (
            <Card key={metric.id} className="border border-slate-200 shadow-sm">
              <p className="text-sm font-semibold text-slate-900">{metric.label}</p>
              <Metric className="mt-3 text-slate-950">{metric.value}</Metric>
              <p className="mt-4 text-sm leading-5 text-slate-600">{metric.detail}</p>
            </Card>
          ))}
        </div>
      </section>

      <section className="mt-8 grid gap-6 lg:grid-cols-[minmax(0,2fr)_minmax(18rem,1fr)]">
        <Card className="border border-slate-200 shadow-sm">
          <h2 className="text-lg font-semibold text-slate-900">Validated source coverage</h2>
          <p className="mt-1 text-sm leading-6 text-slate-600">
            Each count comes from the same validated synthetic snapshot as the baseline cards.
          </p>
          <BarChart
            className="mt-6 h-64"
            data={VALIDATED_SOURCE_COUNTS}
            index="source"
            categories={["Validated events"]}
            colors={["cyan"]}
            showAnimation={false}
            showLegend={false}
            yAxisWidth={38}
          />
        </Card>

        <Card className="border border-amber-200 bg-amber-50 shadow-sm">
          <h2 className="text-lg font-semibold text-slate-900">
            Advanced analytics intentionally pending
          </h2>
          <p className="mt-3 text-sm leading-6 text-slate-700">
            Flow-block detection, interruption attribution, context-switching analysis, API
            integration, filters, and real ClickHouse queries are scheduled for later days. This
            page makes no clinical or productivity claim.
          </p>
        </Card>
      </section>
    </main>
  );
}
