/** A small Prometheus text exporter: counters, gauges read on demand, and one kind of histogram. */
const BUCKETS = [1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000];
const escape = (v) => String(v).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
const labelText = (labels) => {
  const parts = Object.entries(labels).map(([k, v]) => `${k}="${escape(v)}"`);
  return parts.length ? `{${parts.join(',')}}` : '';
};

export class Metrics {
  constructor() {
    this.counters = new Map();
    this.histograms = new Map();
    this.gauges = new Map();
  }

  inc(name, labels = {}, by = 1) {
    if (!this.counters.has(name)) this.counters.set(name, new Map());
    const series = this.counters.get(name);
    const key = labelText(labels);
    series.set(key, (series.get(key) || 0) + by);
  }

  get(name, labels = {}) { return this.counters.get(name)?.get(labelText(labels)) || 0; }

  observe(name, ms) {
    if (!this.histograms.has(name)) this.histograms.set(name, { counts: BUCKETS.map(() => 0), sum: 0, count: 0 });
    const h = this.histograms.get(name);
    h.sum += ms;
    h.count += 1;
    BUCKETS.forEach((limit, i) => { if (ms <= limit) h.counts[i] += 1; });
  }

  gauge(name, read) { this.gauges.set(name, read); }

  render() {
    const lines = [];
    for (const [name, series] of this.counters) {
      lines.push(`# TYPE ${name} counter`);
      for (const [labels, value] of series) lines.push(`${name}${labels} ${value}`);
    }
    for (const [name, read] of this.gauges) lines.push(`# TYPE ${name} gauge`, `${name} ${read()}`);
    for (const [name, h] of this.histograms) {
      lines.push(`# TYPE ${name} histogram`);
      BUCKETS.forEach((limit, i) => lines.push(`${name}_bucket{le="${limit}"} ${h.counts[i]}`));
      lines.push(`${name}_bucket{le="+Inf"} ${h.count}`, `${name}_sum ${h.sum}`, `${name}_count ${h.count}`);
    }
    return `${lines.join('\n')}\n`;
  }
}
