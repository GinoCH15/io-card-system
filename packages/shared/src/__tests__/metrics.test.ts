import { metrics } from "../metrics";

describe("metrics", () => {
  beforeEach(() => {
    metrics.reset();
  });

  describe("increment", () => {
    it("should start at 0 and increment by 1", () => {
      metrics.increment("card.requests.total");

      const snap = metrics.snapshot();

      expect(
        (snap.counters as Record<string, number>)["card.requests.total"],
      ).toBe(1);
    });

    it("should accumulate multiple increments", () => {
      metrics.increment("card.requests.total");
      metrics.increment("card.requests.total");
      metrics.increment("card.requests.total");

      const snap = metrics.snapshot();

      expect(
        (snap.counters as Record<string, number>)["card.requests.total"],
      ).toBe(3);
    });

    it("should increment by custom value", () => {
      metrics.increment("card.requests.total", 5);

      const snap = metrics.snapshot();

      expect(
        (snap.counters as Record<string, number>)["card.requests.total"],
      ).toBe(5);
    });

    it("should track different counters independently", () => {
      metrics.increment("counter.a");
      metrics.increment("counter.a");
      metrics.increment("counter.b");

      const snap = metrics.snapshot();
      const counters = snap.counters as Record<string, number>;

      expect(counters["counter.a"]).toBe(2);
      expect(counters["counter.b"]).toBe(1);
    });
  });

  describe("timing", () => {
    it("should record count, avg, min and max", () => {
      metrics.timing("card.duration", 100);
      metrics.timing("card.duration", 200);
      metrics.timing("card.duration", 300);

      const snap = metrics.snapshot();
      const t = (snap.timings as Record<string, any>)["card.duration"];

      expect(t.count).toBe(3);
      expect(t.avg_ms).toBe(200);
      expect(t.min_ms).toBe(100);
      expect(t.max_ms).toBe(300);
    });

    it("should handle a single timing entry", () => {
      metrics.timing("single", 42);

      const snap = metrics.snapshot();
      const t = (snap.timings as Record<string, any>)["single"];

      expect(t.count).toBe(1);
      expect(t.avg_ms).toBe(42);
      expect(t.min_ms).toBe(42);
      expect(t.max_ms).toBe(42);
    });

    it("should track multiple timing keys independently", () => {
      metrics.timing("service.a", 50);
      metrics.timing("service.b", 100);

      const snap = metrics.snapshot();
      const timings = snap.timings as Record<string, any>;

      expect(timings["service.a"].count).toBe(1);
      expect(timings["service.b"].count).toBe(1);
    });
  });

  describe("snapshot", () => {
    it("should include uptime_seconds", () => {
      const snap = metrics.snapshot();

      expect(typeof snap.uptime_seconds).toBe("number");
      expect(snap.uptime_seconds).toBeGreaterThanOrEqual(0);
    });

    it("should return empty counters after reset", () => {
      metrics.increment("some.counter");

      metrics.reset();

      const snap = metrics.snapshot();

      expect(snap.counters).toEqual({});
    });

    it("should return empty timings when none exist", () => {
      const snap = metrics.snapshot();

      expect(snap.timings).toEqual({});
    });
  });

  describe("reset", () => {
    it("should clear counters and timings", () => {
      metrics.increment("test.counter");
      metrics.timing("test.timing", 100);

      metrics.reset();

      const snap = metrics.snapshot();

      expect(snap.counters).toEqual({});
      expect(snap.timings).toEqual({});
    });
    it("should handle empty timing values (Infinity / -Infinity)", () => {
      const internal = metrics as any;

      internal.timings.set("empty.metric", {
        count: 0,
        total: 0,
        min: Infinity,
        max: -Infinity,
      });

      const snap = metrics.snapshot();
      const t = (snap.timings as Record<string, any>)["empty.metric"];

      expect(t.avg_ms).toBe(0);
      expect(t.min_ms).toBe(0);
      expect(t.max_ms).toBe(0);
    });
  });
});
