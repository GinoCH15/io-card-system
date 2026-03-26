import { ProcessorCardRecord, processorCardStore } from "../../db/card-store";

function makeRecord(
  overrides: Partial<ProcessorCardRecord> = {},
): ProcessorCardRecord {
  return {
    requestId: "req-001",
    documentNumber: "12345678",
    documentType: "DNI",
    status: "PENDING",
    attempts: 0,
    updatedAt: new Date().toISOString(),
    createdAt: new Date().toISOString(),
    ...overrides,
  };
}

describe("ProcessorCardStore", () => {
  beforeEach(() => {
    // limpiar el store entre tests
    (processorCardStore as any).byRequestId.clear();
  });

  it("should upsert a new record", () => {
    processorCardStore.upsert(makeRecord());

    const record = processorCardStore.findByRequestId("req-001");

    expect(record).toBeDefined();
    expect(record?.requestId).toBe("req-001");
    expect(record?.createdAt).toBeDefined();
  });

  it("should update an existing record on upsert and preserve createdAt", () => {
    processorCardStore.upsert(makeRecord({ updatedAt: "t1" }));

    const createdAt = processorCardStore.findByRequestId("req-001")?.createdAt;

    processorCardStore.upsert(
      makeRecord({
        requestId: "req-001",
        status: "ISSUED",
        updatedAt: "t2",
      }),
    );

    const record = processorCardStore.findByRequestId("req-001");

    expect(record?.status).toBe("ISSUED");
    expect(record?.createdAt).toBe(createdAt);
  });

  it("should return undefined for unknown requestId", () => {
    expect(processorCardStore.findByRequestId("ghost")).toBeUndefined();
  });

  it("should return all records", () => {
    processorCardStore.upsert(
      makeRecord({
        documentNumber: "11111111",
        attempts: 0,
      }),
    );

    processorCardStore.upsert(
      makeRecord({
        requestId: "req-002",
        documentNumber: "22222222",
        status: "ISSUED",
        attempts: 1,
        updatedAt: "",
      }),
    );

    const records = processorCardStore.findAll();

    expect(records).toHaveLength(2);
  });

  it("should update a record with update()", () => {
    processorCardStore.upsert(makeRecord());

    const result = processorCardStore.update("req-001", {
      status: "ISSUED",
      attempts: 1,
    });

    const record = processorCardStore.findByRequestId("req-001");

    expect(result).toBe(true);
    expect(record?.status).toBe("ISSUED");
    expect(record?.attempts).toBe(1);
    expect(record?.updatedAt).toBeDefined();
  });

  it("should return false when updating a non-existing record", () => {
    const result = processorCardStore.update("ghost", {
      status: "FAILED",
    });

    expect(result).toBe(false);
  });
});
