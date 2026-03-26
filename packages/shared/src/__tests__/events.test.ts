import { ensureTopicsExist } from "../kafka-admin";
import { TOPICS } from "../events";

jest.mock("kafkajs");
jest.mock("../logger", () => ({
  createLogger: () => ({
    info: jest.fn(),
    warn: jest.fn(),
  }),
}));

const mockConnect = jest.fn();
const mockDisconnect = jest.fn();
const mockListTopics = jest.fn();
const mockCreateTopics = jest.fn();
const mockFetchMetadata = jest.fn();

const mockAdmin = {
  connect: mockConnect,
  disconnect: mockDisconnect,
  listTopics: mockListTopics,
  createTopics: mockCreateTopics,
  fetchTopicMetadata: mockFetchMetadata,
};

const mockKafka = {
  admin: jest.fn(() => mockAdmin),
};

const { Kafka } = require("kafkajs");
Kafka.mockImplementation(() => mockKafka);

describe("ensureTopicsExist", () => {
  const broker = "localhost:9092";

  beforeEach(() => {
    jest.clearAllMocks();
    jest.useRealTimers();
  });

  it("should create missing topics", async () => {
    mockListTopics.mockResolvedValue([]);

    mockFetchMetadata.mockResolvedValue({
      topics: [
        {
          name: TOPICS.CARD_REQUESTED,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
        {
          name: TOPICS.CARD_ISSUED,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
        {
          name: TOPICS.CARD_DLQ,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
      ],
    });

    await ensureTopicsExist(broker, 1);

    expect(mockConnect).toHaveBeenCalled();
    expect(mockCreateTopics).toHaveBeenCalled();
    expect(mockDisconnect).toHaveBeenCalled();
  });

  it("should skip topic creation if all topics already exist", async () => {
    mockListTopics.mockResolvedValue([
      TOPICS.CARD_REQUESTED,
      TOPICS.CARD_ISSUED,
      TOPICS.CARD_DLQ,
    ]);

    mockFetchMetadata.mockResolvedValue({
      topics: [
        {
          name: TOPICS.CARD_REQUESTED,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
        {
          name: TOPICS.CARD_ISSUED,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
        {
          name: TOPICS.CARD_DLQ,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
      ],
    });

    await ensureTopicsExist(broker, 1);

    expect(mockCreateTopics).not.toHaveBeenCalled();
  });

  it("should throw if partitions have no leader", async () => {
    mockListTopics.mockResolvedValue([]);

    mockFetchMetadata.mockResolvedValue({
      topics: [
        {
          name: TOPICS.CARD_REQUESTED,
          partitions: [{ partitionId: 0, leader: -1 }],
        },
      ],
    });

    await expect(ensureTopicsExist(broker, 1)).rejects.toThrow(
      /Kafka not ready/,
    );
  });

  it("should retry when kafka is temporarily unavailable", async () => {
    jest.useFakeTimers();

    mockConnect
      .mockRejectedValueOnce(new Error("temporary error"))
      .mockResolvedValueOnce(undefined);

    mockListTopics.mockResolvedValue([]);
    mockFetchMetadata.mockResolvedValue({
      topics: [
        {
          name: TOPICS.CARD_REQUESTED,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
      ],
    });

    const promise = ensureTopicsExist(broker, 2);

    await jest.runOnlyPendingTimersAsync();

    await promise;

    expect(mockConnect).toHaveBeenCalledTimes(2);
  });

  it("should throw after reaching max retries", async () => {
    jest.useFakeTimers();

    mockConnect.mockRejectedValue(new Error("Kafka down"));

    const promise = ensureTopicsExist(broker, 2);

    await jest.runOnlyPendingTimersAsync();

    await expect(promise).rejects.toThrow("Kafka not ready after 2 attempts");

    expect(mockConnect).toHaveBeenCalledTimes(2);
  });

  it("should use default maxRetries = 12", async () => {
    jest.useFakeTimers();

    mockConnect.mockRejectedValue(new Error("Kafka down"));

    const promise = ensureTopicsExist(broker);

    await jest.runOnlyPendingTimersAsync();

    await expect(promise).rejects.toThrow("Kafka not ready after 12 attempts");

    expect(mockConnect).toHaveBeenCalledTimes(12);
  });

  it("should handle non-Error thrown values", async () => {
    jest.useFakeTimers();

    mockConnect.mockRejectedValue("string-error");

    const promise = ensureTopicsExist(broker, 2);

    await jest.runOnlyPendingTimersAsync();

    await expect(promise).rejects.toThrow("Kafka not ready after 2 attempts");
  });
});
