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

  it("should skip creation if topics already exist", async () => {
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

  it("should retry when kafka is not ready", async () => {
    mockConnect.mockRejectedValueOnce(new Error("connection error"));

    mockListTopics.mockResolvedValue([]);

    mockFetchMetadata.mockResolvedValue({
      topics: [
        {
          name: TOPICS.CARD_REQUESTED,
          partitions: [{ partitionId: 0, leader: 1 }],
        },
      ],
    });

    await ensureTopicsExist(broker, 2);

    expect(mockConnect).toHaveBeenCalledTimes(2);
  });

  it("should throw after max retries", async () => {
    mockConnect.mockRejectedValue(new Error("Kafka down"));

    await expect(ensureTopicsExist(broker, 2)).rejects.toThrow(
      /Kafka not ready after 2 attempts/,
    );
  });
});
