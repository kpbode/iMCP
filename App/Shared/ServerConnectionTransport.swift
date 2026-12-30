import Logging
import MCP
import Network

import struct Foundation.Data

actor ServerConnectionTransport: Transport {
    public nonisolated let logger: Logger

    private let connection: NWConnection
    private let maximumReceiveBufferSize: Int
    private let messageStream: AsyncThrowingStream<Data, Swift.Error>
    private let messageContinuation: AsyncThrowingStream<Data, Swift.Error>.Continuation

    private var connectContinuation: CheckedContinuation<Void, Swift.Error>?
    private var connectContinuationResolved = false
    private var isConnected = false
    private var isStopping = false
    private var streamFinished = false
    private var receiveTask: Task<Void, Never>?

    init(
        connection: NWConnection,
        logger: Logger = Logger(label: "de.kpbo.iMCP.transport") {
            StreamLogHandler.standardError(label: $0)
        },
        maximumReceiveBufferSize: Int = .max
    ) {
        self.connection = connection
        self.logger = logger
        self.maximumReceiveBufferSize = maximumReceiveBufferSize

        var continuation: AsyncThrowingStream<Data, Swift.Error>.Continuation!
        self.messageStream = AsyncThrowingStream { continuation = $0 }
        self.messageContinuation = continuation
    }

    func connect() async throws {
        guard !isConnected else { return }
        guard connectContinuation == nil else {
            throw MCPError.internalError("Connection already in progress")
        }

        isStopping = false
        connectContinuationResolved = false
        streamFinished = false

        let connection = self.connection

        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation {
                (continuation: CheckedContinuation<Void, Swift.Error>) in
                connectContinuation = continuation

                connection.stateUpdateHandler = { [weak self] state in
                    guard let self else { return }
                    Task {
                        await self.handleConnectionState(state)
                    }
                }

                connection.start(queue: .main)
            }
        } onCancel: {
            Task {
                await self.cancelPendingConnect()
            }
        }
    }

    func disconnect() async {
        guard isConnected || connectContinuation != nil else { return }

        isStopping = true
        isConnected = false

        receiveTask?.cancel()
        receiveTask = nil

        resumePendingConnect(with: .failure(MCPError.internalError("Connection cancelled")))

        connection.cancel()
        finishMessageStreamIfNeeded()
        logger.info("Server connection transport disconnected")
    }

    func send(_ message: Data) async throws {
        guard isConnected else {
            throw MCPError.connectionClosed
        }

        var payload = message
        payload.append(UInt8(ascii: "\n"))

        let connection = self.connection

        try await withCheckedThrowingContinuation {
            (continuation: CheckedContinuation<Void, Swift.Error>) in
            let gate = ResumeGate()

            connection.send(
                content: payload,
                contentContext: .defaultMessage,
                isComplete: true,
                completion: .contentProcessed { error in
                    Task { [continuation] in
                        if await gate.shouldResume() {
                            if let error {
                                continuation.resume(throwing: MCPError.transportError(error))
                            } else {
                                continuation.resume()
                            }
                        }
                    }
                }
            )
        }
    }

    func receive() -> AsyncThrowingStream<Data, Swift.Error> {
        messageStream
    }

    private func handleConnectionState(_ state: NWConnection.State) async {
        switch state {
        case .setup:
            logger.debug("Server connection setup")
        case .preparing:
            logger.debug("Server connection preparing")
        case .waiting(let error):
            logger.debug("Server connection waiting: \(error.localizedDescription)")
        case .ready:
            isConnected = true
            logger.info("Server connection ready")
            resumePendingConnect(with: .success(()))
            startReceiveLoopIfNeeded()
        case .failed(let error):
            let transportError = MCPError.transportError(error)
            logger.error("Server connection failed: \(error.localizedDescription)")
            isConnected = false
            receiveTask?.cancel()
            receiveTask = nil
            resumePendingConnect(with: .failure(transportError))
            if isStopping {
                finishMessageStreamIfNeeded()
            } else {
                finishMessageStreamIfNeeded(throwing: transportError)
            }
        case .cancelled:
            logger.info("Server connection cancelled")
            isConnected = false
            receiveTask?.cancel()
            receiveTask = nil

            let cancellationError = MCPError.internalError("Connection cancelled")
            resumePendingConnect(with: .failure(cancellationError))

            if isStopping {
                finishMessageStreamIfNeeded()
            } else {
                finishMessageStreamIfNeeded(throwing: cancellationError)
            }
        @unknown default:
            logger.warning("Server connection entered an unknown state")
        }
    }

    private func startReceiveLoopIfNeeded() {
        guard receiveTask == nil else { return }

        receiveTask = Task {
            await self.receiveLoop()
        }
    }

    private func receiveLoop() async {
        var buffer = Data()

        while isConnected && !Task.isCancelled && !isStopping {
            do {
                let chunk = try await receiveData()

                if chunk.isEmpty {
                    continue
                }

                buffer.append(chunk)

                while let newlineIndex = buffer.firstIndex(of: UInt8(ascii: "\n")) {
                    let message = buffer[..<newlineIndex]
                    buffer = buffer[(newlineIndex + 1)...]

                    if !message.isEmpty {
                        messageContinuation.yield(Data(message))
                    }
                }
            } catch is CancellationError {
                break
            } catch {
                isConnected = false

                if isStopping {
                    finishMessageStreamIfNeeded()
                } else {
                    finishMessageStreamIfNeeded(throwing: error)
                }
                // disconnect() skips closed connections, so free the socket here.
                connection.cancel()
                break
            }
        }

        receiveTask = nil

        if isStopping {
            finishMessageStreamIfNeeded()
        }
    }

    private func receiveData() async throws -> Data {
        let connection = self.connection

        return try await withCheckedThrowingContinuation {
            (continuation: CheckedContinuation<Data, Swift.Error>) in
            let gate = ResumeGate()

            connection.receive(
                minimumIncompleteLength: 1,
                maximumLength: maximumReceiveBufferSize
            ) { content, _, isComplete, error in
                Task { [continuation] in
                    if await gate.shouldResume() {
                        if let error {
                            continuation.resume(throwing: MCPError.transportError(error))
                        } else if let content {
                            continuation.resume(returning: content)
                        } else if isComplete {
                            continuation.resume(throwing: MCPError.connectionClosed)
                        } else {
                            continuation.resume(returning: Data())
                        }
                    }
                }
            }
        }
    }

    private func cancelPendingConnect() {
        resumePendingConnect(with: .failure(CancellationError()))
    }

    private func resumePendingConnect(with result: Result<Void, Swift.Error>) {
        guard !connectContinuationResolved, let continuation = connectContinuation else { return }

        connectContinuationResolved = true
        connectContinuation = nil

        switch result {
        case .success:
            continuation.resume()
        case .failure(let error):
            continuation.resume(throwing: error)
        }
    }

    private func finishMessageStreamIfNeeded(throwing error: Swift.Error? = nil) {
        guard !streamFinished else { return }
        streamFinished = true

        if let error {
            messageContinuation.finish(throwing: error)
        } else {
            messageContinuation.finish()
        }
    }
}
