import AsyncOperators
import Testing

@Suite("Result operator", .timeLimit(.minutes(1)))
struct ResultTests {
    @Test("Values and typed errors become results for a nonthrowing subscription")
    func typedResults() async {
        let received = Recorder<Result<Int, FixtureError>>()
        await FixtureSequence(elements: [1, 2], termination: .failed)
            .result()
            .subscribe { received.append($0) }.value
        #expect(received.values == [.success(1), .success(2), .failure(.expected)])
    }

    @Test("Normal completion adds no result")
    func normalCompletion() async {
        var results: [Result<Int, FixtureError>] = []
        for await result in FixtureSequence(elements: [1], termination: .finished).result() {
            results.append(result)
        }
        #expect(results == [.success(1)])
        var empty = FixtureSequence(elements: [], termination: .finished).result()
            .makeAsyncIterator()
        #expect(await empty.next() == nil)
        #expect(await empty.next() == nil)
    }

    @Test("An immediate failure is emitted exactly once without retrying upstream")
    func terminalFailure() async {
        let calls = Recorder<Int>()
        var iterator = FailingProbe(calls: calls).result().makeAsyncIterator()
        #expect(calls.values.isEmpty)
        #expect(await iterator.next() == .failure(.expected))
        #expect(await iterator.next() == nil)
        #expect(await iterator.next() == nil)
        #expect(calls.values == [1])
    }

    @Test("Nonthrowing input preserves optional nil as a success")
    func optionalSuccess() async {
        var iterator = AsyncArray<Int?>([nil, 42]).result().makeAsyncIterator()
        let first: Result<Int?, Never>? = await iterator.next()
        #expect(first == .success(nil))
        #expect(await iterator.next() == .success(42))
        #expect(await iterator.next() == nil)
    }

    @Test("Iterators independently consume their upstream")
    func independentIterators() async {
        let sequence = FixtureSequence(elements: [1], termination: .failed).result()
        var first = sequence.makeAsyncIterator()
        var second = sequence.makeAsyncIterator()
        #expect(await first.next() == .success(1))
        #expect(await first.next() == .failure(.expected))
        #expect(await second.next() == .success(1))
        #expect(await second.next() == .failure(.expected))
    }

    @Test("Upstream cancellation errors are emitted as failures")
    func cancellation() async {
        let task = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            var iterator = CancellationProbe().result().makeAsyncIterator()
            let value = await iterator.next()
            #expect(await iterator.next() == nil)
            return value
        }
        guard case .failure(let error) = await task.value else {
            Issue.record("Expected a cancellation failure")
            return
        }
        #expect(error is CancellationError)
    }

    @Test("Actor-isolated iteration preserves the caller's isolation")
    @MainActor
    func actorIsolation() async {
        var iterator = FixtureSequence(elements: [1], termination: .failed)
            .result().makeAsyncIterator()
        #expect(await iterator.next(isolation: MainActor.shared) == .success(1))
        MainActor.preconditionIsolated()
        #expect(await iterator.next(isolation: MainActor.shared) == .failure(.expected))
        #expect(await iterator.next(isolation: MainActor.shared) == nil)
    }
}

private struct FailingProbe: AsyncSequence {
    let calls: Recorder<Int>
    func makeAsyncIterator() -> Iterator { Iterator(calls: calls) }
    struct Iterator: AsyncIteratorProtocol {
        let calls: Recorder<Int>
        mutating func next() async throws(FixtureError) -> Int? {
            calls.append(1)
            throw .expected
        }
    }
}

private struct CancellationProbe: AsyncSequence {
    func makeAsyncIterator() -> Iterator { Iterator() }
    struct Iterator: AsyncIteratorProtocol {
        mutating func next() async throws -> Int? {
            try Task.checkCancellation()
            return 1
        }
    }
}
