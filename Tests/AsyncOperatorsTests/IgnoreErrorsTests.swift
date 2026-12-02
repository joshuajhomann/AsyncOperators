import AsyncOperators
import Testing

@Suite("Ignore errors", .timeLimit(.minutes(1)))
struct IgnoreErrorsTests {
    @Test("Forwards values and turns typed failure into completion")
    func forwardsValues() async {
        let received = Recorder<Int>()
        let sequence = FixtureSequence(elements: [1, 2], termination: .failed).ignoreErrors()
        await sequence.subscribe { received.append($0) }.value
        #expect(received.values == [1, 2])
    }

    @Test("An immediate error produces an empty sequence")
    func immediateFailure() async {
        var iterator = FixtureSequence(elements: [], termination: .failed)
            .ignoreErrors().makeAsyncIterator()
        #expect(await iterator.next() == nil)
        #expect(await iterator.next() == nil)
    }

    @Test("Normal completion preserves optional nil elements")
    func optionalElements() async {
        var iterator = AsyncArray<Int?>([nil, 42]).ignoreErrors().makeAsyncIterator()
        let first = await iterator.next()
        #expect(first != nil)
        #expect(first! == nil)
        #expect(await iterator.next() == .some(.some(42)))
        #expect(await iterator.next() == nil)
    }

    @Test("Error and normal completion permanently end iteration")
    func terminalState() async {
        for throwsError in [false, true] {
            let calls = Recorder<Int>()
            var iterator = TerminalProbe(calls: calls, throwsError: throwsError)
                .ignoreErrors().makeAsyncIterator()
            #expect(calls.values.isEmpty)
            #expect(await iterator.next() == nil)
            #expect(await iterator.next() == nil)
            #expect(calls.values == [1])
        }
    }

    @Test("Each iterator independently traverses the upstream")
    func independentIterators() async {
        let sequence = FixtureSequence(elements: [1], termination: .failed).ignoreErrors()
        var first = sequence.makeAsyncIterator()
        var second = sequence.makeAsyncIterator()
        #expect(await first.next() == 1)
        #expect(await first.next() == nil)
        #expect(await second.next() == 1)
        #expect(await second.next() == nil)
    }

    @Test("A cancelled task reaches the upstream and cancellation errors are swallowed")
    func cancellation() async {
        let cancelled = LockedBox(false)
        let sequence = CancellationProbe(cancelled: cancelled).ignoreErrors()
        let task = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            var iterator = sequence.makeAsyncIterator()
            return await iterator.next()
        }
        #expect(await task.value == nil)
        #expect(cancelled.value)
    }

    @Test("combineLatest and map can feed a nonthrowing subscription")
    @MainActor
    func combineLatestSubscription() async {
        let received = Recorder<Bool>()
        let task = combineLatest(
            AsyncArray(["user"]), AsyncArray(["secret"]), AsyncArray(["secret"])
        )
        .map { user, password, confirmation async in
            !user.isEmpty && password == confirmation
        }
        .ignoreErrors()
        .subscribe { value in
            MainActor.preconditionIsolated()
            received.append(value)
        }
        await task.value
        #expect(received.values == [true])
    }
}

private struct TerminalProbe: AsyncSequence {
    let calls: Recorder<Int>
    let throwsError: Bool

    func makeAsyncIterator() -> Iterator { Iterator(calls: calls, throwsError: throwsError) }

    struct Iterator: AsyncIteratorProtocol {
        let calls: Recorder<Int>
        let throwsError: Bool
        mutating func next() async throws(FixtureError) -> Int? {
            calls.append(1)
            if throwsError { throw .expected }
            return nil
        }
    }
}

private struct CancellationProbe: AsyncSequence, Sendable {
    let cancelled: LockedBox<Bool>
    func makeAsyncIterator() -> Iterator { Iterator(cancelled: cancelled) }

    struct Iterator: AsyncIteratorProtocol {
        let cancelled: LockedBox<Bool>
        mutating func next() async throws -> Int? {
            cancelled.set(Task.isCancelled)
            try Task.checkCancellation()
            return 1
        }
    }
}
